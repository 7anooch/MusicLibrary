"""
Genre providers (Phase 2).

External genre sources (RYM via ScraperAPI, optional rymscraper, or a no-op)
implement :class:`GenreProvider`. The update pipeline asks a provider for
genres per album and **never aborts** if a provider fails or is unavailable.

Swap or add providers later without rewriting the rest of the app.
"""
from __future__ import annotations

import random
import time
from abc import ABC, abstractmethod
from typing import Iterable, Optional, Sequence, Tuple

import requests
from bs4 import BeautifulSoup

from musiclibrary.config import Config, get_config

try:
    from rymscraper import rymscraper as _rymscraper_mod
except ImportError:
    _rymscraper_mod = None

try:
    import selenium.common.exceptions as _selenium_exceptions
except ImportError:
    _selenium_exceptions = None


_USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/89.0.4389.82 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/89.0.4389.82 Safari/537.36",
    "Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:86.0) Gecko/20100101 Firefox/86.0",
]

_REFERERS = [
    "https://www.google.com/",
    "https://www.bing.com/",
    "https://duckduckgo.com/",
]


class GenreProvider(ABC):
    """Fetches genre strings for an album. Failures return ``None``."""

    @property
    @abstractmethod
    def name(self) -> str:
        """Short identifier for logs."""

    def available(self) -> bool:
        """Whether this provider can be used (deps/config present)."""
        return True

    @abstractmethod
    def fetch_genres(
        self,
        artist: str,
        album: str,
        *,
        urls: Optional[Sequence[str]] = None,
    ) -> Optional[str]:
        """
        Return a comma-separated genre string, or ``None`` if unknown/failed.

        Args:
            artist: Artist name.
            album: Album title.
            urls: Optional candidate page URLs (used by HTML/ScraperAPI providers).
        """

    def close(self) -> None:
        """Release resources (browser sessions, etc.). Default: no-op."""

    def __enter__(self) -> "GenreProvider":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


class NullGenreProvider(GenreProvider):
    """Placeholder when no real source is configured. Never returns genres."""

    @property
    def name(self) -> str:
        return "null"

    def available(self) -> bool:
        return False

    def fetch_genres(
        self,
        artist: str,
        album: str,
        *,
        urls: Optional[Sequence[str]] = None,
    ) -> Optional[str]:
        return None


class ScraperApiGenreProvider(GenreProvider):
    """Fetch RYM HTML through ScraperAPI and parse genre links."""

    def __init__(self, api_key: str, *, timeout: int = 60):
        self.api_key = api_key
        self.timeout = timeout

    @property
    def name(self) -> str:
        return "scraperapi"

    def available(self) -> bool:
        return bool(self.api_key) and "[" not in self.api_key

    def fetch_genres(
        self,
        artist: str,
        album: str,
        *,
        urls: Optional[Sequence[str]] = None,
    ) -> Optional[str]:
        if not urls:
            return None
        for url in urls:
            genres = self._fetch_url(url)
            if genres:
                return genres
        return None

    def _fetch_url(self, rym_url: str) -> Optional[str]:
        headers = {
            "User-Agent": random.choice(_USER_AGENTS),
            "Referer": random.choice(_REFERERS),
        }
        proxy = f"http://api.scraperapi.com?api_key={self.api_key}&url={rym_url}"
        try:
            response = requests.get(proxy, headers=headers, timeout=self.timeout)
            if response.status_code != 200:
                print(f"[{self.name}] HTTP {response.status_code} for {rym_url}")
                return None
        except requests.exceptions.RequestException as e:
            print(f"[{self.name}] request error: {e}")
            return None
        return _parse_rym_genre_html(response.text)


class RymscraperGenreProvider(GenreProvider):
    """Optional rymscraper-backed provider (lazy import / start)."""

    def __init__(self, *, retry_attempts: int = 3, retry_delay: int = 5):
        self.retry_attempts = retry_attempts
        self.retry_delay = retry_delay
        self._network = None

    @property
    def name(self) -> str:
        return "rymscraper"

    def available(self) -> bool:
        return _rymscraper_mod is not None

    def _ensure_network(self):
        if self._network is not None:
            return self._network
        if _rymscraper_mod is None:
            return None
        try:
            self._network = _rymscraper_mod.RymNetwork(headless=True)
        except Exception as e:
            print(f"[{self.name}] could not start network: {e}")
            self._network = None
        return self._network

    def fetch_genres(
        self,
        artist: str,
        album: str,
        *,
        urls: Optional[Sequence[str]] = None,
    ) -> Optional[str]:
        if not artist or not album:
            return None
        network = self._ensure_network()
        if network is None:
            return None

        search_query = f"{artist} - {album}"
        for attempt in range(self.retry_attempts):
            try:
                album_infos = network.get_album_infos(name=search_query)
                if not album_infos:
                    return None
                if "Genres" in album_infos:
                    return album_infos["Genres"].replace("\n", ", ")
                return None
            except (AttributeError, IndexError, TypeError) as e:
                print(f"[{self.name}] {type(e).__name__} for {search_query}: {e}")
                return None
            except Exception as e:
                is_webdriver = (
                    _selenium_exceptions is not None
                    and isinstance(e, _selenium_exceptions.WebDriverException)
                )
                if is_webdriver and attempt < self.retry_attempts - 1:
                    time.sleep(self.retry_delay)
                    continue
                print(f"[{self.name}] error for {search_query}: {e}")
                return None
        return None

    def close(self) -> None:
        if self._network is None:
            return
        try:
            self._network.browser.close()
            self._network.browser.quit()
        except Exception:
            pass
        self._network = None


def _parse_rym_genre_html(html: str) -> Optional[str]:
    soup = BeautifulSoup(html, "html.parser")
    primary = [e.get_text(strip=True) for e in soup.select(".release_pri_genres a.genre")]
    secondary = [e.get_text(strip=True) for e in soup.select(".release_sec_genres a.genre")]
    genres = primary + secondary
    return ", ".join(genres) if genres else None


def create_genre_provider(
    config: Optional[Config] = None,
    *,
    prefer_scraperapi: Optional[bool] = None,
) -> GenreProvider:
    """
    Choose a genre provider from config.

    Order:
    1. ScraperAPI if enabled (and ``prefer_scraperapi`` is not False)
    2. rymscraper if importable
    3. :class:`NullGenreProvider` (leave genres empty)

    ``prefer_scraperapi`` overrides config when not ``None`` (legacy pipeline flag).
    """
    cfg = config or get_config()
    use_scraper = cfg.use_scraperapi if prefer_scraperapi is None else prefer_scraperapi

    if use_scraper:
        provider = ScraperApiGenreProvider(cfg.scraperapi_key)
        if provider.available():
            print(f"Genre provider: {provider.name}")
            return provider
        print("ScraperAPI requested but key missing/invalid; trying fallbacks.")

    rym = RymscraperGenreProvider()
    if rym.available():
        print(f"Genre provider: {rym.name}")
        return rym

    print(
        "Genre provider: null "
        "(no ScraperAPI/rymscraper available; missing genres left empty)"
    )
    return NullGenreProvider()


def iter_providers(
    config: Optional[Config] = None,
) -> Iterable[GenreProvider]:
    """Yield configured providers in preference order (for tests / inspection)."""
    cfg = config or get_config()
    yield ScraperApiGenreProvider(cfg.scraperapi_key)
    yield RymscraperGenreProvider()
    yield NullGenreProvider()
