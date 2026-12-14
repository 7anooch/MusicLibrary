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
from collections import deque
from typing import Deque, Dict, Iterable, List, Optional, Sequence, Tuple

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
        mbid: Optional[str] = None,
    ) -> Optional[str]:
        """
        Return a comma-separated genre string, or ``None`` if unknown/failed.

        Args:
            artist: Artist name.
            album: Album title.
            urls: Optional candidate page URLs (used by HTML/ScraperAPI providers).
            mbid: Optional MusicBrainz release id (MB provider).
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
        mbid: Optional[str] = None,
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
        mbid: Optional[str] = None,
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
        mbid: Optional[str] = None,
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
    yield MusicBrainzGenreProvider()
    yield DiscogsGenreProvider(cfg.discogs_token)
    yield LastFmGenreProvider(cfg.lastfm_api_key)
    yield NullGenreProvider()


# ---------------------------------------------------------------------------
# Album-level non-RYM providers + Spotify artist genres
# ---------------------------------------------------------------------------

ALBUM_SOURCE_COLUMNS = {
    "rym": "genre_rym",
    "musicbrainz": "genre_musicbrainz",
    "discogs": "genre_discogs",
    "lastfm": "genre_lastfm",
}

# MusicBrainz requires a descriptive User-Agent with contact; reuse the
# identifier already used by search_release_mbid.
_MB_HEADERS = {
    "User-Agent": "MusicLibrary/0.1 (hindalnoori@gmail.com)",
    "Accept": "application/json",
}


class GenreRateLimitError(Exception):
    """Raised so the interleaved scheduler can cool a source down and re-queue."""

    def __init__(self, source: str, retry_after: float = 30.0):
        self.source = source
        self.retry_after = float(retry_after)
        super().__init__(f"{source} rate-limited; retry after {self.retry_after:.1f}s")


def _join_genres(parts: Iterable[str]) -> Optional[str]:
    seen = []
    for part in parts:
        text = (part or "").strip()
        if text and text not in seen:
            seen.append(text)
    return ", ".join(seen) if seen else None


class MusicBrainzGenreProvider(GenreProvider):
    """Album genres from MusicBrainz release / release-group ``genres``."""

    def __init__(
        self,
        *,
        timeout: int = 30,
        pause: float = 0.0,
        max_retries: int = 1,
        raise_on_rate_limit: bool = True,
    ):
        self.timeout = timeout
        # Prefer external scheduler pacing (interleaved fill). Optional local pause
        # remains for standalone use via fill_album_genres.
        self.pause = pause
        # Keep inline retries low; interleaved fill re-queues on GenreRateLimitError.
        self.max_retries = max_retries
        self.raise_on_rate_limit = raise_on_rate_limit
        self._last_request_at = 0.0

    @property
    def name(self) -> str:
        return "musicbrainz"

    def _throttle(self) -> None:
        if self.pause <= 0:
            return
        elapsed = time.monotonic() - self._last_request_at
        if elapsed < self.pause:
            time.sleep(self.pause - elapsed)

    def _rate_limit_wait(self, response, attempt: int) -> float:
        retry_after = response.headers.get("Retry-After")
        header_wait = None
        if retry_after:
            try:
                header_wait = float(retry_after)
            except ValueError:
                header_wait = None
        # Never let a tiny Retry-After suppress exponential backoff.
        exp_wait = 1.2 * (2 ** attempt)
        wait = max(header_wait or 0.0, exp_wait, 1.2)
        return min(90.0, wait)

    def _get_json(self, url: str, params: Optional[dict] = None) -> Optional[dict]:
        """GET JSON with optional local pacing; rate-limits bubble up quickly."""
        for attempt in range(self.max_retries + 1):
            self._throttle()
            try:
                response = requests.get(
                    url,
                    params=params,
                    headers=_MB_HEADERS,
                    timeout=self.timeout,
                )
            except requests.exceptions.RequestException as e:
                wait = min(60.0, max(1.2, 1.2 * (2 ** attempt)))
                print(f"[{self.name}] request error (attempt {attempt + 1}): {e}; sleep {wait:.1f}s")
                time.sleep(wait)
                continue
            finally:
                self._last_request_at = time.monotonic()

            if response.status_code == 200:
                try:
                    return response.json()
                except ValueError as e:
                    print(f"[{self.name}] bad JSON: {e}")
                    return None

            if response.status_code in (429, 502, 503, 504):
                wait = self._rate_limit_wait(response, attempt)
                if attempt < self.max_retries:
                    print(
                        f"[{self.name}] HTTP {response.status_code} "
                        f"(attempt {attempt + 1}/{self.max_retries + 1}); sleep {wait:.1f}s"
                    )
                    time.sleep(wait)
                    continue
                # Last attempt: let the interleaved scheduler cool this source
                # down and work other APIs instead of blocking here.
                if self.raise_on_rate_limit:
                    raise GenreRateLimitError(self.name, retry_after=max(wait, 30.0))
                print(f"[{self.name}] HTTP {response.status_code}; giving up for {url}")
                return None

            print(f"[{self.name}] HTTP {response.status_code} for {url}")
            return None

        if self.raise_on_rate_limit:
            raise GenreRateLimitError(self.name, retry_after=30.0)
        print(f"[{self.name}] giving up after retries: {url}")
        return None
    def fetch_genres(
        self,
        artist: str,
        album: str,
        *,
        urls: Optional[Sequence[str]] = None,
        mbid: Optional[str] = None,
    ) -> Optional[str]:
        release_id = mbid
        if not release_id:
            release_id = self._search_release_id(artist, album)
        if not release_id:
            return None
        return self._genres_for_release(release_id)

    def _search_release_id(self, artist: str, album: str) -> Optional[str]:
        query = f'artist:"{artist}" AND release:"{album}"'
        data = self._get_json(
            "https://musicbrainz.org/ws/2/release",
            params={"query": query, "fmt": "json", "limit": 1},
        )
        if not data:
            return None
        releases = data.get("releases") or []
        if not releases:
            return None
        return releases[0].get("id")

    def _genres_for_release(self, release_id: str) -> Optional[str]:
        data = self._get_json(
            f"https://musicbrainz.org/ws/2/release/{release_id}",
            params={"inc": "genres+tags+release-groups", "fmt": "json"},
        )
        if not data:
            return None

        names = [g.get("name", "") for g in data.get("genres") or []]
        rg = data.get("release-group") or {}
        names.extend(g.get("name", "") for g in rg.get("genres") or [])
        # Secondary: tags often carry genre-like labels when genres are empty.
        if not any(names):
            names.extend(t.get("name", "") for t in data.get("tags") or [])
            names.extend(t.get("name", "") for t in rg.get("tags") or [])
        joined = _join_genres(names)
        if joined:
            return joined

        # Fetch release-group with genres if release payload lacked them.
        rg_id = rg.get("id")
        if not rg_id:
            return None
        rg_data = self._get_json(
            f"https://musicbrainz.org/ws/2/release-group/{rg_id}",
            params={"inc": "genres+tags", "fmt": "json"},
        )
        if not rg_data:
            return None
        return _join_genres(
            list(g.get("name", "") for g in rg_data.get("genres") or [])
            + list(t.get("name", "") for t in rg_data.get("tags") or [])
        )


class DiscogsGenreProvider(GenreProvider):
    """Album genres/styles from Discogs search."""

    def __init__(self, token: str = "", *, pause: float = 0.0):
        self.token = token or ""
        # Pacing normally owned by interleaved scheduler; keep optional local pause.
        self.pause = pause
        self._client = None

    @property
    def name(self) -> str:
        return "discogs"

    def available(self) -> bool:
        return bool(self.token) and "[" not in self.token

    def _ensure_client(self):
        if self._client is not None:
            return self._client
        if not self.available():
            return None
        try:
            import discogs_client
        except ImportError:
            print(f"[{self.name}] discogs_client not installed")
            return None
        self._client = discogs_client.Client(
            "MusicLibrary/0.1", user_token=self.token
        )
        return self._client

    def fetch_genres(
        self,
        artist: str,
        album: str,
        *,
        urls: Optional[Sequence[str]] = None,
        mbid: Optional[str] = None,
    ) -> Optional[str]:
        client = self._ensure_client()
        if client is None:
            return None
        try:
            results = client.search(
                artist=artist, release_title=album, type="release"
            ).page(1)
            if self.pause > 0:
                time.sleep(self.pause)
            if not results:
                return None
            best = results[0]
            # Search hits expose genre/style on .data; full Release may use attrs.
            data = getattr(best, "data", None) or {}
            genres = list(
                data.get("genre")
                or getattr(best, "genres", None)
                or getattr(best, "genre", None)
                or []
            )
            styles = list(
                data.get("style")
                or getattr(best, "styles", None)
                or getattr(best, "style", None)
                or []
            )
            return _join_genres(genres + styles)
        except Exception as e:
            print(f"[{self.name}] error for {artist} - {album}: {e}")
            return None


class LastFmGenreProvider(GenreProvider):
    """Album top tags from Last.fm ``album.getinfo``."""

    def __init__(self, api_key: str = "", *, timeout: int = 30, pause: float = 0.0):
        self.api_key = api_key or ""
        self.timeout = timeout
        self.pause = pause

    @property
    def name(self) -> str:
        return "lastfm"

    def available(self) -> bool:
        return bool(self.api_key) and "[" not in self.api_key

    def fetch_genres(
        self,
        artist: str,
        album: str,
        *,
        urls: Optional[Sequence[str]] = None,
        mbid: Optional[str] = None,
    ) -> Optional[str]:
        if not self.available() or not artist or not album:
            return None
        params = {
            "method": "album.getinfo",
            "api_key": self.api_key,
            "artist": artist,
            "album": album,
            "format": "json",
        }
        try:
            response = requests.get(
                "https://ws.audioscrobbler.com/2.0/",
                params=params,
                timeout=self.timeout,
            )
            if self.pause > 0:
                time.sleep(self.pause)
            if response.status_code != 200:
                return None
            data = response.json()
            tags = (
                ((data.get("album") or {}).get("tags") or {}).get("tag")
            )
            if not tags:
                return None
            if isinstance(tags, dict):
                tags = [tags]
            return _join_genres(t.get("name", "") for t in tags)
        except (requests.exceptions.RequestException, ValueError, TypeError) as e:
            print(f"[{self.name}] error for {artist} - {album}: {e}")
            return None


# Per-source polite intervals for the interleaved scheduler (seconds).
SOURCE_MIN_INTERVAL = {
    "musicbrainz": 1.2,
    "discogs": 1.0,
    "lastfm": 0.25,
    "spotify": 0.2,
}

# Sources that are safe to round-robin (HTTP APIs with independent quotas).
INTERLEAVABLE_ALBUM_SOURCES = ("musicbrainz", "discogs", "lastfm")


def create_album_genre_provider(
    source: str,
    config: Optional[Config] = None,
    *,
    prefer_scraperapi: Optional[bool] = None,
    paced: bool = False,
) -> GenreProvider:
    """Build a provider for one album genre source key.

    When ``paced=True``, providers apply their own sleeps (standalone fills).
    Interleaved fills use ``paced=False`` and schedule gaps externally.
    """
    cfg = config or get_config()
    if source == "rym":
        return create_genre_provider(cfg, prefer_scraperapi=prefer_scraperapi)
    if source == "musicbrainz":
        # Always pace MB's own consecutive HTTP calls (~1 req/s); the
        # interleaved scheduler still runs other APIs between albums.
        return MusicBrainzGenreProvider(
            pause=1.2,
            max_retries=2 if paced else 1,
            raise_on_rate_limit=not paced,
        )
    if source == "discogs":
        return DiscogsGenreProvider(cfg.discogs_token, pause=1.0 if paced else 0.0)
    if source == "lastfm":
        return LastFmGenreProvider(cfg.lastfm_api_key, pause=0.25 if paced else 0.0)
    return NullGenreProvider()


def fill_album_genres(
    conn,
    source: str,
    config: Optional[Config] = None,
    *,
    provider: Optional[GenreProvider] = None,
    prefer_scraperapi: Optional[bool] = None,
    verbose: Optional[bool] = None,
) -> None:
    """
    Fill empty album ``genre_*`` for one source. Never overwrites non-empty cells.
    RYM also mirrors into legacy ``genre``.
    """
    if source not in ALBUM_SOURCE_COLUMNS:
        print(f"Unknown album genre source: {source}")
        return

    cfg = config or get_config()
    if verbose is None:
        verbose = getattr(cfg, "genre_verbose", True)

    column = ALBUM_SOURCE_COLUMNS[source]
    owns_provider = provider is None
    if provider is None:
        provider = create_album_genre_provider(
            source, cfg, prefer_scraperapi=prefer_scraperapi, paced=True
        )

    if not provider.available():
        print(
            f"Genre provider '{provider.name}' unavailable for {source}; skipping."
        )
        if owns_provider:
            provider.close()
        return

    cursor = conn.cursor()
    cursor.execute(
        f"SELECT album_id, album_name, artist_name, mbid FROM albums "
        f"WHERE {column} IS NULL OR {column} = ''"
    )
    albums = cursor.fetchall()
    if not albums:
        print(f"No albums missing {column}; skipping.")
        if owns_provider:
            provider.close()
        return

    print(f"Filling {column} for {len(albums)} albums via {provider.name}...")
    updated = 0
    try:
        for album_id, album_name, artist_name, mbid in albums:
            if not album_name:
                continue
            try:
                genres = provider.fetch_genres(
                    artist_name or "",
                    album_name,
                    mbid=mbid,
                )
            except Exception as e:
                print(f"[{provider.name}] fetch error for {artist_name} - {album_name}: {e}")
                genres = None
            if not genres:
                if verbose:
                    print(f"[{source}] no genres for {artist_name} - {album_name}")
                continue
            if source == "rym":
                cursor.execute(
                    "UPDATE albums SET genre_rym=?, genre=? WHERE album_id=?",
                    (genres, genres, album_id),
                )
            else:
                cursor.execute(
                    f"UPDATE albums SET {column}=? WHERE album_id=?",
                    (genres, album_id),
                )
            updated += 1
            if verbose:
                print(f"[{source}] {artist_name} - {album_name}: {genres}")
            if updated % 25 == 0:
                conn.commit()
                if not verbose:
                    print(f"  committed {updated} {column} updates")
        conn.commit()
        print(f"Updated {updated} albums for {column}.")
    finally:
        if owns_provider:
            provider.close()


def fill_genres_interleaved(
    conn,
    album_sources: Sequence[str],
    config: Optional[Config] = None,
    *,
    prefer_scraperapi: Optional[bool] = None,
    spotify_token: Optional[str] = None,
    include_spotify_artists: bool = False,
    verbose: Optional[bool] = None,
) -> None:
    """
    Round-robin empty-only genre fills across APIs.

    While one source is in its polite cooldown, work another source's queue so
    MusicBrainz / Discogs / Last.fm (/ Spotify artists) share wall-clock time
    instead of running as long sequential blocks.

    ``verbose`` (default from ``config.genre_verbose``, currently True) prints
    every success/miss; quiet mode only prints periodic progress summaries.
    """
    cfg = config or get_config()
    if verbose is None:
        verbose = getattr(cfg, "genre_verbose", True)
    cursor = conn.cursor()

    providers: Dict[str, GenreProvider] = {}
    queues: Dict[str, Deque[tuple]] = {}
    next_ok: Dict[str, float] = {}
    updated: Dict[str, int] = {}

    for source in album_sources:
        source = (source or "").strip().lower()
        if source not in INTERLEAVABLE_ALBUM_SOURCES:
            continue
        column = ALBUM_SOURCE_COLUMNS[source]
        provider = create_album_genre_provider(
            source, cfg, prefer_scraperapi=prefer_scraperapi, paced=False
        )
        if not provider.available():
            print(f"Interleave: '{source}' unavailable; skipping.")
            provider.close()
            continue
        cursor.execute(
            f"SELECT album_id, album_name, artist_name, mbid FROM albums "
            f"WHERE {column} IS NULL OR {column} = ''"
        )
        rows = [r for r in cursor.fetchall() if r[1]]
        if not rows:
            print(f"Interleave: no albums missing {column}.")
            provider.close()
            continue
        providers[source] = provider
        queues[source] = deque(rows)
        next_ok[source] = 0.0
        updated[source] = 0
        print(f"Interleave: queued {len(rows)} albums for {source}")

    if include_spotify_artists and spotify_token:
        cursor.execute(
            """
            SELECT artist_id, artist_name, spotify_url
            FROM artists
            WHERE genre_spotify IS NULL OR genre_spotify = ''
            """
        )
        rows = cursor.fetchall()
        if rows:
            queues["spotify"] = deque(rows)
            next_ok["spotify"] = 0.0
            updated["spotify"] = 0
            print(f"Interleave: queued {len(rows)} artists for spotify")
        else:
            print("Interleave: no artists missing genre_spotify.")

    if not queues:
        print("Interleave: nothing to fill.")
        return

    total_remaining = sum(len(q) for q in queues.values())
    print(
        f"Interleave: starting with {total_remaining} tasks across "
        f"{', '.join(queues)}..."
    )
    # Fair rotation so a fast source (Spotify @ 0.2s) cannot starve slower ones.
    rotation = list(queues.keys())
    rot_idx = 0
    attempted = {s: 0 for s in queues}
    rate_hits: Dict[tuple, int] = {}
    commits = 0
    status_every = 50

    def _status_line() -> str:
        parts = []
        for s in sorted(set(list(updated) + list(queues))):
            left = len(queues.get(s, ()))
            parts.append(f"{s}: {updated.get(s, 0)} ok / {left} left")
        return " | ".join(parts)

    try:
        while queues:
            now = time.monotonic()
            ready = [s for s in queues if next_ok[s] <= now]
            if not ready:
                soonest = min((next_ok[s], s) for s in queues)
                wait = max(0.0, soonest[0] - now)
                if wait > 0:
                    time.sleep(wait)
                ready = [s for s in queues if next_ok[s] <= time.monotonic()]
                if not ready:
                    ready = [soonest[1]]

            # Round-robin among ready sources (not "whichever cooldown ended first").
            source = ready[0]
            for _ in range(len(rotation)):
                candidate = rotation[rot_idx % len(rotation)]
                rot_idx += 1
                if candidate in ready:
                    source = candidate
                    break

            item = queues[source].popleft()
            if not queues[source]:
                del queues[source]
            attempted[source] = attempted.get(source, 0) + 1

            try:
                if source == "spotify":
                    artist_id, artist_name, spotify_url = item
                    sp_id = _spotify_artist_id_from_url(spotify_url)
                    genres = fetch_spotify_artist_genres(
                        spotify_token or "",
                        artist_id=sp_id,
                        artist_name=artist_name,
                    )
                    if genres:
                        cursor.execute(
                            "UPDATE artists SET genre_spotify=? WHERE artist_id=?",
                            (genres, artist_id),
                        )
                        updated[source] += 1
                        if verbose:
                            print(f"[spotify] {artist_name}: {genres}")
                    elif verbose:
                        print(f"[spotify] no genres for {artist_name}")
                else:
                    album_id, album_name, artist_name, mbid = item
                    provider = providers[source]
                    genres = provider.fetch_genres(
                        artist_name or "",
                        album_name,
                        mbid=mbid,
                    )
                    if genres:
                        column = ALBUM_SOURCE_COLUMNS[source]
                        cursor.execute(
                            f"UPDATE albums SET {column}=? WHERE album_id=?",
                            (genres, album_id),
                        )
                        updated[source] += 1
                        if verbose:
                            print(f"[{source}] {artist_name} - {album_name}: {genres}")
                    elif verbose:
                        print(f"[{source}] no genres for {artist_name} - {album_name}")
                next_ok[source] = time.monotonic() + SOURCE_MIN_INTERVAL.get(
                    source, 1.0
                )
            except GenreRateLimitError as e:
                # Cool this source down and keep serving others. Re-queue a few
                # times, then leave empty for a later update run.
                item_key = (source, item[0])
                rate_hits[item_key] = rate_hits.get(item_key, 0) + 1
                if rate_hits[item_key] <= 3:
                    queues.setdefault(source, deque()).append(item)
                    if source not in rotation:
                        rotation.append(source)
                    print(
                        f"[{source}] rate-limited — cooling {max(e.retry_after, 30.0):.0f}s, "
                        f"re-queued ({rate_hits[item_key]}/3); continuing other sources"
                    )
                else:
                    print(
                        f"[{source}] dropping id={item[0]} after repeated rate limits "
                        f"(will retry on a future update)"
                    )
                next_ok[source] = time.monotonic() + max(e.retry_after, 30.0)
            except Exception as e:
                print(f"[{source}] interleaved fetch error: {e}")
                next_ok[source] = time.monotonic() + SOURCE_MIN_INTERVAL.get(
                    source, 1.0
                )

            commits += 1
            if commits % 25 == 0:
                conn.commit()
            if commits % status_every == 0:
                print(f"  progress [{commits} tasks]: {_status_line()}")

        conn.commit()
        summary = ", ".join(f"{s}={n}" for s, n in sorted(updated.items()))
        print(f"Interleave complete: {summary}")
    finally:
        for provider in providers.values():
            provider.close()


def _spotify_artist_id_from_url(url: Optional[str]) -> Optional[str]:
    if not url:
        return None
    # https://open.spotify.com/artist/{id} or spotify:artist:{id}
    if "spotify:artist:" in url:
        return url.split("spotify:artist:")[-1].split("?")[0]
    if "/artist/" in url:
        return url.split("/artist/")[-1].split("?")[0].split("/")[0]
    return None


def fetch_spotify_artist_genres(
    access_token: str,
    *,
    artist_id: Optional[str] = None,
    artist_name: Optional[str] = None,
    timeout: int = 30,
) -> Optional[str]:
    """Fetch Spotify artist genres by id, or search by name. Artist-level only."""
    if not access_token:
        return None
    headers = {"Authorization": f"Bearer {access_token}"}
    try:
        if not artist_id and artist_name:
            response = requests.get(
                "https://api.spotify.com/v1/search",
                headers=headers,
                params={"q": artist_name, "type": "artist", "limit": 1},
                timeout=timeout,
            )
            if response.status_code != 200:
                print(f"[spotify-genres] search HTTP {response.status_code}")
                return None
            items = (response.json().get("artists") or {}).get("items") or []
            if not items:
                return None
            artist_id = items[0].get("id")
            # Prefer genres from search payload when present.
            search_genres = items[0].get("genres") or []
            if search_genres:
                return _join_genres(search_genres)

        if not artist_id:
            return None

        response = requests.get(
            f"https://api.spotify.com/v1/artists/{artist_id}",
            headers=headers,
            timeout=timeout,
        )
        if response.status_code != 200:
            print(f"[spotify-genres] artist HTTP {response.status_code}")
            return None
        return _join_genres(response.json().get("genres") or [])
    except requests.exceptions.RequestException as e:
        print(f"[spotify-genres] request error: {e}")
        return None


def fill_spotify_artist_genres(
    conn,
    access_token: str,
    *,
    verbose: Optional[bool] = None,
    config: Optional[Config] = None,
) -> None:
    """Fill empty ``artists.genre_spotify`` only (never copies onto albums)."""
    if not access_token:
        print("No Spotify token; skipping artist genre fill.")
        return

    cfg = config or get_config()
    if verbose is None:
        verbose = getattr(cfg, "genre_verbose", True)

    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT artist_id, artist_name, spotify_url
        FROM artists
        WHERE genre_spotify IS NULL OR genre_spotify = ''
        """
    )
    artists = cursor.fetchall()
    if not artists:
        print("No artists missing genre_spotify; skipping.")
        return

    print(f"Filling genre_spotify for {len(artists)} artists...")
    updated = 0
    for i, (artist_id, artist_name, spotify_url) in enumerate(artists, start=1):
        sp_id = _spotify_artist_id_from_url(spotify_url)
        genres = fetch_spotify_artist_genres(
            access_token, artist_id=sp_id, artist_name=artist_name
        )
        if genres:
            cursor.execute(
                "UPDATE artists SET genre_spotify=? WHERE artist_id=?",
                (genres, artist_id),
            )
            updated += 1
            if verbose:
                print(f"[spotify] {artist_name}: {genres}")
        elif verbose:
            print(f"[spotify] no genres for {artist_name}")
        if i % 10 == 0:
            time.sleep(1)
        if updated and updated % 25 == 0:
            conn.commit()
    conn.commit()
    print(f"Updated genre_spotify for {updated} artists.")


def update_configured_genres(
    conn,
    config: Optional[Config] = None,
    *,
    prefer_scraperapi: Optional[bool] = None,
    spotify_token: Optional[str] = None,
) -> None:
    """
    Run empty-only fills for configured album sources, then Spotify artist genres.

    Interleavable HTTP APIs (MusicBrainz / Discogs / Last.fm, plus Spotify
    artists when enabled) share one round-robin scheduler. RYM stays sequential
    via the dedicated URL-aware loop in :mod:`musiclibrary.rym`.
    """
    from musiclibrary.db.core import ensure_genre_columns
    from musiclibrary.rym import update_rym_genres

    cfg = config or get_config()
    ensure_genre_columns(conn)

    fetch_list = [
        (s or "").strip().lower()
        for s in cfg.genre_fetch_albums
        if (s or "").strip()
    ]
    interleave = getattr(cfg, "genre_interleave", True)
    interleavable = [s for s in fetch_list if s in INTERLEAVABLE_ALBUM_SOURCES]
    rym_requested = "rym" in fetch_list
    other = [
        s for s in fetch_list
        if s not in INTERLEAVABLE_ALBUM_SOURCES and s != "rym"
    ]

    if interleave and (interleavable or cfg.genre_fetch_artist_spotify):
        try:
            fill_genres_interleaved(
                conn,
                interleavable,
                cfg,
                prefer_scraperapi=prefer_scraperapi,
                spotify_token=spotify_token,
                include_spotify_artists=bool(cfg.genre_fetch_artist_spotify),
            )
        except Exception as e:
            print(f"Interleaved genre fill skipped due to error: {e}")
    else:
        for source in interleavable:
            try:
                fill_album_genres(
                    conn, source, cfg, prefer_scraperapi=prefer_scraperapi
                )
            except Exception as e:
                print(f"Genre fill for '{source}' skipped due to error: {e}")
        if cfg.genre_fetch_artist_spotify:
            try:
                fill_spotify_artist_genres(conn, spotify_token or "")
            except Exception as e:
                print(f"Spotify artist genre fill skipped due to error: {e}")

    for source in other:
        print(f"Skipping unknown genre fetch source: {source}")

    if rym_requested:
        try:
            update_rym_genres(
                conn,
                use_scraperapi=prefer_scraperapi
                if prefer_scraperapi is not None
                else cfg.use_scraperapi,
            )
        except Exception as e:
            print(f"Genre fill for 'rym' skipped due to error: {e}")
