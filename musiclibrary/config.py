"""
Application configuration loaded from keys.json (or MUSICLIBRARY_KEYS).

Phase 1 of the OOP refactor: one place to read settings instead of every
module opening keys.json independently.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Optional, Union

PathLike = Union[str, Path]

DEFAULT_KEYS_PATH = Path(os.environ.get("MUSICLIBRARY_KEYS", "keys.json"))


def _normalize_spotify_redirect(uri: str) -> str:
    """Spotify disallows localhost aliases; prefer 127.0.0.1."""
    if uri and "localhost" in uri:
        return uri.replace("localhost", "127.0.0.1")
    return uri


@dataclass
class Config:
    """Typed view of keys.json plus a few derived flags."""

    path: Path
    raw: Dict[str, Any] = field(repr=False)

    spotify_client_id: str = ""
    spotify_client_secret: str = ""
    spotify_redirect_uri: str = "http://127.0.0.1:8080/callback"
    spotify_scope: str = "user-top-read user-library-read"
    use_spotify: bool = False

    lastfm_api_key: str = ""
    lastfm_secret: str = ""
    lastfm_user: str = ""

    database_name: str = "MusicLibrary.db"

    scraperapi_key: str = ""
    use_scraperapi: bool = False

    discogs_token: str = ""
    criteria_to_keep: Dict[str, Any] = field(default_factory=dict)

    # Multi-source genres (album sources + optional Spotify artist fill)
    genre_album_sources: list = field(
        default_factory=lambda: ["rym", "musicbrainz", "discogs", "lastfm"]
    )
    genre_fetch_albums: list = field(
        default_factory=lambda: ["musicbrainz", "discogs", "lastfm", "rym"]
    )
    genre_fetch_artist_spotify: bool = True
    genre_interleave: bool = True
    # Per-item genre fetch logging (useful while testing; set false for quieter runs).
    genre_verbose: bool = True
    # Min co-occurrence weight when expanding "include related" filters.
    genre_related_min_weight: float = 5.0

    @classmethod
    def load(cls, path: Optional[PathLike] = None) -> "Config":
        """
        Load configuration from a JSON file.

        Args:
            path: Path to keys.json. Defaults to MUSICLIBRARY_KEYS env var,
                  or ``keys.json`` in the current working directory.

        Raises:
            FileNotFoundError: If the keys file does not exist.
            json.JSONDecodeError: If the file is not valid JSON.
            KeyError: If a required top-level section is missing.
        """
        keys_path = Path(path) if path is not None else DEFAULT_KEYS_PATH
        with keys_path.open("r", encoding="utf-8") as f:
            raw = json.load(f)

        spotify = raw["spotify"]
        lastfm = raw["lastfm"]
        database = raw["database"]
        scraperapi = raw.get("scraperapi", {})
        discogs = raw.get("discogs", {})
        genres = raw.get("genres", {})

        use_spotify = str(spotify.get("use", "no")).lower() == "yes"
        use_scraperapi = str(scraperapi.get("use", "no")).lower() == "yes"

        db_name = os.environ.get("MUSICLIBRARY_DB", database.get("name", "MusicLibrary.db"))
        redirect = _normalize_spotify_redirect(
            spotify.get("redirect_uri", "http://127.0.0.1:8080/callback")
        )

        album_sources = genres.get(
            "album_sources", ["rym", "musicbrainz", "discogs", "lastfm"]
        )
        fetch_albums = genres.get(
            "fetch_albums", ["musicbrainz", "discogs", "lastfm", "rym"]
        )
        fetch_artist_spotify = genres.get("fetch_artist_spotify", True)
        if isinstance(fetch_artist_spotify, str):
            fetch_artist_spotify = fetch_artist_spotify.lower() in ("yes", "true", "1")
        interleave = genres.get("interleave", True)
        if isinstance(interleave, str):
            interleave = interleave.lower() in ("yes", "true", "1")
        verbose = genres.get("verbose", True)
        if isinstance(verbose, str):
            verbose = verbose.lower() in ("yes", "true", "1")
        related_min_weight = float(genres.get("related_min_weight", 5))

        return cls(
            path=keys_path.resolve(),
            raw=raw,
            spotify_client_id=spotify.get("client_id", ""),
            spotify_client_secret=spotify.get("client_secret", ""),
            spotify_redirect_uri=redirect,
            spotify_scope=spotify.get("scope", "user-top-read user-library-read"),
            use_spotify=use_spotify,
            lastfm_api_key=lastfm.get("api_key", ""),
            lastfm_secret=lastfm.get("secret", ""),
            lastfm_user=lastfm.get("user", ""),
            database_name=db_name,
            scraperapi_key=scraperapi.get("key", ""),
            use_scraperapi=use_scraperapi,
            discogs_token=discogs.get("token", ""),
            criteria_to_keep=dict(raw.get("criteria_to_keep", {})),
            genre_album_sources=list(album_sources),
            genre_fetch_albums=list(fetch_albums),
            genre_fetch_artist_spotify=bool(fetch_artist_spotify),
            genre_interleave=bool(interleave),
            genre_verbose=bool(verbose),
            genre_related_min_weight=related_min_weight,
        )

    def section(self, name: str) -> Dict[str, Any]:
        """Return a raw top-level section (e.g. ``spotify``)."""
        return dict(self.raw.get(name, {}))


_config: Optional[Config] = None


def get_config(
    path: Optional[PathLike] = None,
    *,
    reload: bool = False,
) -> Config:
    """
    Return the process-wide Config singleton.

    The first call loads from ``path`` (or the default keys path). Later calls
    return the same instance unless ``reload=True`` or a new ``path`` is given.
    """
    global _config
    if _config is None or reload or path is not None:
        _config = Config.load(path)
    return _config


def reset_config() -> None:
    """Clear the singleton (mainly for tests)."""
    global _config
    _config = None
