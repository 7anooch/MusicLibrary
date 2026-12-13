"""
MusicBrainz (and Discogs helper) client (Phase 3).

Wraps :mod:`musicbrainz_functions` with optional config for consistency
with other API clients.
"""
from __future__ import annotations

from typing import Any, Optional

from config import Config, get_config
import musicbrainz_functions as mb


class MusicBrainzClient:
    """Façade over MusicBrainz enrichment helpers."""

    def __init__(self, config: Optional[Config] = None):
        self.config = config or get_config()

    @classmethod
    def from_config(cls, config: Optional[Config] = None) -> "MusicBrainzClient":
        return cls(config)

    def search_release_mbid(self, artist_name: str, album_name: str, **kwargs: Any) -> Any:
        return mb.search_release_mbid(artist_name, album_name, **kwargs)

    def update_album_mbids(self, conn) -> Any:
        return mb.update_album_mbid(conn)

    def update_release_info(self, conn) -> Any:
        return mb.update_release_info(conn)

    def get_cover_art_url(self, artist_name: str, album_name: str) -> Any:
        return mb.get_cover_art_url(artist_name, album_name)

    def get_release_year(self, artist_name: str, album_name: str) -> Any:
        return mb.get_musicbrainz_release_year(artist_name, album_name)

    def get_discogs_cover_art_url(self, artist_name: str, album_name: str) -> Any:
        return mb.get_discogs_cover_art_url(artist_name, album_name)

    def get_discogs_artist_image_url(self, artist_name: str) -> Any:
        return mb.get_discogs_artist_image_url(artist_name)
