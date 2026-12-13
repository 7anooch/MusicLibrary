"""
Last.fm API client (Phase 3).

Wraps :mod:`lastfm_functions` with settings from :class:`config.Config`.
Legacy modules remain the source of HTTP/SQL details for now.
"""
from __future__ import annotations

from typing import Any, Optional

from config import Config, get_config
import lastfm_functions as lf


class LastFmClient:
    """Thin façade over Last.fm helpers used by the update pipeline."""

    def __init__(self, config: Optional[Config] = None):
        self.config = config or get_config()

    @classmethod
    def from_config(cls, config: Optional[Config] = None) -> "LastFmClient":
        return cls(config)

    @property
    def api_key(self) -> str:
        return self.config.lastfm_api_key

    @property
    def api_secret(self) -> str:
        return self.config.lastfm_secret

    @property
    def user(self) -> str:
        return self.config.lastfm_user

    def fetch_and_save_scrobbles(self, conn) -> Any:
        """Full history fetch used on first-time setup."""
        return lf.fetch_and_save_scrobbles(conn, self.api_key, self.user)

    def fetch_scrobbles(
        self,
        conn,
        *,
        from_timestamp=None,
        limit=None,
    ) -> Any:
        """Incremental scrobble fetch for updates."""
        return lf.fetch_lastfm_scrobbles(
            conn,
            self.api_key,
            self.api_secret,
            self.user,
            from_timestamp=from_timestamp,
            limit=limit,
        )

    def update_release_years(self, conn) -> Any:
        return lf.update_albums_with_lastfm_release_years(conn, self.api_key)

    def update_cover_arts(self, conn) -> Any:
        return lf.update_albums_with_cover_arts(conn, self.api_key)

    def update_artist_images(self, conn) -> Any:
        return lf.update_artists_with_images(conn)

    def get_cover_art_url(self, artist_name: str, album_name: str) -> Any:
        return lf.get_lastfm_cover_art_url(self.api_key, artist_name, album_name)

    def get_release_year(self, artist_name: str, album_name: str) -> Any:
        return lf.get_lastfm_release_year(artist_name, album_name, self.api_key)
