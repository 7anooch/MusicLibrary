"""
Spotify API client (Phase 3).

Wraps :mod:`spotify_functions` and owns the modern playlist HTTP paths
(``POST /me/playlists``, ``POST /playlists/{id}/items``).
"""
from __future__ import annotations

import json
from typing import Any, Iterable, List, Optional, Sequence

import requests

from config import Config, get_config
import spotify_functions as sf


class SpotifyClient:
    """Façade for Spotify auth, library reads, and playlist writes."""

    def __init__(
        self,
        config: Optional[Config] = None,
        *,
        access_token: Optional[str] = None,
    ):
        self.config = config or get_config()
        self.access_token = access_token

    @classmethod
    def from_config(
        cls,
        config: Optional[Config] = None,
        **kwargs: Any,
    ) -> "SpotifyClient":
        return cls(config, **kwargs)

    @property
    def enabled(self) -> bool:
        return self.config.use_spotify

    @property
    def client_id(self) -> str:
        return self.config.spotify_client_id

    @property
    def client_secret(self) -> str:
        return self.config.spotify_client_secret

    @property
    def redirect_uri(self) -> str:
        return self.config.spotify_redirect_uri

    @property
    def scope(self) -> str:
        return self.config.spotify_scope

    def authorize(self, scope: Optional[str] = None) -> Optional[str]:
        """Interactive OAuth; stores and returns an access token."""
        token = sf.get_spotify_access_token(
            self.client_id,
            self.client_secret,
            self.redirect_uri,
            scope or self.scope,
        )
        self.access_token = token
        return token

    def is_token_valid(self, token: Optional[str] = None) -> bool:
        return bool(sf.is_spotify_token_valid(token or self.access_token))

    def fetch_saved_albums(
        self,
        access_token: Optional[str] = None,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> Any:
        return sf.fetch_spotify_saved_albums(
            access_token or self.access_token,
            limit=limit,
            offset=offset,
        )

    def save_saved_albums_to_db(self, conn, access_token: Optional[str] = None) -> Any:
        return sf.save_spotify_saved_albums_to_db(
            conn, access_token or self.access_token
        )

    def update_artist_and_album_urls(self, conn, access_token: Optional[str] = None) -> Any:
        return sf.update_artist_and_album_urls(
            conn, access_token or self.access_token
        )

    def update_spotify_data(self, conn, access_token: Optional[str] = None) -> Any:
        return sf.update_spotify_data(conn, access_token or self.access_token)

    def update_album_durations(self, conn) -> Any:
        return sf.update_album_durations(conn)

    @staticmethod
    def url_to_uri(spotify_url: Optional[str]) -> Optional[str]:
        """Convert an open.spotify.com album URL to a ``spotify:album:`` URI."""
        if not spotify_url:
            return None
        uri = sf.url_to_uri(spotify_url)
        if not uri:
            return None
        # Strip query/fragment if present on the id segment
        if "?" in uri or "#" in uri:
            base, _, _rest = uri.partition("?")
            base, _, _rest = base.partition("#")
            return base
        return uri

    def _auth_headers(self, token: Optional[str] = None) -> dict:
        tok = token or self.access_token
        if not tok:
            raise ValueError("Spotify access token is required")
        return {
            "Authorization": f"Bearer {tok}",
            "Content-Type": "application/json",
        }

    def create_playlist(
        self,
        name: str,
        *,
        public: bool = True,
        collaborative: bool = False,
        description: str = "",
        access_token: Optional[str] = None,
    ) -> Optional[dict]:
        """Create a playlist via ``POST /me/playlists`` (not the removed users URL)."""
        response = requests.post(
            "https://api.spotify.com/v1/me/playlists",
            headers=self._auth_headers(access_token),
            data=json.dumps(
                {
                    "name": name,
                    "public": public,
                    "collaborative": collaborative,
                    "description": description,
                }
            ),
            timeout=30,
        )
        if response.status_code == 201:
            return response.json()
        print(f"Spotify create_playlist failed: {response.status_code} {response.text[:200]}")
        return None

    def add_playlist_items(
        self,
        playlist_id: str,
        uris: Sequence[str],
        *,
        access_token: Optional[str] = None,
    ) -> bool:
        """Add items via ``POST /playlists/{id}/items``."""
        if not uris:
            return True
        response = requests.post(
            f"https://api.spotify.com/v1/playlists/{playlist_id}/items",
            headers=self._auth_headers(access_token),
            data=json.dumps({"uris": list(uris)}),
            timeout=30,
        )
        ok = response.status_code in (200, 201)
        if not ok:
            print(
                f"Spotify add_playlist_items failed: "
                f"{response.status_code} {response.text[:200]}"
            )
        return ok

    def get_album_tracks(
        self,
        album_id_or_uri: str,
        *,
        access_token: Optional[str] = None,
    ) -> List[str]:
        """Return track URIs for an album id or spotify:album URI."""
        album_id = album_id_or_uri
        if album_id.startswith("spotify:album:"):
            album_id = album_id.split(":")[-1]
        elif "open.spotify.com/album/" in album_id:
            album_id = album_id.rstrip("/").split("/")[-1].split("?")[0]

        response = requests.get(
            f"https://api.spotify.com/v1/albums/{album_id}/tracks",
            headers=self._auth_headers(access_token),
            params={"limit": 50},
            timeout=30,
        )
        if response.status_code != 200:
            print(f"Spotify get_album_tracks failed: {response.status_code}")
            return []
        items = response.json().get("items") or []
        return [t["uri"] for t in items if t.get("uri")]
