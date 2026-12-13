"""
LibraryStore — SQLite access returning domain models (Phase 4).
"""
from __future__ import annotations

import datetime
from dataclasses import dataclass, field
from typing import Any, List, Optional, Sequence

from musiclibrary.config import Config, get_config
from musiclibrary.database import Database
from musiclibrary.models import Album, Artist, Track, albums_from_rows


@dataclass
class AlbumFilter:
    """GUI-style album query filters."""

    genres: Sequence[str] = field(default_factory=list)
    genre_operator: str = "OR"  # OR | AND
    lower_year: Optional[str] = None
    upper_year: Optional[str] = None
    lower_scrobbles: Optional[str] = None
    upper_scrobbles: Optional[str] = None
    saved_only: bool = False
    exclude_saved: bool = False
    last_heard: str = "Anytime"
    order_by: str = "artist_name, album_name"


# Whitelist for ORDER BY (never interpolate free-form user text).
_ORDER_BY_ALLOWED = {
    "artist_name, album_name",
    "album_name",
    "artist_name",
    "release_year",
    "scrobble_count",
    "last_played",
}


class LibraryStore:
    """
    Read/query helper for albums, artists, and tracks.

    Does not own schema migrations; uses :class:`database.Database`.
    """

    def __init__(self, database: Optional[Database] = None, config: Optional[Config] = None):
        self.config = config or get_config()
        self.db = database or Database.from_config(self.config)

    @classmethod
    def from_config(cls, config: Optional[Config] = None) -> "LibraryStore":
        cfg = config or get_config()
        return cls(Database.from_config(cfg), cfg)

    def connect(self):
        return self.db.connect()

    def close(self) -> None:
        self.db.close()

    def table_exists(self, table_name: str) -> bool:
        row = self.db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
            (table_name,),
        ).fetchone()
        return row is not None

    def count(self, table_name: str) -> int:
        if not self.table_exists(table_name):
            return 0
        # Internal table names only
        return int(self.db.execute(f'SELECT COUNT(*) FROM "{table_name}"').fetchone()[0])

    def counts(self) -> dict:
        return {
            "albums": self.count("albums"),
            "artists": self.count("artists"),
            "tracks": self.count("tracks"),
            "saved_albums": self.count("saved_albums"),
            "playlist": self.count("playlist"),
        }

    def distinct_genres(self) -> List[str]:
        if not self.table_exists("albums"):
            return []
        rows = self.db.execute("SELECT DISTINCT genre FROM albums").fetchall()
        genres = set()
        for (genre_cell,) in rows:
            if not genre_cell:
                continue
            for part in genre_cell.split(", "):
                if part:
                    genres.add(part)
        return sorted(genres)

    def get_album(self, album_id: int) -> Optional[Album]:
        cur = self.db.execute(
            "SELECT * FROM albums WHERE album_id = ?", (album_id,)
        )
        row = cur.fetchone()
        if not row:
            return None
        cols = [d[0] for d in cur.description]
        return Album.from_row(row, cols)

    def list_albums(self, album_filter: Optional[AlbumFilter] = None) -> List[Album]:
        """Return albums matching GUI filters (defaults to all, ordered)."""
        if not self.table_exists("albums"):
            return []

        album_filter = album_filter or AlbumFilter()
        query = (
            "SELECT album_id, album_name, artist_id, artist_name, scrobble_count, "
            "release_year, saved, num_tracks, genre, release_type, cover_art_url, "
            "spotify_url, last_played, spotify_uri, mbid, country, release_length, "
            "tracks_mb, spotify_id FROM albums"
        )
        conditions: List[str] = []
        params: List[Any] = []

        if album_filter.genres:
            genre_conditions = []
            for genre in album_filter.genres:
                genre_conditions.append("genre LIKE ?")
                params.append(f"%{genre}%")
            op = " AND " if album_filter.genre_operator.upper() == "AND" else " OR "
            conditions.append("(" + op.join(genre_conditions) + ")")

        if album_filter.lower_year and album_filter.upper_year:
            conditions.append("release_year BETWEEN ? AND ?")
            params.extend([album_filter.lower_year, album_filter.upper_year])
        elif album_filter.lower_year:
            conditions.append("release_year >= ?")
            params.append(album_filter.lower_year)
        elif album_filter.upper_year:
            conditions.append("release_year <= ?")
            params.append(album_filter.upper_year)

        if album_filter.lower_scrobbles and album_filter.upper_scrobbles:
            conditions.append("scrobble_count BETWEEN ? AND ?")
            params.extend([album_filter.lower_scrobbles, album_filter.upper_scrobbles])
        elif album_filter.lower_scrobbles:
            conditions.append("scrobble_count >= ?")
            params.append(album_filter.lower_scrobbles)
        elif album_filter.upper_scrobbles:
            conditions.append("scrobble_count <= ?")
            params.append(album_filter.upper_scrobbles)

        # Match GUI: saved='saved' / saved IS NULL
        if album_filter.saved_only:
            conditions.append("saved = 'saved'")
        elif album_filter.exclude_saved:
            conditions.append("saved IS NULL")

        last_heard = album_filter.last_heard or "Anytime"
        if last_heard != "Anytime":
            # Mirrors main.py update_album_list (including Years / Half a decade quirk).
            delta_days = {
                "Past week": 7,
                "Past month": 30,
                "Past 3 months": 90,
                "Past 6 months": 180,
                "Past year": 365,
                "Years": 1825,
                "Half a decade or more": 1825,
            }.get(last_heard)
            if delta_days is not None:
                ts = int(
                    (datetime.datetime.now() - datetime.timedelta(days=delta_days)).timestamp()
                )
                conditions.append("last_played >= ?")
                params.append(ts)

        if conditions:
            query += " WHERE " + " AND ".join(conditions)

        order = album_filter.order_by if album_filter.order_by in _ORDER_BY_ALLOWED else (
            "artist_name, album_name"
        )
        query += f" ORDER BY {order}"

        cur = self.db.execute(query, tuple(params))
        cols = [d[0] for d in cur.description]
        return albums_from_rows(cur.fetchall(), cols)

    def list_artists(self, limit: Optional[int] = None) -> List[Artist]:
        if not self.table_exists("artists"):
            return []
        sql = (
            "SELECT artist_id, artist_name, artist_image, spotify_url, genre, "
            "last_played, scrobble_count FROM artists ORDER BY artist_name"
        )
        params: tuple = ()
        if limit is not None:
            sql += " LIMIT ?"
            params = (int(limit),)
        cur = self.db.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return [Artist.from_row(r, cols) for r in cur.fetchall()]

    def tracks_for_album(self, album_name: str, artist_name: str) -> List[Track]:
        if not self.table_exists("tracks"):
            return []
        cur = self.db.execute(
            "SELECT track_id, track_name, artist_name, album_name, timestamp, "
            "scrobble_count, mbid FROM tracks "
            "WHERE album_name = ? AND artist_name = ?",
            (album_name, artist_name),
        )
        cols = [d[0] for d in cur.description]
        return [Track.from_row(r, cols) for r in cur.fetchall()]
