"""
LibraryStore — SQLite access returning domain models (Phase 4).
"""
from __future__ import annotations

import datetime
from dataclasses import dataclass, field
from typing import Any, Iterable, List, Optional, Sequence, Set, Tuple

from musiclibrary.config import Config, get_config
from musiclibrary.database import Database
from musiclibrary.db.core import ensure_genre_columns
from musiclibrary.genre_graph import (
    GenreGraph,
    ensure_genre_graph_tables,
    graph_has_hierarchy,
    load_genre_graph,
    rebuild_genre_graph,
)
from musiclibrary.models import Album, Artist, Track, albums_from_rows

# Album genre columns keyed by GUI/source id. Spotify is artist-level (special).
ALBUM_GENRE_SOURCE_COLUMNS = {
    "rym": "genre_rym",
    "musicbrainz": "genre_musicbrainz",
    "discogs": "genre_discogs",
    "lastfm": "genre_lastfm",
}


@dataclass
class AlbumFilter:
    """GUI-style album query filters."""

    genres: Sequence[str] = field(default_factory=list)
    genre_operator: str = "OR"  # OR | AND
    genre_source: str = "rym"  # rym | musicbrainz | discogs | lastfm | spotify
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

    Schema migration for genre columns runs on connect via
    :func:`ensure_genre_columns`.
    """

    def __init__(self, database: Optional[Database] = None, config: Optional[Config] = None):
        self.config = config or get_config()
        self.db = database or Database.from_config(self.config)
        self._genre_schema_ready = False

    @classmethod
    def from_config(cls, config: Optional[Config] = None) -> "LibraryStore":
        cfg = config or get_config()
        return cls(Database.from_config(cfg), cfg)

    def connect(self):
        conn = self.db.connect()
        self._ensure_genre_schema()
        return conn

    def _ensure_genre_schema(self) -> None:
        if self._genre_schema_ready:
            return
        conn = self.db.connect()
        ensure_genre_columns(conn)
        ensure_genre_graph_tables(conn)
        self._genre_schema_ready = True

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

    @staticmethod
    def _normalize_genre_source(source: Optional[str]) -> str:
        key = (source or "rym").strip().lower()
        if key in ALBUM_GENRE_SOURCE_COLUMNS or key == "spotify":
            return key
        return "rym"

    def _genre_column_for_source(self, source: str) -> str:
        """SQL expression / column for album-level sources (not Spotify)."""
        source = self._normalize_genre_source(source)
        if source == "rym":
            # Prefer genre_rym; fall back to legacy genre for older rows.
            return "COALESCE(NULLIF(genre_rym, ''), genre)"
        return ALBUM_GENRE_SOURCE_COLUMNS[source]

    def distinct_genres(self, source: str = "rym") -> List[str]:
        self._ensure_genre_schema()
        source = self._normalize_genre_source(source)
        genres = set()

        if source == "spotify":
            if not self.table_exists("artists"):
                return []
            rows = self.db.execute(
                "SELECT DISTINCT genre_spotify FROM artists "
                "WHERE genre_spotify IS NOT NULL AND genre_spotify != ''"
            ).fetchall()
        else:
            if not self.table_exists("albums"):
                return []
            col = self._genre_column_for_source(source)
            rows = self.db.execute(
                f"SELECT DISTINCT {col} FROM albums "
                f"WHERE {col} IS NOT NULL AND {col} != ''"
            ).fetchall()

        for (genre_cell,) in rows:
            if not genre_cell:
                continue
            for part in genre_cell.split(","):
                part = part.strip()
                if part:
                    genres.add(part)
        return sorted(genres)

    def ensure_genre_graph(self, source: str = "rym", *, rebuild: bool = False) -> GenreGraph:
        """Load hierarchy for ``source``, rebuilding if missing or requested."""
        self._ensure_genre_schema()
        source = self._normalize_genre_source(source)
        conn = self.db.connect()
        if rebuild or not graph_has_hierarchy(conn, source):
            return rebuild_genre_graph(conn, source)
        return load_genre_graph(conn, source)

    def load_genre_graph(self, source: str = "rym") -> GenreGraph:
        self._ensure_genre_schema()
        return load_genre_graph(
            self.db.connect(), self._normalize_genre_source(source)
        )

    def _non_genre_filter_sql(
        self, album_filter: AlbumFilter
    ) -> Tuple[str, List[Any]]:
        """WHERE clause for filters excluding genre selection."""
        conditions: List[str] = []
        params: List[Any] = []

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

        if album_filter.saved_only:
            conditions.append("saved = 'saved'")
        elif album_filter.exclude_saved:
            conditions.append("saved IS NULL")

        last_heard = album_filter.last_heard or "Anytime"
        if last_heard != "Anytime":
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

        where = (" WHERE " + " AND ".join(conditions)) if conditions else ""
        return where, params

    def genre_presence(
        self,
        source: str = "rym",
        album_filter: Optional[AlbumFilter] = None,
    ) -> set:
        """
        Genre tokens present under ``album_filter`` ignoring genre multi-select.

        Used to grey out tree items that would match zero albums.
        """
        self._ensure_genre_schema()
        source = self._normalize_genre_source(source)
        album_filter = album_filter or AlbumFilter(genre_source=source)
        # Ignore genre selection for presence
        base = AlbumFilter(
            genre_source=source,
            lower_year=album_filter.lower_year,
            upper_year=album_filter.upper_year,
            lower_scrobbles=album_filter.lower_scrobbles,
            upper_scrobbles=album_filter.upper_scrobbles,
            saved_only=album_filter.saved_only,
            exclude_saved=album_filter.exclude_saved,
            last_heard=album_filter.last_heard,
        )
        where, params = self._non_genre_filter_sql(base)
        present = set()

        if source == "spotify":
            # Albums whose artists still have spotify genres under album filters.
            sql = (
                "SELECT DISTINCT a.genre_spotify FROM artists a "
                "WHERE a.genre_spotify IS NOT NULL AND a.genre_spotify != '' "
                "AND a.artist_name IN (SELECT artist_name FROM albums" + where + ")"
            )
            rows = self.db.execute(sql, tuple(params)).fetchall()
        else:
            if not self.table_exists("albums"):
                return set()
            col = self._genre_column_for_source(source)
            sql = f"SELECT {col} FROM albums" + where
            rows = self.db.execute(sql, tuple(params)).fetchall()

        for (cell,) in rows:
            if not cell:
                continue
            for part in cell.split(","):
                part = part.strip()
                if part:
                    present.add(part)
        return present

    def albums_for_genres(
        self,
        source: str,
        genres: Sequence[str],
        *,
        limit: int = 100,
        operator: str = "OR",
    ) -> List[Album]:
        """Albums matching any/all of ``genres`` for ``source`` (capped)."""
        names = [g for g in genres if g]
        if not names:
            return []
        return self.list_albums(
            AlbumFilter(
                genres=names,
                genre_operator=operator,
                genre_source=self._normalize_genre_source(source),
            )
        )[: max(0, int(limit))]

    def expand_related_genres(
        self,
        source: str,
        names: Iterable[str],
        *,
        min_weight: Optional[float] = None,
    ) -> Set[str]:
        graph = self.ensure_genre_graph(source)
        weight = (
            self.config.genre_related_min_weight
            if min_weight is None
            else float(min_weight)
        )
        return graph.expand_related(names, min_weight=weight)

    def suggest_related_genres(
        self,
        source: str,
        selected: Sequence[str],
        *,
        limit: int = 12,
        min_weight: Optional[float] = None,
    ) -> List[Tuple[str, float]]:
        """Top related genres not already in ``selected``."""
        graph = self.ensure_genre_graph(source)
        weight = (
            self.config.genre_related_min_weight
            if min_weight is None
            else float(min_weight)
        )
        selected_set = {s for s in selected if s}
        scores: dict = {}
        for name in selected_set:
            for other, w in graph.related_weighted(name, min_weight=weight):
                if other in selected_set:
                    continue
                scores[other] = max(scores.get(other, 0.0), w)
        ranked = sorted(scores.items(), key=lambda t: (-t[1], t[0]))
        return ranked[: max(0, int(limit))]

    def jaccard_similar_albums(
        self,
        source: str,
        seed_albums: Sequence[Album],
        *,
        exclude_ids: Optional[Set[Any]] = None,
        limit: int = 50,
        min_score: float = 0.15,
    ) -> List[Tuple[Album, float]]:
        """
        Albums whose genre-token sets overlap the union of ``seed_albums`` genres
        (Jaccard similarity).
        """
        self._ensure_genre_schema()
        source = self._normalize_genre_source(source)
        exclude = set(exclude_ids or ())
        seed_tokens: Set[str] = set()
        for album in seed_albums:
            if source == "spotify":
                continue
            cell = album.genres_for_source(source) if hasattr(album, "genres_for_source") else None
            if not cell:
                cell = album.genre
            if cell:
                seed_tokens.update(p.strip() for p in cell.split(",") if p.strip())

        if source == "spotify":
            # Use artist spotify genres for seed artists
            for album in seed_albums:
                row = self.db.execute(
                    "SELECT genre_spotify FROM artists WHERE artist_name = ?",
                    (album.artist_name,),
                ).fetchone()
                if row and row[0]:
                    seed_tokens.update(
                        p.strip() for p in row[0].split(",") if p.strip()
                    )

        if not seed_tokens:
            return []

        # Scope candidates to albums sharing any seed genre token.
        candidates = self.list_albums(
            AlbumFilter(
                genres=sorted(seed_tokens),
                genre_operator="OR",
                genre_source=source,
            )
        )
        scored: List[Tuple[Album, float]] = []
        for album in candidates:
            if album.album_id in exclude:
                continue
            if source == "spotify":
                row = self.db.execute(
                    "SELECT genre_spotify FROM artists WHERE artist_name = ?",
                    (album.artist_name,),
                ).fetchone()
                tokens = set()
                if row and row[0]:
                    tokens = {p.strip() for p in row[0].split(",") if p.strip()}
            else:
                cell = album.genres_for_source(source) if hasattr(album, "genres_for_source") else None
                if not cell:
                    cell = album.genre
                tokens = (
                    {p.strip() for p in cell.split(",") if p.strip()} if cell else set()
                )
            if not tokens:
                continue
            inter = len(seed_tokens & tokens)
            if inter == 0:
                continue
            union = len(seed_tokens | tokens)
            score = inter / union if union else 0.0
            if score >= min_score:
                scored.append((album, score))
        scored.sort(key=lambda t: (-t[1], t[0].artist_name, t[0].album_name))
        return scored[: max(0, int(limit))]

    def get_album(self, album_id: int) -> Optional[Album]:
        self._ensure_genre_schema()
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
        self._ensure_genre_schema()
        if not self.table_exists("albums"):
            return []

        album_filter = album_filter or AlbumFilter()
        source = self._normalize_genre_source(album_filter.genre_source)

        query = (
            "SELECT album_id, album_name, artist_id, artist_name, scrobble_count, "
            "release_year, saved, num_tracks, genre, genre_rym, genre_musicbrainz, "
            "genre_discogs, genre_lastfm, release_type, cover_art_url, "
            "spotify_url, last_played, spotify_uri, mbid, country, release_length, "
            "tracks_mb, spotify_id FROM albums"
        )
        conditions: List[str] = []
        params: List[Any] = []

        if album_filter.genres:
            genre_conditions = []
            if source == "spotify":
                # Artist-level Spotify genres: match albums by artist name.
                for genre in album_filter.genres:
                    genre_conditions.append(
                        "artist_name IN ("
                        "SELECT artist_name FROM artists "
                        "WHERE genre_spotify LIKE ?"
                        ")"
                    )
                    params.append(f"%{genre}%")
            else:
                col = self._genre_column_for_source(source)
                for genre in album_filter.genres:
                    genre_conditions.append(f"{col} LIKE ?")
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
        self._ensure_genre_schema()
        if not self.table_exists("artists"):
            return []
        sql = (
            "SELECT artist_id, artist_name, artist_image, spotify_url, genre, "
            "genre_spotify, last_played, scrobble_count FROM artists "
            "ORDER BY artist_name"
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
