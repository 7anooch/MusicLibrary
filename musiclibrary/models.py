"""
Light domain models (Phase 4).

Plain dataclasses mapped from SQLite rows — not an ORM.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, fields
from typing import Any, Iterable, Mapping, Optional, Sequence


def _row_to_mapping(row: Any, columns: Optional[Sequence[str]] = None) -> Mapping[str, Any]:
    if isinstance(row, Mapping):
        return row
    if hasattr(row, "keys"):
        return {k: row[k] for k in row.keys()}
    if columns is not None:
        return dict(zip(columns, row))
    raise TypeError(f"Cannot map row of type {type(row)!r} without columns")


@dataclass
class Album:
    album_id: Optional[int] = None
    album_name: str = ""
    artist_id: Optional[int] = None
    artist_name: str = ""
    scrobble_count: Optional[int] = None
    release_year: Optional[Any] = None
    saved: Optional[str] = None
    num_tracks: Optional[int] = None
    genre: Optional[str] = None  # compat mirror of genre_rym
    genre_rym: Optional[str] = None
    genre_musicbrainz: Optional[str] = None
    genre_discogs: Optional[str] = None
    genre_lastfm: Optional[str] = None
    release_type: Optional[str] = None
    cover_art_url: Optional[str] = None
    spotify_url: Optional[str] = None
    last_played: Optional[str] = None
    spotify_uri: Optional[str] = None
    mbid: Optional[str] = None
    country: Optional[str] = None
    release_length: Optional[Any] = None
    tracks_mb: Optional[Any] = None
    spotify_id: Optional[str] = None

    @classmethod
    def from_row(
        cls,
        row: Any,
        columns: Optional[Sequence[str]] = None,
    ) -> "Album":
        data = dict(_row_to_mapping(row, columns))
        # Prefer genre_rym; fall back to legacy genre for older rows.
        if not data.get("genre_rym") and data.get("genre"):
            data["genre_rym"] = data["genre"]
        if not data.get("genre") and data.get("genre_rym"):
            data["genre"] = data["genre_rym"]
        allowed = {f.name for f in fields(cls)}
        return cls(**{k: data[k] for k in data if k in allowed})

    def to_dict(self) -> dict:
        return asdict(self)

    def display_tuple(self) -> tuple:
        """Shape used by the legacy GUI album grid."""
        return (
            self.artist_name,
            self.album_name,
            self.cover_art_url,
            self.spotify_url,
            self.spotify_uri,
        )

    def genres_for_source(self, source: str = "rym") -> Optional[str]:
        """Return the genre string for an album-level source key."""
        mapping = {
            "rym": self.genre_rym or self.genre,
            "musicbrainz": self.genre_musicbrainz,
            "discogs": self.genre_discogs,
            "lastfm": self.genre_lastfm,
        }
        return mapping.get(source)

    def genre_list(self, source: str = "rym") -> list:
        cell = self.genres_for_source(source) if source != "spotify" else self.genre
        if not cell:
            return []
        return [g.strip() for g in cell.split(",") if g.strip()]


@dataclass
class Artist:
    artist_id: Optional[int] = None
    artist_name: str = ""
    artist_image: Optional[str] = None
    spotify_url: Optional[str] = None
    genre: Optional[str] = None
    genre_spotify: Optional[str] = None
    last_played: Optional[str] = None
    scrobble_count: Optional[int] = None

    @classmethod
    def from_row(
        cls,
        row: Any,
        columns: Optional[Sequence[str]] = None,
    ) -> "Artist":
        data = _row_to_mapping(row, columns)
        allowed = {f.name for f in fields(cls)}
        return cls(**{k: data[k] for k in data if k in allowed})

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class Track:
    track_id: Optional[int] = None
    track_name: str = ""
    artist_name: str = ""
    album_name: str = ""
    timestamp: Optional[Any] = None
    scrobble_count: Optional[int] = None
    mbid: Optional[str] = None

    @classmethod
    def from_row(
        cls,
        row: Any,
        columns: Optional[Sequence[str]] = None,
    ) -> "Track":
        data = _row_to_mapping(row, columns)
        allowed = {f.name for f in fields(cls)}
        return cls(**{k: data[k] for k in data if k in allowed})

    def to_dict(self) -> dict:
        return asdict(self)


def albums_from_rows(
    rows: Iterable[Any],
    columns: Optional[Sequence[str]] = None,
) -> list:
    return [Album.from_row(r, columns) for r in rows]
