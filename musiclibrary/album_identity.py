"""
Canonical album identity via aliases.

Observed title variants resolve to one ``albums`` row; edition stripping is
used only for matching / proposing a display title — not as destructive
identity mutation.
"""
from __future__ import annotations

import re
import sqlite3
import unicodedata
from collections import defaultdict
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

# Bracket blocks containing these words are edition noise (not Live/Disc).
_EDITION_WORDS = (
    "edition",
    "anniversary",
    "bonus",
    "reissue",
    "issue",
    "deluxe",
    "remaster",
    "remastered",
    "version",
)
_EDITION_JOINED = "|".join(_EDITION_WORDS)
_EDITION_BRACKET_RE = re.compile(
    r"(\[.*("
    + _EDITION_JOINED
    + r").*\]|\(.*("
    + _EDITION_JOINED
    + r").*\)|\{.*("
    + _EDITION_JOINED
    + r").*\})",
    re.IGNORECASE,
)
_WHITESPACE_RE = re.compile(r"\s+")


def artist_key(name: Optional[str]) -> str:
    return _normalize_key(name)


def alias_key(title: Optional[str]) -> str:
    """Light normalize for exact alias lookup (keeps Live/Disc text)."""
    return _normalize_key(title)


def propose_canonical_title(title: Optional[str]) -> str:
    """
    Strip edition/remaster-style bracket blocks only.

    Does not strip (Live), (Disc N), soundtracks, etc.
    """
    if title is None:
        return ""
    cleaned = _EDITION_BRACKET_RE.sub("", title)
    cleaned = _WHITESPACE_RE.sub(" ", cleaned).strip(" -–—\t")
    return cleaned.strip()


def propose_title_key(title: Optional[str]) -> str:
    return alias_key(propose_canonical_title(title))


def _normalize_key(text: Optional[str]) -> str:
    if not text:
        return ""
    folded = unicodedata.normalize("NFKC", text)
    folded = folded.casefold().strip()
    folded = _WHITESPACE_RE.sub(" ", folded)
    return folded


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------


def ensure_album_alias_tables(conn: sqlite3.Connection) -> None:
    """Idempotent ``album_aliases`` table."""
    cursor = conn.cursor()
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS album_aliases (
            alias_id INTEGER PRIMARY KEY AUTOINCREMENT,
            album_id INTEGER NOT NULL,
            artist_key TEXT NOT NULL,
            alias_name TEXT NOT NULL,
            alias_key TEXT NOT NULL,
            source TEXT,
            UNIQUE(artist_key, alias_key)
        )
        """
    )
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_album_aliases_album_id "
        "ON album_aliases(album_id)"
    )
    conn.commit()


# ---------------------------------------------------------------------------
# Resolve API
# ---------------------------------------------------------------------------


def register_alias(
    conn: sqlite3.Connection,
    album_id: int,
    artist_name: str,
    alias_name: str,
    *,
    source: str = "manual",
) -> None:
    """Idempotent alias insert. On conflict, keep existing row."""
    ensure_album_alias_tables(conn)
    a_key = artist_key(artist_name)
    t_key = alias_key(alias_name)
    if not a_key or not t_key:
        return
    conn.execute(
        """
        INSERT OR IGNORE INTO album_aliases
            (album_id, artist_key, alias_name, alias_key, source)
        VALUES (?, ?, ?, ?, ?)
        """,
        (album_id, a_key, alias_name or "", t_key, source),
    )


def find_album_id_by_alias(
    conn: sqlite3.Connection,
    artist_name: str,
    title: str,
) -> Optional[int]:
    ensure_album_alias_tables(conn)
    a_key = artist_key(artist_name)
    t_key = alias_key(title)
    if not a_key or not t_key:
        return None
    row = conn.execute(
        "SELECT album_id FROM album_aliases WHERE artist_key=? AND alias_key=?",
        (a_key, t_key),
    ).fetchone()
    return int(row[0]) if row else None


def _find_album_id_by_canonical_exact(
    conn: sqlite3.Connection, artist_name: str, title: str
) -> Optional[int]:
    row = conn.execute(
        "SELECT album_id FROM albums WHERE artist_name=? AND album_name=?",
        (artist_name, title),
    ).fetchone()
    return int(row[0]) if row else None


def _find_album_id_by_proposed_key(
    conn: sqlite3.Connection, artist_name: str, title: str
) -> Optional[int]:
    """Match aliases or canonical titles that share the proposed title key."""
    ensure_album_alias_tables(conn)
    a_key = artist_key(artist_name)
    p_key = propose_title_key(title)
    if not a_key or not p_key:
        return None

    row = conn.execute(
        "SELECT album_id FROM album_aliases WHERE artist_key=? AND alias_key=?",
        (a_key, p_key),
    ).fetchone()
    if row:
        return int(row[0])

    # Scan canonical titles for same artist that propose to the same key.
    # Case-insensitive artist match via artist_key comparison in Python for
    # correctness with legacy mixed-case rows.
    rows = conn.execute(
        "SELECT album_id, artist_name, album_name FROM albums"
    ).fetchall()
    for album_id, art, name in rows:
        if artist_key(art) != a_key:
            continue
        if propose_title_key(name) == p_key or alias_key(name) == p_key:
            return int(album_id)
    return None


def resolve_album(
    conn: sqlite3.Connection,
    artist_name: str,
    title: str,
    *,
    source: str = "lastfm",
    create: bool = True,
    scrobble_count: Optional[int] = None,
    num_tracks: Optional[int] = None,
    release_year=None,
    cover_art_url: Optional[str] = None,
) -> Optional[int]:
    """
    Resolve ``(artist, title)`` to an ``albums.album_id``.

    1. Exact alias key
    2. Exact canonical ``(artist_name, album_name)``
    3. Proposed title key against aliases / canonicals
    4. Optionally create canonical + aliases
    """
    ensure_album_alias_tables(conn)
    if not artist_name or not title:
        return None

    album_id = find_album_id_by_alias(conn, artist_name, title)
    if album_id is not None:
        register_alias(conn, album_id, artist_name, title, source=source)
        return album_id

    album_id = _find_album_id_by_canonical_exact(conn, artist_name, title)
    if album_id is not None:
        register_alias(conn, album_id, artist_name, title, source=source)
        return album_id

    # Also try case-insensitive artist + exact title on albums
    a_key = artist_key(artist_name)
    for row in conn.execute(
        "SELECT album_id, artist_name, album_name FROM albums WHERE album_name=?",
        (title,),
    ).fetchall():
        if artist_key(row[1]) == a_key:
            album_id = int(row[0])
            register_alias(conn, album_id, artist_name, title, source=source)
            return album_id

    album_id = _find_album_id_by_proposed_key(conn, artist_name, title)
    if album_id is not None:
        register_alias(conn, album_id, artist_name, title, source=source)
        proposed = propose_canonical_title(title)
        if proposed and proposed != title:
            register_alias(conn, album_id, artist_name, proposed, source=source)
        return album_id

    if not create:
        return None

    display = propose_canonical_title(title) or title
    cursor = conn.cursor()
    cursor.execute(
        """
        INSERT INTO albums (
            artist_name, album_name, scrobble_count, num_tracks,
            release_year, cover_art_url
        ) VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            artist_name,
            display,
            scrobble_count,
            num_tracks,
            release_year,
            cover_art_url,
        ),
    )
    album_id = int(cursor.lastrowid)
    register_alias(conn, album_id, artist_name, title, source=source)
    if display != title:
        register_alias(conn, album_id, artist_name, display, source=source)
    return album_id


# ---------------------------------------------------------------------------
# Backfill / merge
# ---------------------------------------------------------------------------


def _is_edition_title(title: str) -> bool:
    return bool(_EDITION_BRACKET_RE.search(title or ""))


def _pick_keeper(rows: Sequence[Tuple]) -> Tuple:
    """
    rows: (album_id, artist_name, album_name, scrobble_count, saved, ...)
    Prefer saved, then higher scrobbles, then lower album_id.
    """

    def sort_key(r):
        album_id, _art, _name, scrobbles, saved = r[0], r[1], r[2], r[3], r[4]
        is_saved = 1 if saved and str(saved).lower() == "saved" else 0
        sc = scrobbles if isinstance(scrobbles, (int, float)) and scrobbles is not None else -1
        return (-is_saved, -sc, album_id)

    return sorted(rows, key=sort_key)[0]


def _best_display_name(titles: Iterable[str]) -> str:
    titles = [t for t in titles if t]
    non_edition = [t for t in titles if not _is_edition_title(t)]
    pool = non_edition or list(titles)
    # Prefer shorter non-edition (usually the plain master title)
    return sorted(pool, key=lambda t: (len(t), t.casefold()))[0]


def _rewrite_album_name_strings(
    conn: sqlite3.Connection,
    artist_name: str,
    old_title: str,
    new_title: str,
) -> None:
    if old_title == new_title:
        return
    for table in ("tracks", "playlist", "new_tracks", "new_playlist"):
        try:
            conn.execute(
                f"UPDATE {table} SET album_name=? "
                f"WHERE artist_name=? AND album_name=?",
                (new_title, artist_name, old_title),
            )
        except sqlite3.OperationalError:
            # Table may not exist
            pass


def _merge_album_row(
    conn: sqlite3.Connection,
    keeper_id: int,
    loser_id: int,
    keeper_artist: str,
    loser_title: str,
    keeper_title: str,
) -> None:
    cursor = conn.cursor()
    loser = cursor.execute(
        "SELECT scrobble_count, num_tracks, saved, spotify_url, spotify_uri, "
        "spotify_id, mbid, cover_art_url, genre, genre_rym, last_played "
        "FROM albums WHERE album_id=?",
        (loser_id,),
    ).fetchone()
    keeper = cursor.execute(
        "SELECT scrobble_count, num_tracks, saved, spotify_url, spotify_uri, "
        "spotify_id, mbid, cover_art_url, genre, genre_rym, last_played "
        "FROM albums WHERE album_id=?",
        (keeper_id,),
    ).fetchone()
    if not loser or not keeper:
        return

    def _sum(a, b):
        ai = a if isinstance(a, (int, float)) else 0
        bi = b if isinstance(b, (int, float)) else 0
        return int(ai + bi)

    new_scrobbles = _sum(keeper[0], loser[0])
    new_tracks = max(
        keeper[1] if isinstance(keeper[1], (int, float)) else 0,
        loser[1] if isinstance(loser[1], (int, float)) else 0,
    )
    saved = keeper[2] if keeper[2] else loser[2]
    spotify_url = keeper[3] or loser[3]
    spotify_uri = keeper[4] or loser[4]
    spotify_id = keeper[5] or loser[5]
    mbid = keeper[6] or loser[6]
    cover = keeper[7] or loser[7]
    genre = keeper[8] or loser[8]
    genre_rym = keeper[9] or loser[9]
    # Prefer more recent last_played
    last_played = keeper[10] or loser[10]
    if keeper[10] and loser[10]:
        last_played = max(str(keeper[10]), str(loser[10]))

    cursor.execute(
        """
        UPDATE albums SET
            scrobble_count=?, num_tracks=?, saved=?,
            spotify_url=?, spotify_uri=?, spotify_id=?, mbid=?,
            cover_art_url=?, genre=?, genre_rym=?, last_played=?
        WHERE album_id=?
        """,
        (
            new_scrobbles,
            new_tracks,
            saved,
            spotify_url,
            spotify_uri,
            spotify_id,
            mbid,
            cover,
            genre,
            genre_rym,
            last_played,
            keeper_id,
        ),
    )

    _rewrite_album_name_strings(conn, keeper_artist, loser_title, keeper_title)

    # Move aliases (drop loser keys that already exist on keeper)
    ensure_album_alias_tables(conn)
    cursor.execute(
        """
        DELETE FROM album_aliases
        WHERE album_id = ?
          AND (artist_key, alias_key) IN (
              SELECT artist_key, alias_key FROM album_aliases WHERE album_id = ?
          )
        """,
        (loser_id, keeper_id),
    )
    cursor.execute(
        "UPDATE album_aliases SET album_id=? WHERE album_id=?",
        (keeper_id, loser_id),
    )
    cursor.execute("DELETE FROM albums WHERE album_id=?", (loser_id,))


def backfill_album_aliases(
    conn: sqlite3.Connection, *, merge: bool = True
) -> Dict[str, int]:
    """
    Seed aliases from existing albums; optionally merge rows that share a
    proposed title key under the same artist.
    """
    ensure_album_alias_tables(conn)
    cursor = conn.cursor()
    rows = cursor.execute(
        "SELECT album_id, artist_name, album_name, scrobble_count, saved "
        "FROM albums"
    ).fetchall()

    seeded = 0
    for album_id, artist_name, album_name, _sc, _saved in rows:
        if not artist_name or not album_name:
            continue
        register_alias(
            conn, int(album_id), artist_name, album_name, source="backfill"
        )
        proposed = propose_canonical_title(album_name)
        if proposed and proposed != album_name:
            register_alias(
                conn, int(album_id), artist_name, proposed, source="backfill"
            )
        seeded += 1

    merges = 0
    if merge:
        groups: Dict[Tuple[str, str], List[Tuple]] = defaultdict(list)
        for row in rows:
            album_id, artist_name, album_name, scrobbles, saved = row
            if not artist_name or not album_name:
                continue
            gkey = (artist_key(artist_name), propose_title_key(album_name))
            if not gkey[0] or not gkey[1]:
                continue
            groups[gkey].append(row)

        for (_ak, _pk), group in groups.items():
            if len(group) < 2:
                continue
            keeper = _pick_keeper(group)
            keeper_id = int(keeper[0])
            display = _best_display_name([r[2] for r in group])
            cursor.execute(
                "UPDATE albums SET album_name=? WHERE album_id=?",
                (display, keeper_id),
            )
            register_alias(
                conn, keeper_id, keeper[1], display, source="backfill"
            )
            # Rewrite keeper's own old title if renamed
            if keeper[2] != display:
                _rewrite_album_name_strings(
                    conn, keeper[1], keeper[2], display
                )
                register_alias(
                    conn, keeper_id, keeper[1], keeper[2], source="backfill"
                )

            for loser in group:
                if int(loser[0]) == keeper_id:
                    continue
                print(
                    f"Merge albums: {loser[1]} — '{loser[2]}' "
                    f"-> '{display}' (id {loser[0]} -> {keeper_id})"
                )
                _merge_album_row(
                    conn,
                    keeper_id,
                    int(loser[0]),
                    keeper[1],
                    loser[2],
                    display,
                )
                merges += 1

    conn.commit()
    return {"seeded": seeded, "merged": merges}


def rebuild_album_aliases_from_config(config=None) -> Dict[str, int]:
    from musiclibrary.config import get_config
    from musiclibrary.database import Database

    cfg = config or get_config()
    db = Database.from_config(cfg)
    try:
        conn = db.connect()
        stats = backfill_album_aliases(conn, merge=True)
        print(
            f"Album aliases backfill: seeded={stats['seeded']}, "
            f"merged={stats['merged']}"
        )
        return stats
    finally:
        db.close()
