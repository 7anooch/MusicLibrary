"""DB core: connection, introspection, schema/staging tables, timestamps."""
from __future__ import annotations

import sqlite3
import time

from musiclibrary.config import get_config

_cfg = get_config()
db_name = _cfg.database_name

# Album-level genre columns (Spotify lives on artists.genre_spotify).
ALBUM_GENRE_COLUMNS = (
    "genre_rym",
    "genre_musicbrainz",
    "genre_discogs",
    "genre_lastfm",
)


def _table_columns(conn, table_name: str) -> set:
    cursor = conn.cursor()
    cursor.execute(f"PRAGMA table_info({table_name})")
    return {row[1] for row in cursor.fetchall()}


def ensure_genre_columns(conn) -> None:
    """
    Idempotent migration for multi-source genres.

    - Adds album ``genre_*`` columns and ``artists.genre_spotify``
    - Copies legacy ``albums.genre`` into ``genre_rym`` when empty
    - Mirrors ``genre_rym`` back into ``genre`` when ``genre`` is empty
    """
    cursor = conn.cursor()

    if check_if_table_exists(conn, "albums"):
        album_cols = _table_columns(conn, "albums")
        for col in ALBUM_GENRE_COLUMNS:
            if col not in album_cols:
                cursor.execute(f"ALTER TABLE albums ADD COLUMN {col} TEXT")
                print(f"Added albums.{col}")
        album_cols = _table_columns(conn, "albums")
        if "genre" in album_cols and "genre_rym" in album_cols:
            cursor.execute(
                """
                UPDATE albums
                SET genre_rym = genre
                WHERE (genre_rym IS NULL OR genre_rym = '')
                  AND genre IS NOT NULL AND genre != ''
                """
            )
            cursor.execute(
                """
                UPDATE albums
                SET genre = genre_rym
                WHERE (genre IS NULL OR genre = '')
                  AND genre_rym IS NOT NULL AND genre_rym != ''
                """
            )

    if check_if_table_exists(conn, "artists"):
        artist_cols = _table_columns(conn, "artists")
        if "genre_spotify" not in artist_cols:
            cursor.execute("ALTER TABLE artists ADD COLUMN genre_spotify TEXT")
            print("Added artists.genre_spotify")

    conn.commit()


def ensure_album_alias_tables(conn) -> None:
    """Idempotent ``album_aliases`` schema (delegates to album_identity)."""
    from musiclibrary.album_identity import ensure_album_alias_tables as _ensure

    _ensure(conn)


# Counts the number of entries in the specified SQLite3 table
def count_entries_in_table(table_name):
    conn = sqlite3.connect('MusicLibrary.db')
    cursor = conn.cursor()

    cursor.execute(f'SELECT COUNT(*) FROM {table_name}')
    count = cursor.fetchone()[0]

    conn.close()

    return count

# Establishes a connection to the SQLite3 database with the specified name
def connect_to_database(db_name):
    conn = sqlite3.connect(db_name)
    return conn

def check_if_populated(conn, table_name):
    cursor = conn.cursor()
    cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
    count = cursor.fetchone()[0]
    return count > 0

def check_if_table_exists(conn, table_name):
    cursor = conn.cursor()
    cursor.execute(f"SELECT name FROM sqlite_master WHERE type='table' AND name='{table_name}';")
    return cursor.fetchone() is not None

# Shows the schema for the specified table in the SQLite3 database
def show_table_schema(cursor, table_name):
    cursor.execute(f"PRAGMA table_info({table_name});")
    schema = cursor.fetchall()
    return schema

    print(f"Schema for table '{table}':")
    schema = show_table_schema(cursor, table)
    for column in schema:
        print(f"  {column[1]} ({column[2]})")
    print()

# Selects all rows from the specified table in the SQLite3 database.
def select_all_from_table(cursor, table_name):
    cursor.execute(f"SELECT * FROM {table_name};")
    rows = cursor.fetchall()
    return rows

# Creates a table for storing update timestamps
def create_updates_table(conn):
    cursor = conn.cursor()
    cursor.execute('''CREATE TABLE IF NOT EXISTS updates (
                        source TEXT PRIMARY KEY,
                        last_update INTEGER
                      )''')
    conn.commit()

# Retrieves the last update timestamp for a specific source
def get_last_update_timestamp(conn, source):
    cursor = conn.cursor()
    cursor.execute("SELECT last_update FROM updates WHERE source = ?", (source,))
    result = cursor.fetchone()
    timestamp = result[0] if result else None

    # Store the timestamp in the intermediate_results table
    store_intermediate_result(conn, f"{source}_last_update", timestamp)

    return timestamp

# Sets the last update timestamp for a specific source
def set_last_update_timestamp(conn, source, timestamp):
    cursor = conn.cursor()
    cursor.execute("INSERT OR REPLACE INTO updates (source, last_update) VALUES (?, ?)", (source, timestamp))
    conn.commit()

# Creates a new table for storing track information
def create_new_tracks_table(conn):
    cursor = conn.cursor()
    cursor.execute('''CREATE TABLE IF NOT EXISTS new_tracks (
                        track_id INTEGER PRIMARY KEY,
                        artist_name TEXT,
                        album_name TEXT,
                        track_name TEXT,
                        scrobble_count INTEGER
                      )''')
    conn.commit()

# Creates a new table for storing playlist data
def create_new_playlist_table(conn):
    cursor = conn.cursor()
    cursor.execute('''CREATE TABLE IF NOT EXISTS new_playlist (
                        id INTEGER PRIMARY KEY,
                        date INTEGER,
                        artist_name TEXT,
                        album_name TEXT,
                        track_name TEXT
                      )''')
    conn.commit()

# Create new_albums table with album metadata columns
def create_new_albums_table(conn):
    cursor = conn.cursor()
    cursor.execute('''CREATE TABLE IF NOT EXISTS new_albums (
                        album_id INTEGER PRIMARY KEY,
                        album_name TEXT,
                        artist_id INTEGER,
                        artist_name TEXT,
                        scrobble_count INTEGER,
                        release_year INTEGER,
                        saved TEXT,
                        genres TEXT,
                        num_tracks INTEGER,
                        cover_art_url TEXT,
                        added_at TIMESTAMP,
                        spotify_url TEXT,
                        genre TEXT,
                        last_played INTEGER
                      )''')
    conn.commit()

def create_setup_functions_table(conn):
    cursor = conn.cursor()
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS setup_functions (
        function_name TEXT PRIMARY KEY,
        executed INTEGER
    );
    """)
    conn.commit()

# Stores an intermediate result in the intermediate_results table
def store_intermediate_result(conn, key, value):
    cursor = conn.cursor()
    cursor.execute("""
        INSERT OR REPLACE INTO intermediate_results (key, value)
        VALUES (?, ?)
    """, (key, value))
    conn.commit()

# ----------- NEW ------------
def add_latest_timestamp_to_updates(conn):
    """adds a lastfm last_pdate timestamp based on the last song in playlist"""
    cursor = conn.cursor()
    
    # Fetch the maximum timestamp from the 'playlist' table
    cursor.execute("SELECT MAX(timestamp) FROM playlist")
    max_timestamp = cursor.fetchone()[0]
    
    if max_timestamp is not None:
        # If a maximum timestamp was found, insert it into the 'updates' table
        insert_query = """
        INSERT INTO updates (source, last_update)
        VALUES (?, ?)
        """
        cursor.execute(insert_query, ('lastfm', max_timestamp))
        conn.commit()
        print(f"Successfully saved the latest timestamp ({max_timestamp}) to the updates table.")
    else:
        print("No data found in the playlist table.")

def add_current_timestamp_to_updates(conn):
    """adds a spotify last_update timestamp based on the current time"""
    cursor = conn.cursor()
    
    # Get the current timestamp as a Unix timestamp
    current_timestamp = int(time.time())
    
    # Insert current timestamp into the 'updates' table
    insert_query = """
    INSERT INTO updates (source, last_update)
    VALUES (?, ?)
    """
    cursor.execute(insert_query, ('spotify', current_timestamp))
    conn.commit()
    print(f"Successfully saved the current Unix timestamp ({current_timestamp}) to the updates table.")

# Drops specified tables from the database
def drop_tables(conn, table_names):
    cursor = conn.cursor()

    for table_name in table_names:
        try:
            cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
            print(f"Dropped table: {table_name}")
        except Exception as e:
            print(f"Error dropping table {table_name}: {e}")

    conn.commit()

