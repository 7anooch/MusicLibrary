"""Destructive cleanup / dedupe helpers."""
from __future__ import annotations

from rapidfuzz import fuzz, process

from musiclibrary.config import get_config
_cfg = get_config()

# Delete unwanted albums and orphaned artists
def delete_unwanted_albums_and_artists(conn):
    cursor = conn.cursor()
    criteria = _cfg.criteria_to_keep

    min_tracks_played = criteria['min_tracks_played']
    min_scrobbled = criteria['min_scrobbled']
    min_length = criteria['min_length']
    min_tracks = criteria['min_tracks']

    # Delete albums with num_tracks = 1 and scrobble_count = 1, unless saved is not NULL
    cursor.execute("DELETE FROM albums WHERE num_tracks = 1 AND scrobble_count = 1 AND saved IS NULL AND (release_length < 30 OR release_length IS NULL)")
    deleted_album_rows = cursor.rowcount
    cursor.execute("""
        DELETE FROM albums WHERE num_tracks < ? AND scrobble_count < ? AND saved IS NULL AND release_length < ? AND tracks_mb < ?
    """, (min_tracks_played, min_scrobbled, min_length, min_tracks))
    deleted_album_rows += cursor.rowcount

    if criteria.get('singles') == "yes":
        cursor.execute("DELETE FROM albums WHERE release_type IS ('Single' OR 'single') AND saved IS NULL")
        deleted_album_rows += cursor.rowcount
    if criteria.get('eps') == "yes":
        cursor.execute("DELETE FROM albums WHERE release_type IS ('EP' OR 'ep') AND saved IS NULL")
        deleted_album_rows += cursor.rowcount
    if criteria.get('compilations') == "yes":
        cursor.execute("DELETE FROM albums WHERE release_type IS ('Compilation' OR 'compilation') AND saved IS NULL")
        deleted_album_rows += cursor.rowcount
    print(f"Deleted {deleted_album_rows} unwanted albums")

    # Delete artists not found in the albums table
    cursor.execute('''DELETE FROM artists WHERE NOT EXISTS 
                      (SELECT 1 FROM albums WHERE albums.artist_id = artists.artist_id)''')
    
    deleted_artist_rows = cursor.rowcount
    print(f"Deleted {deleted_artist_rows} orphaned artists")

    conn.commit()

def delete_unwanted_albums_again(conn):
    cursor = conn.cursor()
    criteria = _cfg.criteria_to_keep

    min_tracks_played = criteria['min_tracks_played']
    min_scrobbled = criteria['min_scrobbled']
    min_length = criteria['min_length']
    min_tracks = criteria['min_tracks']

    # Delete albums with num_tracks = 1 and scrobble_count = 1, unless saved is not NULL
    cursor.execute("DELETE FROM albums WHERE num_tracks = 1 AND scrobble_count = 1 AND saved IS NULL AND (release_length < 30 OR release_length IS NULL)")
    deleted_album_rows = cursor.rowcount
    cursor.execute("""
        DELETE FROM albums WHERE num_tracks < ? AND scrobble_count < ? AND saved IS NULL AND release_length < ? AND tracks_mb < ?
    """, (min_tracks_played, min_scrobbled, min_length, min_tracks))
    deleted_album_rows += cursor.rowcount

    if criteria.get('singles') == "yes":
        cursor.execute("DELETE FROM albums WHERE release_type IS ('Single' OR 'single') AND saved IS NULL")
        deleted_album_rows += cursor.rowcount
    if criteria.get('eps') == "yes":
        cursor.execute("DELETE FROM albums WHERE release_type IS ('EP' OR 'ep') AND saved IS NULL")
        deleted_album_rows += cursor.rowcount
    if criteria.get('compilations') == "yes":
        cursor.execute("DELETE FROM albums WHERE release_type IS ('Compilation' OR 'compilation') AND saved IS NULL")
        deleted_album_rows += cursor.rowcount
    print(f"Deleted {deleted_album_rows} unwanted albums")

    conn.commit()

# Deletes duplicate scrobbles from the playlist table based on timestamp
def delete_duplicate_scrobbles(conn):
    cursor = conn.cursor()
    
    # Delete duplicate rows based on the same timestamp
    query = """
    DELETE FROM playlist
    WHERE rowid NOT IN (
        SELECT MIN(rowid)
        FROM playlist
        GROUP BY timestamp
    )
    """
    
    cursor.execute(query)
    conn.commit()
    
    # Report the number of deleted rows
    deleted_rows_count = cursor.rowcount
    print(f"Deleted {deleted_rows_count} duplicate scrobbles")

# Drops the 'genres' column from the 'albums' table
def drop_genres_column(conn):
    # Connect to the SQLite database
    cursor = conn.cursor()

    # Check if the table has the genres column
    cursor.execute("PRAGMA table_info(albums)")
    columns = cursor.fetchall()
    has_genres = any(col[1] == 'genres' for col in columns)

    if not has_genres:
        print("The 'genres' column does not exist in the 'albums' table.")
        return

    # Create a new table without the genres column
    cursor.execute("""
    CREATE TABLE albums_new (
        album_id INTEGER PRIMARY KEY,
        album_name TEXT ,
        artist_id INTEGER,
        artist_name TEXT ,
        scrobble_count INTEGER,
        release_year INTEGER ,
        saved TEXT ,
        num_tracks INTEGER ,
        cover_art_url TEXT,
        added_at TIMESTAMP,
        spotify_url TEXT ,
        rym_genre TEXT ,
        last_played INTEGER ,
        spotify_uri TEXT ,
        mbid TEXT ,
        release_type TEXT ,
        country TEXT,
        release_length INTEGER ,
        tracks_mb INTEGER
    )
    """)

    # Copy the data from the old table to the new table
    cursor.execute("""
    INSERT INTO albums_new (album_id, album_name, artist_id, artist_name, scrobble_count, release_year, saved, num_tracks, cover_art_url, added_at, spotify_url, rym_genre, last_played, spotify_uri, mbid, release_type, country, release_length, tracks_mb)
    SELECT album_id, album_name, artist_id, artist_name, scrobble_count, release_year, saved, num_tracks, cover_art_url, added_at, spotify_url, rym_genre, last_played, spotify_uri, mbid, release_type, country, release_length, tracks_mb FROM albums
    """)

    # Drop the old table
    cursor.execute("DROP TABLE albums")

    # Rename the new table to the original name
    cursor.execute("ALTER TABLE albums_new RENAME TO albums")

    # Commit the changes and close the connection
    conn.commit()
    conn.close()

def delete_incomplete_albums(conn):
    cursor = conn.cursor()

    # Delete query
    delete_query = """
    DELETE FROM albums
    WHERE album_name IS NULL OR album_name = '' OR artist_name IS NULL OR artist_name = ''
    """

    cursor.execute(delete_query)
    conn.commit()

    print(f"{cursor.rowcount} records deleted from the albums table.")

def remove_duplicates_albums(conn):
    cursor = conn.cursor()

    # Fetch all albums
    cursor.execute("SELECT album_id, artist_name, album_name, last_played, num_tracks, scrobble_count, saved FROM albums")
    albums = cursor.fetchall()

    # Get a list of unique album names (after cleaning)
    unique_albums = get_unique_albums(albums)
    num_duplicates_removed = 0

    # For each unique album, find all fuzzy matches from the original albums
    for unique_album in unique_albums:
        matched_albums = find_fuzzy_matches(unique_album, albums)

        # Determine which album to keep and update
        album_to_keep = determine_album_to_keep(unique_album, matched_albums)

        if album_to_keep is not None:
            # Update the album_to_keep in the database
            update_album_in_database(conn, album_to_keep)

            # Delete the other duplicate albums from the database
            num_deleted = delete_duplicate_albums(conn, matched_albums, album_to_keep)
            num_duplicates_removed += num_deleted

    conn.commit()
    print(f"Removed {num_duplicates_removed} duplicate albums.")

def get_unique_albums(albums):
    unique_albums = []
    seen_albums = set()

    for album in albums:
        album_info = (album[1], album[2])  # assuming that artist_name is at index 1 and album_name at index 2

        if album_info not in seen_albums:
            seen_albums.add(album_info)
            unique_albums.append(album)

    return unique_albums

def find_fuzzy_matches(target_album, albums):
    matched_albums = []
    target_artist, target_album_name = target_album[1].lower(), target_album[2].lower()  # assuming that artist_name is at index 1 and album_name at index 2

    for album in albums:
        if album[1].lower() == target_artist:  # assuming that artist_name is at index 1
            ratio = fuzz.ratio(target_album_name, album[2].lower())  # assuming that album_name is at index 2
            if ratio > 95:  # or some other threshold
                matched_albums.append(album)

    return matched_albums

def determine_album_to_keep(unique_album, matched_albums):
    # Extract album names and whether they're saved
    album_names = [(album[1], album[6] == 'saved', album[0]) for album in matched_albums]
    
    # Sort albums so that saved albums are first and albums with smaller IDs are first within those groups
    album_names.sort(key=lambda x: (-x[1], x[2]))
    
    # Use fuzzy matching to find the best match to unique_album among the sorted list of album names
    best_match = process.extractOne(unique_album[2].lower(), [album[0].lower() for album in album_names])
    
    # Return the dictionary for the best match
    for album in matched_albums:
        if album[1].lower() == best_match[0]:
            return album

def delete_duplicate_albums(conn, matched_albums, album_to_keep):
    cursor = conn.cursor()
    album_ids_to_delete = [album[0] for album in matched_albums if album[0] != album_to_keep[0]]  # Assuming album_id is at index 0
    num_deleted = 0
    for album_id in album_ids_to_delete:
        cursor.execute("DELETE FROM albums WHERE album_id = ?", (album_id,))
        num_deleted += 1

    return num_deleted

def update_album_in_database(conn, album):
    cursor = conn.cursor()
    cursor.execute('''UPDATE albums
                      SET last_played = ?, num_tracks = ?, scrobble_count = ?
                      WHERE album_id = ?''', (album[3], album[4], album[5], album[0]))  # Assuming last_played is at index 3, num_tracks at index 4, scrobble_count at index 5 and album_id at index 0

