"""Artist table helpers."""
from __future__ import annotations

# Insert unique artist_ids from the albums table into the artists table
def populate_artists_table(conn):
    cursor = conn.cursor()
    cursor.execute('''INSERT OR IGNORE INTO artists (artist_id)
                      SELECT DISTINCT artist_id
                      FROM albums
                   ''')
    conn.commit()

def update_last_played_in_artists(conn):
    cursor = conn.cursor()

    # Update query
    update_query = """
    UPDATE artists
    SET last_played = (
        SELECT MAX(last_played)
        FROM albums
        WHERE artists.artist_name = albums.artist_name
    )
    """

    cursor.execute(update_query)
    conn.commit()

def update_artist_genres(conn):

    cursor= conn.cursor()

    # Prefer genre_rym (canonical RYM); fall back to legacy genre mirror.
    cursor.execute(
        """
        SELECT artist_name, COALESCE(NULLIF(genre_rym, ''), genre)
        FROM albums
        WHERE (genre_rym IS NOT NULL AND genre_rym != '')
           OR (genre IS NOT NULL AND genre != '')
        """
    )
    album_genres = cursor.fetchall()

    for artist, album_genre in album_genres:
        # Fetch the existing genres for this artist
        cursor.execute("SELECT genre FROM artists WHERE artist_name = ?", (artist,))
        existing_genre =  cursor.fetchone()

        if existing_genre is not None:
            existing_genre = existing_genre[0]

        # If the artist has no genres yet, add the album's genre directly
        if existing_genre is None or existing_genre == '':
            cursor.execute("UPDATE artists SET genre = ? WHERE artist_name = ?", (album_genre, artist))
        else:
            # If the artist already has genres, append the album's genre if it's not already there
            existing_genres = set(existing_genre.split(","))
            album_genres = set(album_genre.split(","))
            merged_genres = existing_genres.union(album_genres)
            merged_genre_string = ",".join(merged_genres)
            cursor.execute("UPDATE artists SET genre = ? WHERE artist_name = ?", (merged_genre_string, artist))

    conn.commit()

def update_artist_scrobbles(conn):
    # Connect to the SQLite database
    cursor = conn.cursor()

    # Fetch all artist names
    cursor.execute("SELECT artist_name FROM artists")
    artist_names = cursor.fetchall()

    for artist in artist_names:
        # Fetch scrobble counts of all albums related to this artist
        cursor.execute("SELECT SUM(scrobble_count) FROM albums WHERE artist_name = ?", (artist[0],))
        scrobble_count = cursor.fetchone()

        if scrobble_count[0] is not None:
            # Update scrobble count in artists table
            cursor.execute("UPDATE artists SET scrobble_count = ? WHERE artist_name = ?", (scrobble_count[0], artist[0]))

    conn.commit()

def update_artist_new_scrobbles(conn):
    # Connect to the SQLite database
    cursor = conn.cursor()

    # Fetch all artist names
    cursor.execute("SELECT DISTINCT artist_name FROM new_albums")
    artist_names = cursor.fetchall()

    for artist in artist_names:
        # Fetch scrobble counts of all albums related to this artist
        cursor.execute("SELECT SUM(scrobble_count) FROM albums WHERE artist_name = ?", (artist[0],))
        scrobble_count = cursor.fetchone()

        if scrobble_count[0] is not None:
            # Update scrobble count in artists table
            cursor.execute("UPDATE artists SET scrobble_count = ? WHERE artist_name = ?", (scrobble_count[0], artist[0]))

    conn.commit()

