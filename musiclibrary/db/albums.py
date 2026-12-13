"""Album table helpers: populate, merge, counts, cleaning."""
from __future__ import annotations

import re

from musiclibrary.db.text import ignore_parentheses_and_brackets, remove_special_editions

# Prints saved album data in a user-friendly format
def print_saved_albums(albums_data):
    for item in albums_data['items']:
        album = item['album']
        print(f"Album: {album['name']}, Artist: {album['artists'][0]['name']}")

# Creates a table for saved albums if it doesn't exist
def create_saved_albums_table(conn):
    cursor = conn.cursor()
    cursor.execute('''CREATE TABLE IF NOT EXISTS saved_albums (
                        album_id TEXT PRIMARY KEY,
                        album_name TEXT,
                        artist_name TEXT,
                        added_at TIMESTAMP
                     )''')
    conn.commit()

# Creates and populates the albums table in the SQLite3 database
def create_and_populate_albums_table(conn):
    cursor = conn.cursor()

    # Create the albums table
    # cursor.execute('''CREATE TABLE IF NOT EXISTS albums (
    #                     album_id TEXT PRIMARY KEY,
    #                     album_name TEXT,
    #                     artist_id INTEGER,
    #                     artist_name TEXT,
    #                     scrobble_count INTEGER,
    #                     added_at TIMESTAMP,
    #                     genres TEXT,
    #                     FOREIGN KEY(artist_id) REFERENCES artists(artist_id)
    #                   )''')

    # Populate the albums table with unique albums from the tracks table
    cursor.execute('''INSERT OR IGNORE INTO albums (album_id, album_name, artist_name, scrobble_count, added_at, genres)
                      SELECT MIN(track_id), album_name, artist_name, MIN(scrobble_count), MIN(timestamp), ''
                      FROM (
                            SELECT track_id, album_name, artist_name, COUNT(*) as scrobble_count, MIN(timestamp) as timestamp
                            FROM tracks
                            WHERE album_name != ''
                            GROUP BY track_id
                           )
                      GROUP BY album_name, artist_name
                   ''')

    conn.commit()

# Create a new albums table with the correct schema and copy data from the old table
def modify_albums_table(conn):
    cursor = conn.cursor()

    # Create a new table with the correct schema
    cursor.execute('''CREATE TABLE IF NOT EXISTS albums_new (
                        album_id TEXT PRIMARY KEY,
                        album_name TEXT,
                        artist_id TEXT,
                        added_at TIMESTAMP,
                        scrobble_count INTEGER,
                        cover_art_url TEXT,
                        FOREIGN KEY (artist_id) REFERENCES artists(artist_id)
                     )''')

    # Copy data from the old table to the new table
    cursor.execute('''INSERT INTO albums_new (album_id, album_name, artist_id, added_at, scrobble_count)
                      SELECT album_id, album_name, artist_id, added_at, scrobble_count FROM albums
                   ''')

    # Drop the old table
    cursor.execute("DROP TABLE albums")

    # Rename the new table to the original table name
    cursor.execute("ALTER TABLE albums_new RENAME TO albums")

    conn.commit()

# Update the scrobble count for each album in the new_albums table
def update_album_scrobble_counts(conn):
    cursor = conn.cursor()

    # Retrieve albums
    cursor.execute("SELECT album_id, artist_name, album_name, num_tracks FROM new_albums")
    albums = cursor.fetchall()

    for album_id, artist_name, album_name, num_tracks in albums:
        # Find the sum of scrobbles for each album, considering similar album names
        cursor.execute('''SELECT SUM(scrobble_count)
                          FROM new_tracks
                          WHERE artist_name = ? AND
                                (album_name = ? OR
                                 album_name LIKE ? || ' (%)' OR
                                 album_name LIKE ? || ' [%]')
                       ''', (artist_name, album_name, album_name, album_name))

        sum_scrobbles = cursor.fetchone()[0]

        if num_tracks:
            avg_scrobbles = int(sum_scrobbles / num_tracks)
            cursor.execute("UPDATE new_albums SET scrobble_count = ? WHERE album_id = ?", (avg_scrobbles, album_id))

    conn.commit()

# Update the artist_id in the albums table based on the artist_name
def update_album_artist_ids(conn):
    cursor = conn.cursor()

    # Update the artist_id in the albums table based on the artist_name
    cursor.execute('''UPDATE albums SET artist_id = (
                        SELECT artist_id FROM artists WHERE artists.artist_name = albums.artist_name)
                   ''')

    conn.commit()

def update_saved_spotify_albums(conn):
    cursor = conn.cursor()

    ALBUM_ID = 0
    ALBUM_NAME = 1
    ARTIST_NAME = 2

    # Query all saved albums
    cursor.execute("SELECT * FROM saved_albums")
    saved_albums = cursor.fetchall()

    # Query all albums
    cursor.execute("SELECT * FROM albums")
    existing_albums = cursor.fetchall()

    for saved_album in saved_albums:
        saved_album_name = saved_album[ALBUM_NAME]
        saved_artist_name = saved_album[ARTIST_NAME]

        # Check if the album already exists in the albums table
        album = next((album for album in existing_albums 
                      if ignore_parentheses_and_brackets(album[ALBUM_NAME], saved_album_name) 
                      and album[ARTIST_NAME+1].lower() == saved_artist_name.lower()), None)

        if album is None:
            # Album does not exist in the albums table, so insert it
            cursor.execute("""
                INSERT INTO albums (album_name, artist_name, saved)
                VALUES (?, ?, 'saved')
            """, (saved_album_name, saved_artist_name))
        else:
            # Album exists in the albums table, so update it
            cursor.execute("""
                UPDATE albums 
                SET saved = 'saved'
                WHERE album_id = ?
            """, (album[ALBUM_ID],))

    conn.commit()

# Populates the new_tracks table with data from the new_playlist table
def populate_new_tracks_table(conn):
    cursor = conn.cursor()
    cursor.execute('''INSERT OR IGNORE INTO new_tracks (artist_name, album_name, track_name, scrobble_count)
                      SELECT artist_name, album_name, track_name, COUNT(*) as scrobble_count
                      FROM new_playlist
                      GROUP BY artist_name, album_name, track_name
                   ''')
    conn.commit()

# Inserts scrobbles into the new_playlist table
def insert_scrobbles_into_new_playlist(conn, scrobbles):
    cursor = conn.cursor()
    
    if scrobbles is None:
        print("No scrobbles to insert.")
        return
    

    # Clear the new_playlist table
    cursor.execute("DELETE FROM new_playlist")
    conn.commit()

    # Insert scrobbles into the new_playlist table
    for scrobble in scrobbles:
        cursor.execute('''INSERT INTO new_playlist (date, artist_name, album_name, track_name)
                          VALUES (?, ?, ?, ?)''', (scrobble['date'], scrobble['artist_name'], scrobble['album_name'], scrobble['track_name']))
    conn.commit()

# Insert unique artist and album pairs from new_tracks into new_albums
def populate_new_albums_table(conn):
    cursor = conn.cursor()
    cursor.execute('''INSERT OR IGNORE INTO new_albums (artist_name, album_name)
                      SELECT DISTINCT artist_name, album_name
                      FROM new_tracks
                   ''')
    conn.commit()

# Insert new saved albums into saved_albums table
def insert_new_saved_albums(conn, new_saved_albums):
    print(new_saved_albums[:5])
    cursor = conn.cursor()

    for album in new_saved_albums:
        artist_name, album_name = album
        
        # Check if the album already exists in the saved_albums table
        cursor.execute('''SELECT COUNT(*) FROM saved_albums
                          WHERE artist_name = ? AND album_name = ?''', (artist_name, album_name))
        album_exists = cursor.fetchone()[0]

        # If the album doesn't exist, insert it into the saved_albums table
        if not album_exists:
            cursor.execute('''INSERT INTO saved_albums (artist_name, album_name)
                              VALUES (?, ?)''', (artist_name, album_name))
            print(f"Inserted new saved album: {artist_name} - {album_name}")

    conn.commit()

# Update num_tracks for each album in new_albums table
def update_album_track_counts(conn):
    cursor = conn.cursor()

    # Retrieve albums
    cursor.execute("SELECT album_id, artist_name, album_name FROM new_albums")
    albums = cursor.fetchall()

    for album_id, artist_name, album_name in albums:
        # Count the number of tracks for each album, considering similar album names
        cursor.execute('''SELECT COUNT(*)
                          FROM new_tracks
                          WHERE artist_name = ? AND
                                (album_name = ? OR
                                 album_name LIKE ? || ' (%)' OR
                                 album_name LIKE ? || ' [%]')
                       ''', (artist_name, album_name, album_name, album_name))

        num_tracks = cursor.fetchone()[0]

        if num_tracks:
            cursor.execute("UPDATE new_albums SET num_tracks = ? WHERE album_id = ?", (num_tracks, album_id))
            print(f"Updated track count for {artist_name} - {album_name}: {num_tracks}")

    conn.commit()

# Append new albums to the albums table or update their scrobble counts
def append_and_update_albums(conn):
    cursor = conn.cursor()

    # Fetch albums from the new_albums table
    cursor.execute("SELECT artist_name, album_name, scrobble_count, num_tracks, release_year, cover_art_url FROM new_albums")
    new_albums = cursor.fetchall()

    for artist_name, album_name, scrobble_count, num_tracks, release_year, cover_art_url in new_albums:
        # Check if the album exists in the albums table
        cursor.execute("SELECT album_id, scrobble_count FROM albums WHERE artist_name=? AND album_name=?", (artist_name, album_name))
        existing_album = cursor.fetchone()

        if existing_album:
            # If the album exists, add the scrobble_count value from the new_albums table
            album_id, existing_scrobble_count = existing_album
            if existing_scrobble_count != None:
                updated_scrobble_count = existing_scrobble_count + scrobble_count
            elif existing_scrobble_count == None:
                updated_scrobble_count = scrobble_count
            cursor.execute("UPDATE albums SET scrobble_count=? WHERE album_id=?", (updated_scrobble_count, album_id))
            print(f"Updated scrobble_count for {artist_name} - {album_name}: {updated_scrobble_count}")
        else:
            # If the album doesn't exist, insert it into the albums table
            cursor.execute('''INSERT INTO albums (artist_name, album_name, scrobble_count, num_tracks, release_year, cover_art_url)
                              VALUES (?, ?, ?, ?, ?, ?)''',
                           (artist_name, album_name, scrobble_count, num_tracks, release_year, cover_art_url))
            print(f"Inserted {artist_name} - {album_name} into albums table")

    conn.commit()

# Update albums with missing artist_id or album_id
def update_albums_with_missing_ids(conn):
    cursor = conn.cursor()

    # Retrieve albums with missing artist_id or album_id
    cursor.execute("SELECT album_id, artist_name, album_name FROM albums WHERE artist_id IS NULL OR album_id IS NULL")
    albums = cursor.fetchall()

    for album_id, artist_name, album_name in albums:
        # Check if the artist exists in the artists table
        cursor.execute("SELECT artist_id FROM artists WHERE artist_name=?", (artist_name,))
        artist = cursor.fetchone()

        if not artist:
            # If the artist doesn't exist, insert the artist into the artists table and get the artist_id
            cursor.execute("INSERT INTO artists (artist_name) VALUES (?)", (artist_name,))
            artist_id = cursor.lastrowid
            print(f"Inserted {artist_name} into artists table with artist_id {artist_id}")
        else:
            artist_id = artist[0]

        # Update the albums table with the correct artist_id and album_id
        cursor.execute("UPDATE albums SET artist_id = ? WHERE album_id = ?", (artist_id, album_id))
        print(f"Updated {artist_name} - {album_name} with artist_id {artist_id}")

    conn.commit()

# Updates the last_played timestamp for each album in the albums table
def update_last_played_for_albums(conn):
    # Create a new cursor object
    cursor = conn.cursor()

    # Get all albums from the albums table
    cursor.execute("SELECT artist_name, album_name FROM albums")
    albums = cursor.fetchall()

    for artist_name, album_name in albums:
        modified_album_name = remove_special_editions(album_name)
        # Find the latest timestamp for the album in the playlists table
        cursor.execute("""
            SELECT MAX(timestamp) FROM playlist
            WHERE artist_name = ? AND album_name = ?
        """, (artist_name, modified_album_name))
        last_played = cursor.fetchone()[0]

        # Update the last_played column for the album in the albums table
        cursor.execute("""
            UPDATE albums
            SET last_played = ?
            WHERE artist_name = ? AND album_name = ?
        """, (last_played, artist_name, album_name))

    # Commit the changes and close the cursor
    conn.commit()
    cursor.close()


def clean_album_names(conn):
    cursor = conn.cursor()

    # Select all rows from the playlist
    cursor.execute("SELECT id, album_name FROM playlist")
    rows = cursor.fetchall()

    # Define pattern to remove from album names
    patterns = [
        r'\(.*deluxe.*\)',
        r'\(.*edition.*\)',
        r'\(.*version.*\)',
        r'\(.*remaster.*\)',
        r'\(.*issue.*\)',
    ]

    # For each row, clean the album_name field and update the database
    for row in rows:
        new_album_name = row[1]
        for pattern in patterns:
            new_album_name = re.sub(pattern, '', new_album_name, flags=re.IGNORECASE)

        # Update the row in the database with the cleaned album_name
        cursor.execute("UPDATE playlist SET album_name = ? WHERE id = ?", (new_album_name.strip(), row[0]))

    # Commit changes to the database
    conn.commit()

def clean_new_album_names(conn):
    # Create a new cursor object
    cursor = conn.cursor()

    # Fetch all the album names from the albums table
    cursor.execute("SELECT album_id, album_name FROM new_albums")
    albums = cursor.fetchall()

    # Iterate through the albums and clean their names using remove_special_editions
    for album in albums:
        album_id = album[0]
        original_album_name = album[1]
        cleaned_album_name = remove_special_editions(original_album_name)

        # Update the album name in the albums table
        cursor.execute("UPDATE new_albums SET album_name=? WHERE album_id=?", (cleaned_album_name, album_id))

    # Commit the changes to the database
    conn.commit()

def populate_tracks_table(conn):
    cursor = conn.cursor()
    cursor.execute('''
        INSERT OR IGNORE INTO tracks (track_name, artist_name, album_name, scrobble_count, timestamp, mbid)
        SELECT track_name, artist_name, album_name, COUNT(*) as scrobble_count, MAX(timestamp) as timestamp, mbid
        FROM playlist
        GROUP BY track_name, artist_name, album_name
    ''')
    conn.commit()

# Insert unique artist and album pairs from tracks into albums
def populate_albums_table(conn):
    cursor = conn.cursor()
    
    # Insert artists into the artists table, ignoring duplicates
    cursor.execute('''
        INSERT OR IGNORE INTO artists (artist_name)
        SELECT DISTINCT artist_name
        FROM tracks
    ''')

    # Insert albums into the albums table, joining on the artists table to get the artist_id
    cursor.execute('''
        INSERT OR IGNORE INTO albums (artist_id, artist_name, album_name, mbid, last_played)
        SELECT artists.artist_id, tracks.artist_name, tracks.album_name, tracks.mbid, MAX(tracks.timestamp)
        FROM tracks
        INNER JOIN artists ON tracks.artist_name = artists.artist_name
        GROUP BY tracks.artist_name, tracks.album_name
    ''')

    conn.commit()

def update_albums_table_scrobbles(conn):
    cursor = conn.cursor()

    # Update num_tracks and scrobble_count in albums table
    cursor.execute('''
        UPDATE albums
        SET 
            num_tracks = (
                SELECT COUNT(*)
                FROM tracks
                WHERE albums.artist_name = tracks.artist_name AND albums.album_name = tracks.album_name
            ),
            scrobble_count = (
                SELECT CAST(SUM(scrobble_count) AS INTEGER) / COUNT(*)
                FROM tracks
                WHERE albums.artist_name = tracks.artist_name AND albums.album_name = tracks.album_name
            )
    ''')

    conn.commit()

def clean_saved_album_names(conn):
    # Create a new cursor object
    cursor = conn.cursor()

    # Fetch all the album names from the albums table
    cursor.execute("SELECT album_id, album_name FROM saved_albums")
    albums = cursor.fetchall()

    # Iterate through the albums and clean their names using remove_special_editions
    for album in albums:
        album_id = album[0]
        original_album_name = album[1]
        cleaned_album_name = remove_special_editions(original_album_name)

        # Update the album name in the albums table
        cursor.execute("UPDATE saved_albums SET album_name=? WHERE album_id=?", (cleaned_album_name, album_id))

    # Commit the changes to the database
    conn.commit()

    print("Album names cleaned.")

# Updates album_id values in the 'albums' table to have sequential numbering
def update_album_ids(conn):
    cursor = conn.cursor()
    
    # Fetch all records from the albums table
    cursor.execute("SELECT * FROM albums")
    albums = cursor.fetchall()
    
    # Create a temporary table with the new album_id values
    cursor.execute("""
    CREATE TEMPORARY TABLE temp_albums (
        album_id INTEGER PRIMARY KEY ,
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
    
    # Insert records into the temporary table with updated album_id values
    for index, album in enumerate(albums, start=1):
        new_album_id = index
        old_album_id = album[0]
        
        cursor.execute("""
        INSERT INTO temp_albums (album_id, album_name, artist_id, artist_name, scrobble_count, release_year, saved, num_tracks, cover_art_url, added_at, spotify_url, rym_genre, last_played, spotify_uri, mbid, release_type, country, release_length, tracks_mb)
        SELECT ?, album_name, artist_id, artist_name, scrobble_count, release_year, saved, num_tracks, cover_art_url, added_at, spotify_url, rym_genre, last_played, spotify_uri, mbid, release_type, country, release_length, tracks_mb
        FROM albums WHERE album_id = ?
        """, (new_album_id, old_album_id))

    # Drop the original albums table
    cursor.execute("DROP TABLE albums")
    
    # Rename the temporary table to albums
    cursor.execute("ALTER TABLE temp_albums RENAME TO albums")
    
    conn.commit()

