"""CSV / GitHub import into albums and artists."""
from __future__ import annotations

import csv
import os

import pandas as pd
import requests

def update_database_from_csv(conn):

    albumdat = input('Please enter the name of the album data CSV file (e.g. album_data.csv): ')
    artistdat = input('Please enter the name of the artist data CSV file (e.g. artist_data.csv): ')

    try:
        cursor = conn.cursor()

        # Read the CSV file using pandas. If your CSV file is tab-delimited, use '\t' as the delimiter
        df = pd.read_csv(albumdat, delimiter='\t')

        # Iterate over each row in the DataFrame
        for idx, row in df.iterrows():
            try:
                # Update each row in the database
                cursor.execute("""
                    UPDATE albums
                    SET
                        release_year = COALESCE(release_year, ?),
                        genre = COALESCE(genre, ?),
                        genre_rym = COALESCE(genre_rym, ?),
                        release_type = COALESCE(release_type, ?),
                        cover_art_url = COALESCE(cover_art_url, ?),
                        spotify_url = COALESCE(spotify_url, ?),
                        mbid = COALESCE(mbid, ?),
                        country = COALESCE(country, ?),
                        release_length = COALESCE(release_length, ?),
                        spotify_id = COALESCE(spotify_id, ?)
                    WHERE album_name = ? AND artist_name = ?
                """, (row['release_year'], row['genre'], row['genre'], row['release_type'], row['cover_art_url'], row['spotify_url'], row['mbid'], row['country'], row['release_length'], row['spotify_id'], row['album_name'], row['artist_name']))
            except sqlite3.Error as e:
                print(f"An error occurred when updating row {idx}: {e}")

        conn.commit()
        print("Done importing album data from CSV!")
    except Exception as e:
        print(f"An error occurred: {e}")

    try:
        cursor = conn.cursor()

        # Read the CSV file using pandas. If your CSV file is tab-delimited, use '\t' as the delimiter
        df = pd.read_csv(artistdat, delimiter='\t')

        # Iterate over each row in the DataFrame
        for idx, row in df.iterrows():
            try:
                # Update each row in the database
                cursor.execute("""
                    UPDATE artists
                    SET
                        spotify_url = COALESCE(spotify_url, ?)
                    WHERE artist_name = ?
                """, (row['spotify_url'], row['artist_name']))
            except sqlite3.Error as e:
                print(f"An error occurred when updating row {idx}: {e}")

        # Commit the changes and close the connection
        conn.commit()
        print("Done importing artist data from CSV!")
    except Exception as e:
        print(f"An error occurred: {e}")

def download_latest_csv(url, filename):
    response = requests.get(url)
    with open(filename, 'wb') as file:
        file.write(response.content)

def update_database_from_github_csv(conn):
    from musiclibrary.db.core import ensure_genre_columns

    ensure_genre_columns(conn)
    # Hardcoded URLs of the album and artist data CSV files on GitHub
    albumdat_url = 'https://raw.githubusercontent.com/7anooch/MusicLibrary-data/main/album_data_20230909.csv'
    artistdat_url = 'https://raw.githubusercontent.com/7anooch/MusicLibrary-data/main/artist_data_20230909.csv'
    
    # Set the names of the local files to be downloaded
    albumdat = "album_data_20230909.csv"
    artistdat = "artist_data_20230909.csv"

    # Download the CSV files
    download_latest_csv(albumdat_url, albumdat)
    download_latest_csv(artistdat_url, artistdat)

    cursor = conn.cursor()

    album_counter = 0
    artist_counter = 0

    try:
        # Read the CSV file using pandas. If your CSV file is tab-delimited, use '\t' as the delimiter
        df = pd.read_csv(albumdat, delimiter='\t')

        # Iterate over each row in the DataFrame
        for idx, row in df.iterrows():
            try:
                # Update each row in the database
                cursor.execute("""
                    UPDATE albums
                    SET
                        release_year = COALESCE(release_year, ?),
                        genre = COALESCE(genre, ?),
                        genre_rym = COALESCE(genre_rym, ?),
                        release_type = COALESCE(release_type, ?),
                        cover_art_url = COALESCE(cover_art_url, ?),
                        spotify_url = COALESCE(spotify_url, ?),
                        mbid = COALESCE(mbid, ?),
                        country = COALESCE(country, ?),
                        release_length = COALESCE(release_length, ?),
                        spotify_id = COALESCE(spotify_id, ?)
                    WHERE album_name = ? AND artist_name = ?
                """, (row['release_year'], row['genre'], row['genre'], row['release_type'], row['cover_art_url'], row['spotify_url'], row['mbid'], row['country'], row['release_length'], row['spotify_id'], row['album_name'], row['artist_name']))

                if cursor.rowcount > 0:  # if an album was updated
                    album_counter += 1

            except sqlite3.Error as e:
                print(f"An error occurred when updating row {idx}: {e}")

        conn.commit()
        print(f"Done importing album data from CSV! {album_counter} albums found.")
    except Exception as e:
        print(f"An error occurred: {e}")

    try:
        # Read the CSV file using pandas. If your CSV file is tab-delimited, use '\t' as the delimiter
        df = pd.read_csv(artistdat, delimiter='\t')

        # Iterate over each row in the DataFrame
        for idx, row in df.iterrows():
            try:
                # Update each row in the database
                cursor.execute("""
                    UPDATE artists
                    SET
                        spotify_url = COALESCE(spotify_url, ?)
                    WHERE artist_name = ?
                """, (row['spotify_url'], row['artist_name']))

                if cursor.rowcount > 0:  # if an artist was updated
                    artist_counter += 1

            except sqlite3.Error as e:
                print(f"An error occurred when updating row {idx}: {e}")

        # Commit the changes and close the connection
        conn.commit()
        print(f"Done importing artist data from CSV! {artist_counter} artists found.")
    except Exception as e:
        print(f"An error occurred: {e}")

