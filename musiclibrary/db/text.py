"""Shared string / genre file helpers used by DB ops."""
from __future__ import annotations

import os
import re
import time

import requests

# Compares two strings after removing any text within parentheses or brackets.
def ignore_parentheses_and_brackets(string1, string2):
    pattern = r' ?[\(\[].*?[\)\]]'
    cleaned_string1 = re.sub(pattern, '', string1).lower()
    cleaned_string2 = re.sub(pattern, '', string2).lower()
    return cleaned_string1 == cleaned_string2

# Saves unique genres to a file
def save_genres_to_file(conn, filename="genres.txt"):
    cursor = conn.cursor()

    cursor.execute("SELECT genres FROM albums")
    genres_data = cursor.fetchall()

    unique_genres = set()

    for genres in genres_data:
        if genres[0]:
            genre_list = [genre.strip() for genre in genres[0].split(',')]
            unique_genres.update(genre_list)

    with open(filename, "w") as file:
        file.write("\n".join(sorted(unique_genres)))

    print(f"Saved genres to {filename}")

# Removes specified genres from the albums in the database
def remove_genres_from_albums(conn, filename="genres.txt"):
    cursor = conn.cursor()

    # Read genres to remove from the file
    with open(filename, "r") as file:
        genres_to_remove = {line.strip() for line in file.readlines()}

    # Get albums with their genres
    cursor.execute("SELECT album_id, genres FROM albums")
    albums = cursor.fetchall()

    for album_id, genres in albums:
        if not genres:
            continue

        # Split genres into a list, remove the unwanted genres and join them back
        genre_list = [genre.strip() for genre in genres.split(',')]
        updated_genre_list = [genre for genre in genre_list if genre not in genres_to_remove]
        updated_genres = ', '.join(updated_genre_list)

        # Update the album's genres
        if updated_genres != genres:
            cursor.execute("UPDATE albums SET genres = ? WHERE album_id = ?", (updated_genres, album_id))

    conn.commit()
    print("Removed specified genres from albums.")

# Updates an existing genre with a new genre in the albums table
def update_genre(conn, current_genre, new_genre):
    # Create a new cursor object
    cursor = conn.cursor()

    # Update genre in the albums table
    query = "UPDATE albums SET genres = REPLACE(genres, ?, ?) WHERE genres LIKE ?"
    cursor.execute(query, (current_genre, new_genre, f"%{current_genre}%"))

    # Commit the changes and close the cursor
    conn.commit()
    cursor.close()

# Loads a list of skipped albums from a file
def load_skipped_albums_list(file_name):
    if not os.path.isfile(file_name):
        return set()

    skipped_albums = set()
    try:
        with open(file_name, "r") as f:
            for line in f:
                parts = line.strip().split(" - ", 1)  # only split on the first dash
                if len(parts) == 2:
                    skipped_albums.add(tuple(parts))
                else:
                    print(f"Invalid entry in skipped_albums file: {line.strip()}")
    except FileNotFoundError:
        pass
    
    return skipped_albums

# Saves a list of skipped albums to a file
def save_skipped_albums_list(skipped_albums_file, skipped_albums):
    with open(skipped_albums_file, "w") as f:
        for artist_name, album_name in skipped_albums:
            f.write(f"{artist_name} - {album_name}\n")

# Removes special edition markers from an album name
def remove_special_editions(album_name):
    if album_name is None:
        return ""

    words = ['edition', 'anniversary', 'bonus', 'reissue', 'issue', 'deluxe', 'remaster', 'remastered', 'version']
    joined = '|'.join(words)
    pattern = (
        r'(\[.*(' + joined + r').*\]|\(.*(' + joined + r').*\)|\{.*('
        + joined + r').*\})'
    )
    modified_album_name = re.sub(pattern, '', album_name, flags=re.IGNORECASE)

    return modified_album_name.strip()

def get_with_retry(url, headers, max_retries=3):
    retries = 0
    while retries < max_retries:
        try:
            response = requests.get(url, headers=headers, timeout=10)
            response.raise_for_status()  # raises an HTTPError if the response status isn't '200 OK'
            return response
        except (requests.exceptions.HTTPError, requests.exceptions.Timeout) as e:
            print(f"Error occurred: {e}, retrying...")
            retries += 1
    return None

