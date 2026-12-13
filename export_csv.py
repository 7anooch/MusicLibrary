"""
Export albums and artists tables to TSV files.

Run explicitly:  python export_csv.py
Does nothing on import (safe to import from other modules).
"""
from __future__ import annotations

import argparse
import csv
import sqlite3

from musiclibrary.config import get_config


def export_tables(db_path: str, *, album_out: str = "album_data.csv", artist_out: str = "artist_data.csv") -> None:
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT album_name, artist_name, release_year, genre,
               release_type, cover_art_url, spotify_url,
               mbid, country, release_length, tracks_mb, spotify_id
        FROM albums
        """
    )
    album_headers = [
        "album_name",
        "artist_name",
        "release_year",
        "genre",
        "release_type",
        "cover_art_url",
        "spotify_url",
        "mbid",
        "country",
        "release_length",
        "tracks_mb",
        "spotify_id",
    ]
    with open(album_out, "w", newline="") as f:
        writer = csv.writer(f, delimiter="\t")
        writer.writerow(album_headers)
        writer.writerows(cursor.fetchall())

    cursor.execute(
        """
        SELECT artist_name, artist_image, spotify_url
        FROM artists
        """
    )
    artist_headers = ["artist_name", "artist_image", "spotify_url"]
    with open(artist_out, "w", newline="") as f:
        writer = csv.writer(f, delimiter="\t")
        writer.writerow(artist_headers)
        writer.writerows(cursor.fetchall())

    conn.close()
    print(f"Data successfully saved to {album_out} and {artist_out}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Export Music Library tables to TSV")
    parser.add_argument(
        "--db",
        default=None,
        help="SQLite path (default: config / MUSICLIBRARY_DB)",
    )
    args = parser.parse_args()
    db_path = args.db or get_config().database_name
    export_tables(db_path)


if __name__ == "__main__":
    main()
