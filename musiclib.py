"""
CLI entry point for database setup and updates.

Uses :mod:`config`, :mod:`database`, and :class:`pipeline.UpdatePipeline`.
"""
import argparse

import discogs_client
import musicbrainzngs

from config import get_config
from database import Database
from db_functions import *
from functions import *
from lastfm_functions import *
from musicbrainz_functions import *
from pipeline import UpdatePipeline
from rym_functions import *
from spotify_functions import *

_cfg = get_config()

SPOTIFY_CLIENT_SECRET = _cfg.spotify_client_secret
SPOTIFY_CLIENT_ID = _cfg.spotify_client_id
LASTFM_API_KEY = _cfg.lastfm_api_key
LASTFM_SECRET = _cfg.lastfm_secret
LASTFM_USER = _cfg.lastfm_user
SPOTIFY_REDIRECT_URI = _cfg.spotify_redirect_uri
SPOTIFY_SCOPE = _cfg.spotify_scope
db_name = _cfg.database_name
SCRAPERAPI_KEY = _cfg.scraperapi_key
USE_SCRAPER = _cfg.use_scraperapi
use_spotify = _cfg.use_spotify

d = discogs_client.Client("MusicLibrary/0.1", user_token=_cfg.discogs_token)
musicbrainzngs.set_useragent("MusicLibrary", "0.1", "youremail@gmail.com")

# Autocommit connection matches previous musiclib.py behavior.
_db = Database.from_config(_cfg, isolation_level=None)
conn = _db.connect()
conn.create_function("IGNORE_PARENTHESIS_AND_BRACKETS", 2, ignore_parentheses_and_brackets)
cursor = conn.cursor()
conn.commit()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Music Library database setup and updates")
    parser.add_argument("--update", action="store_true", help="update the database")
    parser.add_argument("--import_csv", action="store_true", help="import data from csv")
    parser.add_argument("--reset", action="store_true", help="reset executed-function tracking")
    args = parser.parse_args()
    UpdatePipeline.from_config(_cfg).run(
        update=args.update,
        import_csv=args.import_csv,
        reset=args.reset,
    )
    if check_if_table_exists(conn, "albums"):
        if use_spotify:
            table_name = "saved_albums"
            num_entries = count_entries_in_table(table_name)
            print(f"The {table_name} table has {num_entries} entries.")
        table_name = "albums"
        num_entries = count_entries_in_table(table_name)
        print(f"The {table_name} table has {num_entries} entries.")
        table_name = "artists"
        num_entries = count_entries_in_table(table_name)
        print(f"The {table_name} table has {num_entries} entries.")

    _db.close()
