"""Legacy GUI database helper. Prefer ``database.Database`` for new code."""
from __future__ import annotations

from musiclibrary.config import get_config
from musiclibrary.database import Database


class DatabaseHandler:
    """
    Thin compatibility wrapper used by ``main.MusicLibraryApp``.

    Internally uses :class:`database.Database`.
    """

    def __init__(self, db_path=None):
        path = db_path or get_config().database_name
        self.db_path = path
        self._db = Database(path)
        self.conn = self._db.connect()

    @property
    def db(self) -> Database:
        """Underlying :class:`database.Database` (for LibraryStore, etc.)."""
        return self._db

    def connect_db(self):
        self.conn = self._db.connect()
        return self.conn

    def get_albums(self):
        cursor = self.conn.cursor()
        cursor.execute(
            "SELECT artist_name, album_name, genre, release_year, scrobble_count "
            "FROM albums"
        )
        return cursor.fetchall()

    def close(self):
        self._db.close()
        self.conn = None
