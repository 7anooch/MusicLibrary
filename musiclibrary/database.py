"""
SQLite connection helper for Music Library.

Phase 1 of the OOP refactor: one small class around sqlite3 instead of
ad-hoc ``sqlite3.connect`` calls at module import time.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any, Callable, Optional, Union

from musiclibrary.config import Config, get_config

PathLike = Union[str, Path]


class Database:
    """
    Thin wrapper around a SQLite connection.

    Does not own schema migrations or domain queries yet (those remain in
    ``db_functions`` / later ``LibraryStore``). This class is only about
    connecting, cursors, commits, and optional UDFs.
    """

    def __init__(
        self,
        path: PathLike,
        *,
        isolation_level: Optional[str] = "",
        row_factory: Any = None,
    ):
        """
        Args:
            path: Database file path (created by SQLite if missing).
            isolation_level: Passed to ``sqlite3.connect``. Use ``None`` for
                autocommit (legacy ``musiclib.py`` behavior). Default ``""``
                keeps SQLite's normal transactional mode.
            row_factory: Optional row factory (e.g. ``sqlite3.Row``).
        """
        self.path = str(path)
        self.isolation_level = isolation_level
        self.row_factory = row_factory
        self.conn: Optional[sqlite3.Connection] = None

    @classmethod
    def from_config(
        cls,
        config: Optional[Config] = None,
        **kwargs: Any,
    ) -> "Database":
        """Build a Database using ``config.database_name``."""
        cfg = config or get_config()
        return cls(cfg.database_name, **kwargs)

    def connect(self) -> sqlite3.Connection:
        """Open the connection if needed and return it."""
        if self.conn is None:
            self.conn = sqlite3.connect(
                self.path,
                isolation_level=self.isolation_level,
            )
            if self.row_factory is not None:
                self.conn.row_factory = self.row_factory
        return self.conn

    def cursor(self) -> sqlite3.Cursor:
        """Return a cursor on the open connection (connects if needed)."""
        return self.connect().cursor()

    def execute(self, sql: str, params: tuple = ()) -> sqlite3.Cursor:
        """Execute a statement and return the cursor."""
        return self.connect().execute(sql, params)

    def executemany(self, sql: str, seq_of_params) -> sqlite3.Cursor:
        """Execute a statement against many parameter sequences."""
        return self.connect().executemany(sql, seq_of_params)

    def commit(self) -> None:
        """Commit the current transaction (no-op if not connected)."""
        if self.conn is not None:
            self.conn.commit()

    def close(self) -> None:
        """Close the connection if open."""
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def create_function(
        self,
        name: str,
        narg: int,
        func: Callable[..., Any],
    ) -> None:
        """Register a Python UDF on the connection (connects if needed)."""
        self.connect().create_function(name, narg, func)

    @property
    def connection(self) -> sqlite3.Connection:
        """Alias for ``connect()`` for callers that expect ``.connection``."""
        return self.connect()

    def __enter__(self) -> "Database":
        self.connect()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if exc_type is None:
            self.commit()
        self.close()
