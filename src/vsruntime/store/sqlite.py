from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from typing import Iterator

from .base import SqlStore, Tx


class SqliteStore(SqlStore):
    """SQLite backend: one file, no server. Good for one machine, tests and
    development. Several processes may share the file; SQLite lets one of them
    write at a time."""

    def __init__(self, path: str = ":memory:"):
        self.path = path
        self._mutex = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None, timeout=30)
        self._conn.row_factory = sqlite3.Row
        if path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=30000")

    @contextmanager
    def _tx(self) -> Iterator[Tx]:
        with self._mutex:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                yield Tx(cur, lambda sql: sql)
                cur.execute("COMMIT")
            except BaseException:
                cur.execute("ROLLBACK")
                raise
            finally:
                cur.close()

    def close(self) -> None:
        with self._mutex:
            self._conn.close()
