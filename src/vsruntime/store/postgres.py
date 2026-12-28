from __future__ import annotations

import os
import queue
import threading
from contextlib import contextmanager
from functools import lru_cache
from typing import Iterator

from .base import SqlStore, Tx


@lru_cache(maxsize=512)
def _convert(sql: str) -> str:
    return sql.replace("?", "%s")


class PostgresStore(SqlStore):
    """PostgreSQL backend, for several workers on several machines.

    Needs the ``psycopg`` package (``pip install vs-agent-runtime[postgres]``).
    """

    for_update = " FOR UPDATE"
    claim_lock = " FOR UPDATE OF i SKIP LOCKED"

    def __init__(self, url: str, pool_size: int | None = None):
        """``pool_size`` is the most connections this process will ever hold
        open (default 10, or the VSRT_POOL_SIZE environment variable). Work
        beyond that waits its turn, so a busy process cannot use up the
        database's connections."""
        pool_size = pool_size or int(os.environ.get("VSRT_POOL_SIZE", "10"))
        self.pool_size = pool_size
        self._slots = threading.BoundedSemaphore(pool_size)
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError as exc:  # pragma: no cover
            raise ImportError("PostgreSQL support needs psycopg: pip install 'vs-agent-runtime[postgres]'") from exc
        self._psycopg = psycopg
        self._row_factory = dict_row
        self.url = url
        self._idle: queue.LifoQueue = queue.LifoQueue(maxsize=pool_size)
        self._closed = False

    def _connect(self):
        return self._psycopg.connect(self.url, autocommit=True, row_factory=self._row_factory)

    @contextmanager
    def _tx(self) -> Iterator[Tx]:
        self._slots.acquire()
        try:
            try:
                conn = self._idle.get_nowait()
            except queue.Empty:
                conn = self._connect()
        except BaseException:
            self._slots.release()
            raise
        healthy = True
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    yield Tx(cur, _convert)
        except (self._psycopg.OperationalError, self._psycopg.InterfaceError):
            healthy = False
            raise
        finally:
            if healthy and not self._closed and not conn.closed:
                try:
                    self._idle.put_nowait(conn)
                except queue.Full:
                    conn.close()
            else:
                try:
                    conn.close()
                except Exception:
                    pass
            self._slots.release()

    def _schema_lock(self, t: Tx) -> None:
        t.q("SELECT pg_advisory_xact_lock(7426001) AS locked")

    def _key_lock(self, t: Tx, service: str, key: str) -> None:
        t.q("SELECT pg_advisory_xact_lock(hashtextextended(?, 7426)) AS locked", (f"{service}\x1f{key}",))

    def close(self) -> None:
        self._closed = True
        while True:
            try:
                self._idle.get_nowait().close()
            except queue.Empty:
                return
