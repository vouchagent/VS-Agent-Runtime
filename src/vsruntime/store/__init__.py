from __future__ import annotations

from .base import TERMINAL, SqlStore
from .sqlite import SqliteStore


def open_store(url: str, *, pool_size: int | None = None) -> SqlStore:
    """Open a store from an address.

    ``sqlite:///file.db`` (a path relative to the working directory),
    ``sqlite:////abs/file.db``, ``sqlite://`` (in memory), or
    ``postgresql://user:pass@host/db``.
    """
    if url.startswith("sqlite:"):
        path = url[len("sqlite:"):]
        if path.startswith("///"):
            path = path[3:]
        elif path.startswith("//"):
            path = path[2:]
        return SqliteStore(path or ":memory:")
    if url.startswith(("postgresql:", "postgres:")):
        from .postgres import PostgresStore

        return PostgresStore(url, pool_size=pool_size)
    raise ValueError(f"unknown store address: {url.split(':', 1)[0]}:")


__all__ = ["open_store", "SqlStore", "SqliteStore", "TERMINAL"]
