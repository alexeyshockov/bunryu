import logging
from collections import deque
from collections.abc import Iterator, Callable
from contextlib import contextmanager, AbstractContextManager
from typing import Protocol

import adbc_driver_postgresql.dbapi
from adbc_driver_manager.dbapi import Connection as PgConnection

from .app import StreamHandlerFactory

logger = logging.getLogger("bunryu.postgres")


def sql_id(name: str) -> str:
    """Escape SQL identifier (table or column name)."""
    return f'"{name}"'


def create_bulk_client(uri: str):
    return adbc_driver_postgresql.dbapi.connect(uri, autocommit=False)


class ConnectionPool:
    """Simple unbounded connection pool."""

    def __init__(self, conn_uri: str) -> None:
        self._conn_uri = conn_uri
        self._pool: deque[adbc_driver_postgresql.dbapi.Connection] = deque()
        self._opened = False

    def __enter__(self) -> Callable[[], AbstractContextManager[PgConnection]]:
        self._opened = True
        return self.get

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._opened = False
        for conn in self._pool:
            conn.close()
        self._pool.clear()

    @contextmanager
    def get(self) -> Iterator[PgConnection]:
        assert self._opened, "ConnectionPool is closed"
        try:
            conn = self._pool.popleft()
        except IndexError:
            conn = create_bulk_client(self._conn_uri)
        try:
            yield conn
        finally:
            self._pool.append(conn)


class IngestStrategy(Protocol):
    @contextmanager
    def run(self) -> Iterator[StreamHandlerFactory]:
        ...
