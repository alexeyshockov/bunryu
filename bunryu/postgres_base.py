import logging
from collections import deque
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from typing import Protocol

import adbc_driver_postgresql.dbapi
import pyarrow as pa
from adbc_driver_manager.dbapi import Connection as PgConnection

from .app import BqReadStreamData, StreamHandlerFactory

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
    def run(self) -> Iterator[StreamHandlerFactory]: ...


def cast_columns(table: pa.Table, changes: Mapping[str, str]) -> pa.Table:
    for col_name, target_type in changes.items():
        assert col_name in table.column_names
        table = table.set_column(
            table.column_names.index(col_name),
            col_name,
            table[col_name].cast(pa.type_for_alias(target_type)),
        )

    return table


def arrow_chunks(read_stream: BqReadStreamData, min_chunk_size: int) -> Iterator[pa.Table]:
    record_batches = []
    for page in read_stream.pages:
        record_batches.append(page.to_arrow())
        total_rows = sum(batch.num_rows for batch in record_batches)
        if total_rows >= min_chunk_size:
            yield pa.Table.from_batches(record_batches)
            record_batches = []
    if record_batches:
        yield pa.Table.from_batches(record_batches)
