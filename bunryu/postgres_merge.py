from __future__ import annotations

import dataclasses as dc
from collections.abc import Mapping, Sequence
from contextlib import contextmanager
from typing import Self

import jinja2
from adbc_driver_manager.dbapi import Connection as PgConnection

from . import flow, postgres_base, postgres_config
from .app import BqReadStreamData
from .postgres_base import ConnectionPool, create_bulk_client, sql_id

logger = postgres_base.logger


@contextmanager
def tmp_staging_table(conn: PgConnection, db_ctx: IngestContext):
    with conn.cursor() as cur:
        cur.execute(f"""CREATE TEMPORARY TABLE IF NOT EXISTS "{db_ctx.stg_table}"
                        (LIKE "{db_ctx.schema}"."{db_ctx.table}" INCLUDING DEFAULTS INCLUDING GENERATED)""")
    conn.commit()
    logger.debug("Staging table created")
    yield
    with conn.cursor() as cur:
        cur.execute(f'''TRUNCATE TABLE "{db_ctx.stg_table}"''')
    logger.debug("Staging table truncated")


@dc.dataclass(frozen=True, slots=True)
class IngestContext:
    conn_uri: str

    table: str
    schema: str
    """Target table's schema name."""

    stg_table: str

    all_columns: Sequence[str]
    """All destination table columns."""
    pk_columns: Sequence[str]
    """Primary key columns (if any)."""
    other_columns: Sequence[str]
    """Non primary key columns."""

    merge_query: str
    """Rendered MERGE query (from `destination.ingest.merge_query`)."""

    @classmethod
    def retrieve(cls, conn_uri, dest: postgres_config.Destination) -> Self:
        dest_schema, dest_table = dest.db_schema, dest.table
        stg_table = dest.ingest.stg_name_pattern % dest_table
        assert isinstance(dest.ingest, postgres_config.IngestWithMerge)

        with create_bulk_client(conn_uri) as conn, conn.cursor() as cur:
            # Get PK columns
            cur.execute(
                """
                        SELECT a.attname AS pk_column_name
                        FROM pg_index i
                                 JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
                                 JOIN pg_class t ON t.oid = i.indrelid
                                 JOIN pg_namespace n ON n.oid = t.relnamespace
                        WHERE i.indisprimary
                          AND n.nspname = $1
                          AND t.relname = $2;
                        """,
                (dest_schema, dest_table),
            )
            pk_columns = tuple(col for (col,) in cur.fetchall())

            if not pk_columns and not dest.ingest.merge_query:
                raise ValueError(
                    f"Target table {dest_schema}.{dest_table} has no primary key, and no custom merge_query is provided"
                )

            # Get all columns
            cur.execute(
                """
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = $1
                          AND table_name = $2
                        """,
                (dest_schema, dest_table),
            )
            all_columns = tuple(col for (col,) in cur.fetchall())

            other_columns = tuple(col for col in all_columns if col not in pk_columns)

            # TODO Separate command to debug the result (useful in case of a custom query)
            merge_query_tpl = dest.ingest.merge_query
            merge_query = (
                jinja2.Environment()  # noqa: S701
                .from_string(merge_query_tpl)
                .render(
                    dest_table=sql_id(dest_table),
                    dest_schema=sql_id(dest_schema),
                    stg_table=sql_id(stg_table),
                    pk_columns=tuple(sql_id(col) for col in pk_columns),
                    other_columns=tuple(sql_id(col) for col in other_columns),
                    all_columns=tuple(sql_id(col) for col in all_columns),
                )
            )

            return cls(
                conn_uri=conn_uri,
                table=dest_table,
                schema=dest_schema,
                stg_table=stg_table,
                all_columns=all_columns,
                pk_columns=pk_columns,
                other_columns=other_columns,
                merge_query=merge_query,
            )


# Must be picklable, for multiprocessing (one instance per worker process)
class StreamHandlers:
    def __init__(self, db_ctx: IngestContext, type_changes: Mapping[str, str]) -> None:
        self._db_ctx = db_ctx
        self._type_changes = type_changes

    @flow.handler_manager
    def __call__(self):
        """Create a BQ Storage stream handler (once per worker process)."""

        def handle_rows(stream_data: BqReadStreamData) -> None:
            for data in postgres_base.arrow_chunks(stream_data, 10_000):
                adjusted_data = postgres_base.cast_columns(data, self._type_changes)
                with conn_pool() as conn, tmp_staging_table(conn, self._db_ctx), conn.cursor() as cur:
                    cur.adbc_ingest(self._db_ctx.stg_table, adjusted_data, mode="append", temporary=True)
                    cur.execute(self._db_ctx.merge_query)
                    conn.commit()
                stream_data.progress_reporter.report_written(data.num_rows)

        with ConnectionPool(self._db_ctx.conn_uri) as conn_pool:
            yield handle_rows


# See also:
#  - https://dba.stackexchange.com/questions/295341/why-is-the-serial-primary-key-incrementing-despite-a-using-on-conflict-do-nothi
class MergeStrategy(postgres_base.IngestStrategy):
    def __init__(self, conn_uri: str, dest: postgres_config.Destination) -> None:
        self._conn_uri = conn_uri
        self._dest = dest

    @contextmanager
    def run(self):
        db_ctx = IngestContext.retrieve(self._conn_uri, self._dest)
        # Ingest rows from each read stream into the destination table
        yield StreamHandlers(db_ctx, self._dest.cast_columns)
