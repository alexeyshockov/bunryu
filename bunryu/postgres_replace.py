from __future__ import annotations

import dataclasses as dc
import re
from collections.abc import Mapping, Sequence
from contextlib import contextmanager
from typing import Self

from adbc_driver_manager.dbapi import Connection as PgConnection

from . import flow, postgres_base, postgres_config
from .app import BqReadStreamData
from .postgres_base import ConnectionPool, create_bulk_client

logger = postgres_base.logger


def create_staging_table(conn: PgConnection, db_ctx: IngestContext) -> None:
    t_full_name = db_ctx.f_name(db_ctx.table)
    stg_t_full_name = db_ctx.f_stg_name(db_ctx.table)

    # TODO Fail (?) if already exists
    with conn.cursor() as cur:
        cur.execute(f"""CREATE UNLOGGED TABLE {stg_t_full_name}
                        (LIKE {t_full_name} INCLUDING DEFAULTS INCLUDING GENERATED)""")

        cur.execute(f'ALTER TABLE {stg_t_full_name} OWNER TO "{db_ctx.owner}"')
        for grantee, privilege, is_grantable in db_ctx.grants:
            grant_sql = f'GRANT {privilege} ON {stg_t_full_name} TO "{grantee}"'
            if is_grantable == "YES":
                grant_sql += " WITH GRANT OPTION"
            cur.execute(grant_sql)

    conn.commit()
    logger.debug("Staging table created")


def make_staging_table_durable(conn: PgConnection, db_ctx: IngestContext) -> None:
    stg_t_full_name = db_ctx.f_stg_name(db_ctx.table)

    logger.debug("Making staging table durable (logged)...")
    with conn.cursor() as cur:
        cur.execute(f"ALTER TABLE {stg_t_full_name} SET LOGGED")
    conn.commit()
    logger.debug("Staging table is now durable (logged)")


def promote_staging_table(conn: PgConnection, db_ctx: IngestContext) -> None:
    t_full_name = db_ctx.f_name(db_ctx.table)
    stg_t_full_name = db_ctx.f_stg_name(db_ctx.table)

    """Atomically swap the tables, in a transaction."""
    with conn.cursor() as cur:
        # TODO Rename sequences

        # Rename target indexes and constraints (add _old suffix)
        for idx in db_ctx.index_defs:
            cur.execute(f"ALTER INDEX {db_ctx.f_name(idx.name)} RENAME TO {db_ctx.old_name(idx.name)}")
        for con_name in db_ctx.constraint_defs:
            cur.execute(f"""ALTER TABLE {t_full_name}
                            RENAME CONSTRAINT "{con_name}" TO {db_ctx.old_name(con_name)}""")

        # Rename staging indexes and constraints to the original names (remove _stg suffix)
        for idx in db_ctx.index_defs:
            cur.execute(f'ALTER INDEX {db_ctx.f_stg_name(idx.name)} RENAME TO "{idx.name}"')
        logger.debug("Staging table indexes have been renamed using original names")
        for con_name in db_ctx.constraint_defs:
            cur.execute(f'''ALTER TABLE {stg_t_full_name}
                            RENAME CONSTRAINT {db_ctx.stg_name(con_name)} TO "{con_name}"''')
        logger.debug("Staging table constraints have been renamed using original names")

        # Rename target table (add _old suffix)
        cur.execute(f"ALTER TABLE {t_full_name} RENAME TO {db_ctx.old_name(db_ctx.table)}")
        # Rename staging to the original target name
        cur.execute(f'ALTER TABLE {stg_t_full_name} RENAME TO "{db_ctx.table}"')

        # Recreate views
        for view_schema, view_name, view_def in db_ctx.view_defs:
            # Just recreate a view.
            # Possible, because we don't change its columns / data types. Otherwise, it's much more complicated, see:
            # https://dba.stackexchange.com/questions/62813/why-is-it-not-possible-to-alter-a-view-with-a-create-or-replace
            # Also, no need to reapply permissions.
            cur.execute(f'CREATE OR REPLACE VIEW "{view_schema}"."{view_name}" AS {view_def}')
            logger.debug(f"View {view_schema}.{view_name} has been recreated, to point to the new table")

        conn.commit()
        logger.debug("Staging table has been fully promoted")


def apply_indexes_and_warmup(conn: PgConnection, db_ctx: IngestContext) -> None:
    stg_t_full_name = db_ctx.f_stg_name(db_ctx.table)

    with conn.cursor() as cur:
        logger.debug("Creating original indexes on the staging table...")
        for idx in db_ctx.index_defs:
            cur.execute(idx.stg_ddl(db_ctx))
            logger.debug(f"Index {idx.name} has been created on the staging table")

        logger.debug("Adding original constraints to the staging table...")
        # Apply constraints (including primary key)
        for const, const_def in db_ctx.constraint_defs.items():
            stg_con_name = db_ctx.stg_name(const)
            cur.execute(f"ALTER TABLE {stg_t_full_name} ADD CONSTRAINT {stg_con_name} {const_def}")
            logger.debug(f"Constraint {const} has been added to the staging table")

        cur.execute(f"ANALYZE {stg_t_full_name}")

    conn.commit()


def cleanup_tables(conn: PgConnection, db_ctx: IngestContext) -> None:
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE {db_ctx.f_old_name(db_ctx.table)}")
    conn.commit()
    logger.debug("Previous table has been deleted (cleanup done)")


def redefine_fks(conn: PgConnection, db_ctx: IngestContext) -> None:
    with conn.cursor() as cur:
        for ref_schema, ref_table, fk_name, fk_def in db_ctx.ref_defs:
            # Drop FK, as it references previous (old) table now (after renaming)
            cur.execute(f'ALTER TABLE "{ref_schema}"."{ref_table}" DROP CONSTRAINT "{fk_name}"')
            # And create it again, using the original definition
            # (This will take time, as Postgres needs to check the table rows...)
            cur.execute(f'ALTER TABLE "{ref_schema}"."{ref_table}" ADD CONSTRAINT "{fk_name}" {fk_def}')
            conn.commit()
            logger.debug(f"Foreign key {fk_name} has been recreated")


# Works fine with escaped names
PG_INDEX_DEF_PATTERN = re.compile(r"INDEX\s+(\S+)\s+ON\s+(\S+)\s+")


@dc.dataclass(frozen=True, slots=True)
class PgIndexDef:
    name: str
    ddl: str
    """Full definition, like CREATE INDEX ..."""

    def stg_ddl(self, db_ctx: IngestContext) -> str:
        new_name, new_table = db_ctx.stg_name(self.name), db_ctx.f_stg_name(db_ctx.table)
        return PG_INDEX_DEF_PATTERN.sub(f"INDEX {new_name} ON {new_table} ", self.ddl, count=1)


@dc.dataclass(frozen=True, slots=True)
class IngestContext:
    conn_uri: str

    table: str
    """Destination table name."""
    schema: str
    """Destination table's schema name."""

    stg_table: str
    """Staging table name."""

    stg_pattern: str  # = "%s_stg"
    old_pattern: str  # = "%s_old"

    owner: str
    grants: Sequence[tuple[str, str, str]]  # (grantee, privilege, is_grantable)

    index_defs: Sequence[PgIndexDef]
    """Indexes defined on the target table."""
    constraint_defs: Mapping[str, str]  # name -> ddl
    """Constraints (including PK) defined on the destination table."""
    pk_columns: Sequence[str]
    """Primary key columns (if any)."""
    view_defs: Sequence[tuple[str, str, str]]  # (schema, name, ddl)
    """Views depending on this table, to be recreated after swapping the tables."""
    ref_defs: Sequence[tuple[str, str, str, str]]  # (schema, tbl_name, fk_name, ddl)
    """Foreign keys referencing this table, to be recreated for the new table."""

    def stg_name(self, obj: str) -> str:
        return f'"{self.stg_pattern % obj}"'

    def old_name(self, obj: str) -> str:
        return f'"{self.old_pattern % obj}"'

    def f_name(self, obj: str) -> str:
        return f'"{self.schema}"."{obj}"'

    def f_stg_name(self, obj: str) -> str:
        return self.f_name(self.stg_pattern % obj)

    def f_old_name(self, obj: str) -> str:
        return self.f_name(self.old_pattern % obj)

    @classmethod
    def retrieve(cls, conn: PgConnection, conn_uri: str, dest: postgres_config.Destination) -> Self:
        dest_table, dest_schema = dest.table, dest.db_schema
        assert isinstance(dest.ingest, postgres_config.IngestWithReplace)

        with conn.cursor() as cur:
            cur.execute(
                "SELECT tableowner FROM pg_tables WHERE schemaname = $1 AND tablename = $2", (dest_schema, dest_table)
            )
            if not (q_results := cur.fetchone()):
                raise ValueError(f"Table {dest_schema}.{dest_table} does not exist")
            owner = q_results[0]

            cur.execute(
                """
                        SELECT grantee, privilege_type, is_grantable
                        FROM information_schema.table_privileges
                        WHERE table_schema = $1
                          AND table_name = $2
                          AND grantee != $3
                        """,
                (dest_schema, dest_table, owner),
            )
            grants = cur.fetchall()

            cur.execute(
                """
                        SELECT i.relname              AS index_name,
                               PG_GET_INDEXDEF(i.oid) AS index_def
                        FROM pg_index x
                                 JOIN pg_class t ON t.oid = x.indrelid
                                 JOIN pg_class i ON i.oid = x.indexrelid
                                 LEFT JOIN pg_namespace pn ON pn.oid = t.relnamespace
                                 LEFT JOIN pg_constraint pc ON pc.conindid = i.oid AND pc.conrelid = t.oid
                        WHERE pn.nspname = $1
                          AND t.relname = $2
                          AND (pc.contype != 'p' OR pc.contype IS NULL)
                        """,
                (dest_schema, dest_table),
            )
            index_defs = [PgIndexDef(name, ddl) for name, ddl in cur.fetchall()]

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
            pk_columns = [col for (col,) in cur.fetchall()]

            # All the constraints (including PK)
            cur.execute(
                """
                        SELECT c.conname                   AS constraint_name,
                               PG_GET_CONSTRAINTDEF(c.oid) AS constraint_def
                        FROM pg_constraint c
                                 JOIN pg_namespace n ON n.oid = c.connamespace
                                 JOIN pg_class cl ON cl.oid = c.conrelid
                        WHERE n.nspname = $1
                          AND cl.relname = $2
                        """,
                (dest_schema, dest_table),
            )
            constraint_defs = {name: ddl for name, ddl in cur.fetchall()}  # noqa: C416

            # Views
            cur.execute(
                """
                        SELECT view_schema, view_name, PG_GET_VIEWDEF(view_schema || '.' || view_name) AS view_def
                        FROM information_schema.view_table_usage
                        WHERE table_schema = $1
                          AND table_name = $2
                        """,
                (dest_schema, dest_table),
            )
            view_defs = cur.fetchall()

            cur.execute(
                """
                        SELECT n.nspname                   AS referencing_schema,
                               cl.relname                  AS referencing_table,
                               c.conname                   AS fk_c_name,
                               PG_GET_CONSTRAINTDEF(c.oid) AS fk_c_def
                        FROM pg_constraint c
                                 JOIN pg_class cl ON cl.oid = c.conrelid
                                 JOIN pg_namespace n ON n.oid = cl.relnamespace
                                 JOIN pg_depend dep ON dep.objid = c.oid
                                 JOIN pg_class ref_t ON ref_t.oid = dep.refobjid
                                 JOIN pg_namespace ref_ns ON ref_ns.oid = ref_t.relnamespace
                        WHERE c.contype = 'f'
                          AND ref_ns.nspname = $1
                          AND ref_t.relname = $2
                        """,
                (dest_schema, dest_table),
            )
            ref_defs = cur.fetchall()

            # Triggers are out of scope for now
            # (It doesn't make sense to have a trigger on an immutable (external) table)

            return cls(
                conn_uri=conn_uri,
                table=dest_table,
                schema=dest_schema,
                stg_table=dest.ingest.stg_name_pattern % dest_table,
                stg_pattern=dest.ingest.stg_name_pattern,
                old_pattern=dest.ingest.old_name_patten,
                owner=owner,
                grants=grants,  # type: ignore
                index_defs=index_defs,
                pk_columns=pk_columns,
                constraint_defs=constraint_defs,
                view_defs=view_defs,  # type: ignore
                ref_defs=ref_defs,  # type: ignore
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
                with conn_pool() as conn, conn.cursor() as cur:
                    cur.adbc_ingest(
                        self._db_ctx.stg_table,
                        adjusted_data,
                        mode="append",
                        db_schema_name=self._db_ctx.schema,
                    )
                    conn.commit()
                stream_data.progress_reporter.report_written(data.num_rows)

        with ConnectionPool(self._db_ctx.conn_uri) as conn_pool:
            yield handle_rows


class ReplaceStrategy(postgres_base.IngestStrategy):
    def __init__(self, conn_uri: str, dest: postgres_config.Destination) -> None:
        self._conn_uri = conn_uri
        self._dest = dest

    @contextmanager
    def run(self):
        with create_bulk_client(self._conn_uri) as conn:
            db_ctx = IngestContext.retrieve(conn, self._conn_uri, self._dest)
            create_staging_table(conn, db_ctx)

        # Ingest rows from each read stream into the staging table
        yield StreamHandlers(db_ctx, self._dest.cast_columns)

        with create_bulk_client(self._conn_uri) as conn:
            make_staging_table_durable(conn, db_ctx)
            apply_indexes_and_warmup(conn, db_ctx)
            promote_staging_table(conn, db_ctx)
            redefine_fks(conn, db_ctx)
            cleanup_tables(conn, db_ctx)
