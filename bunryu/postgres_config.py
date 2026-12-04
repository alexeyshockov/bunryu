from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field

from . import _secrets
from .config import Source, read_config

# type Destination = StaticDestination | DynamicDestination


class PostgresTransfer(BaseModel):
    # context: Mapping[str, Any] = Field(repr=False)
    source: Source
    destination: Destination
    streams_max_in_flight: int = 5  # 1 stream = 1 Postgres connection


class IngestWithReplace(BaseModel):
    method: Literal["replace"] = "replace"
    stg_name_pattern: str = "%s_stg"
    old_name_patten: str = "%s_old"


DEFAULT_MERGE_QUERY = (Path(__file__).parent / "postgres_merge_query.j2").read_text()


class IngestWithMerge(BaseModel):
    method: Literal["merge"] = "merge"
    stg_name_pattern: str = "%s_stg"
    merge_query: str = DEFAULT_MERGE_QUERY
    """
    Jinja-templated MERGE query.

    Template context variables:
     - `stg_table`: staging table name (identifier escaped)
     - `dest_table`: destination table name (identifier escaped)
     - `dest_schema`: destination table schema name (identifier escaped)
     - `pk_columns`: tuple of primary key column names (identifier escaped)
     - `other_columns`: tuple of non-primary key column names (identifier escaped)
     - `all_columns`: tuple of all column names (identifier escaped)
    """


class ConnUriFromSSM(BaseModel):
    from_ssm_param: str


class ConnUriFromGCPSecret(BaseModel):
    from_gcp_secret: str


class ConnUriFromFile(BaseModel):
    from_file: str


class Destination(BaseModel):
    # https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING-URIS
    # Postgres has 63 characters limit for identifiers, and we need some space (like 4 chars) for internal suffixes
    table: str
    db_schema: str = "public"
    conn_uri: None | str | ConnUriFromSSM | ConnUriFromGCPSecret | ConnUriFromFile = None
    cast_columns: Mapping[str, str] = Field(default_factory=dict)
    """PostgreSQL Connection string (from PG* env vars by default)."""
    ingest: IngestWithReplace | IngestWithMerge = Field(discriminator="method", default_factory=IngestWithReplace)


def read_transfer_config(*files: Path | str) -> PostgresTransfer:
    raw_config = read_config(Path(f) for f in files)
    return PostgresTransfer(**raw_config)


def resolve_pg_conn_string(dest: Destination) -> str:
    # Unfortunately, ADBC does not allow passing an empty connection string to libpq (in which case PQconnectdb() uses
    # PG* env vars directly), so we need to build it ourselves
    if dest.conn_uri is None:  # Use PG* env vars
        conn_params = {
            # TODO Escape values properly
            k: v
            for k, v in {
                "host": os.getenv("PGHOST"),
                "port": os.getenv("PGPORT"),
                "user": os.getenv("PGUSER"),
                "password": os.getenv("PGPASSWORD"),
                "dbname": os.getenv("PGDATABASE"),
                "options": os.getenv("PGOPTIONS"),
            }.items()
            if v is not None
        }
        # https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING-KEYWORD-VALUE
        return " ".join(f"{k}={v}" for k, v in conn_params.items())
    if isinstance(dest.conn_uri, str):
        return dest.conn_uri
    if isinstance(dest.conn_uri, ConnUriFromSSM):
        return _secrets.from_ssm_param(dest.conn_uri.from_ssm_param)
    if isinstance(dest.conn_uri, ConnUriFromGCPSecret):
        return _secrets.from_google_cloud_secret(dest.conn_uri.from_gcp_secret)
    if isinstance(dest.conn_uri, ConnUriFromFile):
        return _secrets.from_file(dest.conn_uri.from_file)
    raise ValueError(f"Unsupported conn_uri type: {type(dest.conn_uri)}")
