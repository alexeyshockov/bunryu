from __future__ import annotations

import sys
from collections.abc import Iterable, Iterator
from pathlib import Path

import rich_click as click
from google.cloud.bigquery_storage_v1 import types as bq_storage

from bunryu.postgres_merge import MergeStrategy
from bunryu.postgres_replace import ReplaceStrategy

from . import concurrently, postgres_base, postgres_config, threadtools
from .app import (
    WAIT_DEFAULT_DURATION,
    BqReadStream,
    ThreadExecution,
    TransferProgress,
    prepare_bq_storage_session,
)
from .progress_monitor import LoggingProgressMonitor, RichProgressMonitor

CHECK_INTERVAL = WAIT_DEFAULT_DURATION


class StreamsLimiter:
    def __init__(self, config: postgres_config.PostgresTransfer, progress: TransferProgress, /) -> None:
        self._config = config
        self._progress = progress

    def __iter__(self) -> Iterator[None]:
        while True:
            if self._progress.num_active_streams >= self._config.streams_max_in_flight:
                concurrently.wait(CHECK_INTERVAL)
                continue
            yield  # Start processing the next stream


def run(
    execution: ThreadExecution,
    config: postgres_config.PostgresTransfer,
) -> None:
    with execution:
        table_ref = execution.prepare_source(config.source)
        bq_session = prepare_bq_storage_session(table_ref, config.source, data_format=bq_storage.DataFormat.ARROW)

        dest = config.destination
        conn_uri = postgres_config.resolve_pg_conn_string(dest)

        if dest.ingest.method == "merge":
            ingest_strategy = MergeStrategy(conn_uri, dest)
        else:  # dest.ingest.method == "replace"
            ingest_strategy = ReplaceStrategy(conn_uri, dest)

        with ingest_strategy.run() as stream_handler_f:
            with execution.start_transfer(bq_session, stream_handler_f) as (progress, executor):
                processing_limiter = StreamsLimiter(config, progress)
                for bq_stream, _ in zip(bq_session.streams, processing_limiter, strict=False):
                    if execution.shutting_down:
                        break
                    executor.start(BqReadStream.create(bq_stream))


@click.command()
@click.option("--interactive/--non-interactive", default=sys.stdout.isatty())
@click.option("--log-format", default="plain", type=click.Choice(["plain", "rich", "json"]))
@click.option("--log-level", default="INFO", type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]))
@click.argument("transfer_config", type=click.Path(exists=True, dir_okay=False))
@click.argument("transfer_config_overrides", nargs=-1, type=click.Path(exists=True, dir_okay=False))
def cli(
    interactive: bool,
    log_format: str,
    log_level: str,
    transfer_config: Path | str,
    transfer_config_overrides: Iterable[Path | str],
) -> None:
    t_config = postgres_config.read_transfer_config(transfer_config, *transfer_config_overrides)
    pm = RichProgressMonitor() if interactive else LoggingProgressMonitor(log_format, postgres_base.logger)
    pm.setup_logging(log_level)
    with threadtools.task_group() as tg:
        execution = ThreadExecution()
        tg.start_soon(run, execution, t_config)
        pm.observe(execution)
        tg.scope.cancel()


if __name__ == "__main__":
    cli()
