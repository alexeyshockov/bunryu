from __future__ import annotations

import sys
from collections.abc import Iterable, Iterator
from pathlib import Path

import rich_click as click
from google.cloud.bigquery_storage_v1 import types as bq_storage

from bunryu.postgres_merge import MergeStrategy
from bunryu.postgres_replace import ReplaceStrategy
from . import concurrently, threadtools, postgres_config, postgres_base
from .app import (
    BqReadStream,
    ThreadExecution,
    TransferProgress,
    prepare_bq_storage_session, WAIT_DEFAULT_DURATION, )
from .progress_monitor import LoggingProgressMonitor, RichProgressMonitor

CHECK_INTERVAL = WAIT_DEFAULT_DURATION


class StreamsLimiter:
    def __init__(self, config: postgres_config.PostgresTransfer, progress: TransferProgress, /) -> None:
        self._config = config
        self._progress = progress

    def __iter__(self) -> Iterator[None]:
        while True:
            active_streams = sum(1 for s in self._progress.streams if s.is_active)
            if active_streams >= self._config.streams_max_in_flight:
                concurrently.wait(CHECK_INTERVAL)
                continue
            yield  # Start processing the next stream


def run(
    execution: ThreadExecution,
    config: postgres_config.PostgresTransfer,
) -> None:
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
                executor.start(BqReadStream.create(bq_stream))


@click.command()
@click.option("--interactive/--non-interactive",
              default=sys.stdout.isatty())
@click.option("--log-format",
              default="plain",
              type=click.Choice(["plain", "rich", "json"]))
@click.option("--log-level",
              default="INFO",
              type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]))
@click.argument("transfer_configs",
                nargs=-1,
                type=click.Path(exists=True, dir_okay=False))
def cli(
    interactive: bool,
    log_format: str,
    log_level: str,
    configs: Iterable[Path | str],
) -> None:
    if not configs:
        raise click.UsageError("At least one transfer config file must be specified")

    transfer_config = postgres_config.read_transfer_config(configs)

    progress_monitor = RichProgressMonitor() if interactive else LoggingProgressMonitor(log_format, postgres_base.logger)

    progress_monitor.setup_logging(log_level)
    with threadtools.task_group() as tg:
        execution = ThreadExecution()
        tg.start_soon(run, execution, transfer_config)
        progress_monitor.observe(execution)
        tg.scope.cancel()


if __name__ == "__main__":
    cli()
