from __future__ import annotations

import datetime
import itertools
import logging
import statistics
import sys
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from pathlib import Path
from typing import Any, cast

import boto3
import rich_click as click
from boto3.dynamodb.types import TypeSerializer
from botocore.config import Config
from botocore.exceptions import ClientError
from google.cloud import bigquery as bq
from tenacity import Retrying, retry_if_exception, stop_after_delay, wait_exponential_jitter

from . import concurrently, dynamo_config, flow, threadtools
from .app import (
    PROGRESS_SPAN_LENGTH,
    WAIT_DEFAULT_DURATION,
    BqReadStream,
    BqReadStreamData,
    BqRow,
    BqStreamProgressReporter,
    ThreadExecution,
    TransferProgress,
    create_bq_client,
    prepare_bq_storage_session,
)
from .progress_monitor import LoggingProgressMonitor, RichProgressMonitor

try:
    from mypy_boto3_dynamodb import DynamoDBClient as CoreDynamoDBClient
except ImportError:
    type CoreDynamoDBClient = Any

type Row = Mapping[str, Any]

type RowHandlerFactory = Callable[[DynamoClient], flow.HandlerManager[BqRow]]

CHECK_INTERVAL = WAIT_DEFAULT_DURATION  # Seconds, how often to check the progress, to proceed with the next stream

RETRY_STOP_AFTER = 3 * PROGRESS_SPAN_LENGTH  # Seconds
RETRY_WAIT_INIT = 3  # Seconds, initial wait time for retrying a throttling error
RETRY_WAIT_MAX = PROGRESS_SPAN_LENGTH / 2  # Seconds, max wait time for retrying a throttling error

# TODO Use TransientRetryableChecker & ThrottledRetryableChecker
THROTTLING_ERRORS = [
    "ProvisionedThroughputExceededException",
    "ThrottlingException",
    "RequestLimitExceeded",
    "InternalServerError",
]

# TODO Simply skip (log) these errors, do not fail the whole stream (whole transfer)
# https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Programming.Errors.html
# https://boto3.amazonaws.com/v1/documentation/api/latest/guide/error-handling.html
LOGIC_ERRORS = [
    "ValidationException",
]

# See https://botocore.amazonaws.com/v1/documentation/api/latest/reference/config.html
AWS_CONNECTION_PARAMS = Config(
    max_pool_connections=10,  # FIXME Based on num of streams
    connect_timeout=5,  # Seconds
    read_timeout=5,  # Seconds
    # See https://boto3.amazonaws.com/v1/documentation/api/latest/guide/retries.html
    retries={  # type: ignore
        "max_attempts": 0,  # We will retry manually, with exponential backoff
        "mode": "standard",
    },
)

_serializer = TypeSerializer()

logger = logging.getLogger("bunryu.dynamo")


# Just monkey-patch it if a custom client config is needed
def create_boto_client() -> CoreDynamoDBClient:
    # Boto3 clients are thread-safe (but sessions are not!), see:
    # https://boto3.amazonaws.com/v1/documentation/api/latest/guide/clients.html#multithreading-or-multiprocessing-with-clients
    return boto3.client("dynamodb", config=AWS_CONNECTION_PARAMS)


def _get_dynamo_error_code(e: BaseException) -> str | None:
    if isinstance(e, ClientError):
        return e.response["Error"]["Code"]  # type: ignore
    return None


class DynamoClient:
    def __init__(self, boto_client: CoreDynamoDBClient, progress: BqStreamProgressReporter):
        self.progress = progress
        self.retryer = self._create_retry_policy()
        # We can refresh the client later, like every time N minutes, to avoid ExpiredTokenException
        self._boto_client = boto_client

    def _create_retry_policy(self) -> Retrying:
        return Retrying(
            reraise=True,  # Reraise the original exception after all retries fail (instead of RetryError)
            sleep=self._wait_on_throttling,
            retry=retry_if_exception(
                lambda e: isinstance(e, UnprocessedItemsError) or _get_dynamo_error_code(e) in THROTTLING_ERRORS
            ),
            stop=stop_after_delay(RETRY_STOP_AFTER),
            wait=wait_exponential_jitter(initial=RETRY_WAIT_INIT, max=RETRY_WAIT_MAX),
        )

    def _wait_on_throttling(self, seconds):
        self.progress.report_paused()
        concurrently.wait(seconds)
        self.progress.report_resumed()

    # See https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchWriteItem.html
    def _write_batch(self, items: Mapping[str, Collection]) -> Mapping[str, Collection]:
        response = self._boto_client.batch_write_item(RequestItems=items)
        return response.get("UnprocessedItems", {})

    def write_batch(self, items: Mapping[str, Collection]) -> None:
        assert len(items.values()) <= 25, "Batch size exceeds the maximum allowed size of 25 items"  # DynamoDB limit
        payload = items
        for attempt in self.retryer:
            with attempt:
                if unprocessed := self._write_batch(payload):
                    payload = unprocessed  # Retry with unprocessed items only
                    raise UnprocessedItemsError()


def to_dynamo(row: BqRow) -> Row:
    return {k: _value_to_dynamo(row[k]) for k in row}


# See https://boto3.amazonaws.com/v1/documentation/api/latest/reference/customizations/dynamodb.html#valid-dynamodb-types
def _value_to_dynamo(value):
    if isinstance(value, datetime.date | datetime.datetime):
        return {"S": value.isoformat()}
    if isinstance(value, float):
        return {"N": str(value)}
    return _serializer.serialize(value)


class UnprocessedItemsError(Exception):
    pass


def prepare_source_variations(
    source_table: bq.TableReference,
    config: dynamo_config.DynamoTransfer,
    columns: Collection[str],
) -> Iterable[Row]:
    assert columns, "At least one column must be specified to get the source variations"
    source_config = config.source
    bq_client = create_bq_client(source_config.project)
    columns_part = ", ".join(columns)
    query_job = bq_client.query(f"""
SELECT {columns_part} 
FROM `{source_table.project}.{source_table.dataset_id}.{source_table.table_id}` 
GROUP BY {columns_part}
""")
    return query_job.result()


def _ensure_dest_tables(source_table: bq.TableReference, config: dynamo_config.DynamoTransfer) -> None:
    def ensure_active_table(table_name: str, table_status: str | None) -> None:
        if table_status is None:
            try:
                boto_resp = boto_client.describe_table(TableName=table_name)
                table_status = boto_resp["Table"].get("TableStatus", "UNKNOWN")
            except ClientError as e:
                if _get_dynamo_error_code(e) != "ResourceNotFoundException":
                    raise
                match config.destination.if_not_exists:
                    case dynamo_config.FailIfNotExists():
                        raise
                    case dynamo_config.CreateIfNotExists(params=params):
                        boto_resp = boto_client.create_table(TableName=table_name, **params)
                        table_status = boto_resp["TableDescription"].get("TableStatus", "UNKNOWN")
        if table_status == "ACTIVE":
            return
        if table_status != "CREATING":
            raise RuntimeError(f"Destination table {table_name} is in unexpected state: {table_status}")
        while table_status == "CREATING":
            concurrently.wait(CHECK_INTERVAL)
            boto_resp = boto_client.describe_table(TableName=table_name)
            ensure_active_table(table_name, boto_resp["Table"].get("TableStatus", "UNKNOWN"))

    boto_client = create_boto_client()
    if isinstance(config.destination, dynamo_config.StaticDestination):
        ensure_active_table(config.destination.table, None)
    elif isinstance(config.destination, dynamo_config.DynamicDestination):
        source_columns = config.source_variation_columns()
        source_variations = prepare_source_variations(source_table, config, source_columns)
        # For dynamic destinations, we need to ensure that the table exists for each row
        with threadtools.task_group() as tg:
            for row in source_variations:
                tg.start_soon(ensure_active_table, config.table_for(row), None)


class StreamsLimiter:  # Inspired by CapacityLimiter in Trio/AnyIO
    """Decision maker for scaling up/down the number of streams currently being processed."""

    def __init__(self, config: dynamo_config.DynamoTransfer, progress: TransferProgress, /) -> None:
        self._config = config
        self._progress = progress

    @property
    def throttling_rate(self):
        if len(self._progress.snapshots) == 0:
            return 0.0
        snapshots = itertools.islice(self._progress.snapshots, self._config.streams_stabilisation_window)
        return statistics.fmean(s.streams_by_state["PAUSED"] / s.streams_by_state["PROCESSING"] for s in snapshots)

    def __iter__(self) -> Iterator[None]:
        while True:
            active_streams = sum(1 for s in self._progress.streams if s.is_active)
            if (
                active_streams >= self._config.streams_max_in_flight
                or self.throttling_rate >= self._config.throttling_threshold
            ):
                concurrently.wait(CHECK_INTERVAL)
                continue
            yield  # Start processing the next stream
            if active_streams < self._config.streams_start:
                continue  # Start the initial number of streams immediately
            concurrently.wait(self._config.streams_stabilisation_window)


def run(
    execution: ThreadExecution,
    config: dynamo_config.DynamoTransfer,
    row_handler_f: RowHandlerFactory,
) -> None:
    with execution:
        table_ref = execution.prepare_source(config.source)

        _ensure_dest_tables(table_ref, config)
        bq_session = prepare_bq_storage_session(table_ref, config.source)

        stream_handler_f = StreamHandlerFactory(row_handler_f)

        with execution.start_transfer(bq_session, stream_handler_f) as (progress, executor):
            processing_limiter = StreamsLimiter(config, progress)
            for bq_stream, _ in zip(bq_session.streams, processing_limiter, strict=False):
                if execution.shutting_down:
                    break
                executor.start(BqReadStream.create(bq_stream))


# Must be picklable, for multiprocessing (one instance per worker process)
class DefaultRowHandlerFactory:
    def __init__(self, config: dynamo_config.DynamoTransfer):
        self._config = config

    # Once per BigQuery read stream
    def __call__(self, dynamo_client: DynamoClient) -> flow.HandlerManager[BqRow]:
        # TODO WriteFailed & WriteSuccess events...
        @flow.handler
        def write_rows(payload: Collection[Row] | Row) -> None:
            rows = cast(Collection[Row], [payload] if isinstance(payload, Mapping) else payload)
            assert len(rows) > 0
            requests = {}
            for row in rows:
                table_arn = self._config.table_for(row)
                requests.setdefault(table_arn, []).append({"PutRequest": {"Item": row}})
            dynamo_client.write_batch(requests)

        # TODO Handle errors (wrapper)
        return flow.map(to_dynamo) >> flow.buffer(self._config.destination.put_max_batch_size) >> write_rows()


# Must be picklable, for multiprocessing (one instance per worker process)
class StreamHandlerFactory:
    def __init__(self, row_handler_f: RowHandlerFactory):
        self._row_handler_f = row_handler_f

    # Once per worker process
    @flow.handler_manager
    def __call__(self):
        def handle_rows(stream_data: BqReadStreamData) -> None:
            dynamo_client = DynamoClient(boto_client, stream_data.progress_reporter)
            with self._row_handler_f(dynamo_client) as row_handler:
                for row in stream_data:
                    row_handler(row)

        boto_client = create_boto_client()
        yield handle_rows
        boto_client.close()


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
    t_config = dynamo_config.read_transfer_config(transfer_config, *transfer_config_overrides)

    # TODO Configurable pipeline
    row_handler_f = DefaultRowHandlerFactory(t_config)

    pm = RichProgressMonitor() if interactive else LoggingProgressMonitor(log_format, logger)
    # exec_factory = WorkerThreadExecution if transfer_config.executor_type == "worker_thread" else ThreadExecution
    exec_factory = ThreadExecution

    pm.setup_logging(log_level)
    logging.getLogger("botocore.credentials").setLevel(logging.WARNING)
    with threadtools.task_group() as tg:
        execution = exec_factory()
        tg.start_soon(run, execution, t_config, row_handler_f)
        pm.observe(execution)
        tg.scope.cancel()


if __name__ == "__main__":
    cli()
