from __future__ import annotations

import datetime
import itertools
import logging
import os
import statistics
import sys
import threading
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast

import boto3
import rich_click as click
from boto3.dynamodb.types import TypeSerializer
from botocore.config import Config
from botocore.exceptions import ClientError
from google.cloud import bigquery as bq
from tenacity import Retrying, retry_if_exception, stop_after_delay, wait_exponential_jitter

from . import dynamo_config, flow, concurrent
from .app import (
    PROGRESS_SPAN_LENGTH,
    WAIT_DEFAULT_DURATION,
    BqReadStream,
    BqRow,
    Execution,
    BqStreamProgressReporter,
    TransferProgress,
    create_bq_client,
    prepare_bq_source_table,
    prepare_bq_storage_session,
)
from .flow import HandlerManager
from .progress_monitor import LoggingProgressMonitor, RichProgressMonitor

try:
    from mypy_boto3_dynamodb import DynamoDBClient as CoreDynamoDBClient
except ImportError:
    type CoreDynamoDBClient = Any

type Row = Mapping[str, Any]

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
# TODO Configurable...
# https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Programming.Errors.html
# https://boto3.amazonaws.com/v1/documentation/api/latest/guide/error-handling.html
LOGIC_ERRORS = [
    "ValidationException",
]

AWS_CONNECTION_PARAMS = Config(
    # See https://boto3.amazonaws.com/v1/documentation/api/latest/guide/retries.html
    retries={  # type: ignore
        "max_attempts": 0,  # We will retry manually, with exponential backoff
        "mode": "standard",
    }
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


class DynamoClientFactory:
    def __init__(self):
        self._lock = threading.Lock()
        self._boto_client: CoreDynamoDBClient | None = None
        self._pid: int | None = None

    def _create_boto_client(self) -> None:
        with self._lock:
            if self._boto_client is not None:
                return
            self._boto_client = create_boto_client()
            self._pid = os.getpid()

    @contextmanager
    def __call__(self, progress: BqStreamProgressReporter):
        if self._boto_client is None:
            self._create_boto_client()
        assert os.getpid() == self._pid, f"{self.__class__.__name__} is already initialized (in another process)"
        assert self._boto_client
        yield DynamoClient(self._boto_client, progress)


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
        concurrent.wait(seconds)
        self.progress.report_resumed()

    def _write_batch(self, table_arn: str, items: list) -> list:
        response = self._boto_client.batch_write_item(
            RequestItems={  # type: ignore
                table_arn: items
            }
        )
        table_unprocessed_items = []
        if unprocessed_items := response.get("UnprocessedItems"):
            table_unprocessed_items = list(unprocessed_items.values())[0]
        return table_unprocessed_items

    def write_batch(self, table_arn: str, items: list) -> None:
        assert len(items) <= 25, "Batch size exceeds the maximum allowed size of 25 items"  # DynamoDB limit
        payload = items
        for attempt in self.retryer:
            with attempt:
                if unprocessed := self._write_batch(table_arn, payload):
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
    columns: Collection[str] = (),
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


def _ensure_dest_tables(execution: Execution, config: dynamo_config.Destination) -> None:
    def ensure_active_table(table_name: str, table_status: str | None) -> None:
        if table_status is None:
            try:
                boto_resp = boto_client.describe_table(TableName=table_name)
                table_status = boto_resp["Table"].get("TableStatus", "UNKNOWN")
            except ClientError as e:
                if _get_dynamo_error_code(e) != "ResourceNotFoundException":
                    raise
                match config.if_not_exists:
                    case dynamo_config.FailIfNotExists():
                        raise
                    case dynamo_config.CreateIfNotExists(params=params):
                        boto_resp = boto_client.create_table(TableName=table_name, **params)
                        table_status = boto_resp["TableDescription"].get("TableStatus", "UNKNOWN")
        if table_status == "ACTIVE":
            return
        if table_status != "CREATING":
            raise RuntimeError(f"Destination table {config.table_arn} is in unexpected state: {table_status}")
        while table_status == "CREATING":
            execution.wait(CHECK_INTERVAL)
            boto_resp = boto_client.describe_table(TableName=config.table_arn)
            ensure_active_table(table_name, boto_resp["Table"].get("TableStatus", "UNKNOWN"))

    boto_client = create_boto_client()
    if isinstance(config, dynamo_config.StaticDestination):
        return ensure_active_table(config.table, None)
    else:
        # For dynamic destinations, we need to ensure that the table exists for each row
        for row in execution.transfer.streams:
            table_name = config.table_for(row)
            if not table_name:
                raise ValueError(f"Destination table name is not specified for row: {row}")
            ensure_active_table(table_name, None)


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
                concurrent.wait(CHECK_INTERVAL)
                continue
            yield  # Start processing the next stream
            if active_streams < self._config.streams_start:
                continue  # Start the initial number of streams immediately
            concurrent.wait(self._config.streams_stabilisation_window)


def run(
    execution: Execution,
    config: dynamo_config.DynamoTransfer,
    handler_factory: Callable[[BqStreamProgressReporter], HandlerManager[BqRow]],
) -> None:
    table_ref = prepare_bq_source_table(execution, config.source)

    _ensure_dest_table(execution, config.destination)
    bq_session = prepare_bq_storage_session(table_ref, config.source)

    progress_events, progress_events_reader = config.executor_factory.create_queue()

    execution.transfer = progress = TransferProgress(bq_session, progress_events_reader)
    progress.start()

    processing_limiter = StreamsLimiter(config, progress)

    stream_processor = StreamProcessor(bq_session, handler_factory, progress_events)
    with config.executor_factory.create(stream_processor) as executor:
        for bq_stream, _ in zip(bq_session.streams, processing_limiter, strict=False):
            executor.start(BqReadStream(bq_stream))


def start(
    config: dynamo_config.DynamoTransfer,
    handler_factory: Callable[[BqStreamProgressReporter], HandlerManager[BqRow]] | None = None,
) -> Execution:
    return Execution.start(run, config, handler_factory or DefaultHandlerFactory(config.destination))


# An instance is created in each worker process, separately
class DefaultHandlerFactory:
    def __init__(self, dest_config: dynamo_config.Destination):
        self._config = dest_config
        self._client_lock = threading.Lock()
        self._boto_client: CoreDynamoDBClient | None = None

    def __getstate__(self):
        state = self.__dict__.copy()
        state["_client_lock"] = None
        state["_boto_client"] = None
        return state

    def __setstate__(self, state):
        self.__dict__.update(state)
        self._client_lock = threading.Lock()
        self._boto_client = None

    def __call__(self, progress: BqStreamProgressReporter) -> HandlerManager[BqRow]:
        with self._client_lock:  # To create it only once, for all the parallel streams in this process
            if self._boto_client is None:
                self._boto_client = create_boto_client()
        assert self._boto_client

        dynamo_client = DynamoClient(self._boto_client, progress)

        @flow.handler_manager
        def write_rows():
            # TODO WriteFailed & WriteSuccess events...
            def _write(payload: Collection[Row] | Row) -> None:
                items = cast(Collection[Row], [payload] if isinstance(payload, Mapping) else payload)
                requests = [{"PutRequest": {"Item": item}} for item in items]
                dynamo_client.write_batch(self._config.table_arn, requests)

            yield _write

        # TODO Handle errors (wrapper)
        return flow.map(to_dynamo) >> flow.buffer(self._config.put_max_batch_size) >> write_rows()


@click.command()
@click.option("--interactive/--non-interactive", default=sys.stdout.isatty())
# TODO Support environment variable for it, like BUNRYU_INPUTS="key1=value1,key2=value2", see
# https://click.palletsprojects.com/en/stable/options/#multiple-options-from-environment-values
@click.option("--set", multiple=True)  # Like in Helm, --set key=value
@click.argument("transfer_config_path", type=click.Path(exists=True, dir_okay=False))
# TODO Accept multiple paths and merge them (like values.yaml + values_prod.yaml in Helm)
def cli(interactive: bool, inputs: Collection[str], transfer_config_path: Path | str):
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("botocore.credentials").setLevel(logging.WARNING)

    transfer_config = dynamo_config.read_transfer_config(transfer_config_path, inputs)

    # FIXME Just load the type... Or simply pass it as a string? No, load it here, to avoid import issues in workers
    # handler_factory = handler_factory or DefaultHandlerFactory(transfer_config.destination)
    handler_factory = DefaultHandlerFactory(transfer_config.destination)

    progress_monitor = RichProgressMonitor() if interactive else LoggingProgressMonitor(logger)

    with Execution.start(run, transfer_config, handler_factory) as execution:
        progress_monitor.observe(execution)


if __name__ == "__main__":
    cli()
