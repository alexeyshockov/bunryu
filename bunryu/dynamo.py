from __future__ import annotations

import datetime
import itertools
import logging
import os
import statistics
import sys
import threading
import time
from collections.abc import Callable, Mapping, Collection, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import boto3
import rich_click as click
from boto3.dynamodb.types import TypeSerializer
from botocore.config import Config
from botocore.exceptions import ClientError
from google.cloud import bigquery as bq
from google.cloud.bigquery_storage_v1 import types as bq_storage
from tenacity import wait_exponential_jitter, stop_after_delay, retry_if_exception, Retrying

from . import dynamo_config
from . import flow
from .app import PROGRESS_SPAN_LENGTH, TransferProgress, BqRow, StreamProgressReporter, create_bq_storage_client, \
    Execution, StreamProcessor, BqReadStream, WAIT_DEFAULT_DURATION, prepare_bq_source_table
from .flow import HandlerManager
from .progress_monitor import RichProgressMonitor, LoggingProgressMonitor

if TYPE_CHECKING:
    from mypy_boto3_dynamodb import DynamoDBClient as CoreDynamoDBClient

type Row = Mapping[str, Any]

CHECK_INTERVAL = WAIT_DEFAULT_DURATION  # Seconds, how often to check the progress, to proceed with the next stream

RETRY_STOP_AFTER = 3 * PROGRESS_SPAN_LENGTH  # Seconds
RETRY_WAIT_INIT = 3  # Seconds, initial wait time for retrying a throttling error
RETRY_WAIT_MAX = PROGRESS_SPAN_LENGTH / 2  # Seconds, max wait time for retrying a throttling error

THROTTLING_ERRORS = [
    "ProvisionedThroughputExceededException",
    "ThrottlingException",
    "RequestLimitExceeded",
    "InternalServerError",
]

AWS_CONNECTION_PARAMS = Config(
    retries={  # type: ignore
        "max_attempts": 0,  # We will retry manually, with exponential backoff
        "mode": "standard"
    }
)

_serializer = TypeSerializer()

logger = logging.getLogger("bunryu.dynamo")


# Just monkey-patch it if a custom client config is needed
def create_boto_client() -> "CoreDynamoDBClient":
    # Boto3 clients are thread-safe (but sessions are not!), see:
    # https://boto3.amazonaws.com/v1/documentation/api/latest/guide/clients.html#multithreading-or-multiprocessing-with-clients
    return boto3.client("dynamodb", config=AWS_CONNECTION_PARAMS)


def _get_dynamo_error_code(e: ClientError) -> str | None:
    if isinstance(e, ClientError):
        return e.response["Error"]["Code"]  # type: ignore
    return None


class DynamoClientFactory:
    def __init__(self):
        self._lock = threading.Lock()
        self._boto_client: "CoreDynamoDBClient | None" = None
        self._pid: int | None = None

    def _create_boto_client(self) -> None:
        with self._lock:
            if self._boto_client is not None:
                return
            self._boto_client = create_boto_client()
            self._pid = os.getpid()

    @contextmanager
    def __call__(self, progress: StreamProgressReporter):
        if self._boto_client is None:
            self._create_boto_client()
        assert os.getpid() == self._pid, f"{self.__class__.__name__} is already initialized (in another process)"
        assert self._boto_client
        yield DynamoClient(self._boto_client, progress)


class DynamoClient:
    def __init__(self, boto_client: "CoreDynamoDBClient", progress: StreamProgressReporter):
        self.progress = progress
        self.retryer = self._create_retry_policy()
        # We can refresh the client later, like every time N minutes, to avoid ExpiredTokenException
        self._boto_client = boto_client

    def _create_retry_policy(self) -> Retrying:
        return Retrying(
            reraise=True,  # Reraise the original exception after all retries fail (instead of RetryError)
            sleep=self._wait_on_throttling,
            retry=retry_if_exception(lambda e: isinstance(e, UnprocessedItemsError) or (
                    isinstance(e, ClientError) and e.response["Error"]["Code"] in THROTTLING_ERRORS  # type: ignore
            )),
            stop=stop_after_delay(RETRY_STOP_AFTER),
            wait=wait_exponential_jitter(initial=RETRY_WAIT_INIT, max=RETRY_WAIT_MAX)
        )

    def _wait_on_throttling(self, seconds):
        self.progress.report_paused()
        time.sleep(seconds)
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


def prepare_bq_storage_session(
        source_table: bq.TableReference, /, *, gcp_project: str | None = None, max_read_streams: int | None = None
) -> bq_storage.ReadSession:
    bq_storage_client = create_bq_storage_client()
    bq_read_req = bq_storage.ReadSession()
    bq_read_req.table = source_table.to_bqstorage()
    bq_read_req.data_format = bq_storage.DataFormat.AVRO
    bq_session = bq_storage_client.create_read_session(
        parent=gcp_project or f"projects/{source_table.project}",
        read_session=bq_read_req,
        max_stream_count=max_read_streams,
    )
    return bq_session


def to_dynamo(row: BqRow) -> Row:
    return {k: _value_to_dynamo(row[k]) for k in row.keys()}


# See https://boto3.amazonaws.com/v1/documentation/api/latest/reference/customizations/dynamodb.html#valid-dynamodb-types
def _value_to_dynamo(value):
    if isinstance(value, datetime.datetime) or isinstance(value, datetime.date):
        return {"S": value.isoformat()}
    if isinstance(value, float):
        return {"N": str(value)}
    return _serializer.serialize(value)


class UnprocessedItemsError(Exception):
    pass


def _ensure_dest_table(execution: Execution, config: dynamo_config.Destination) -> None:
    def _ensure_table_status(table_status: str | None) -> None:
        if table_status is None:
            try:
                boto_resp = boto_client.describe_table(TableName=config.table_arn)
                table_status = boto_resp["Table"].get("TableStatus", "UNKNOWN")
            except ClientError as e:
                if _get_dynamo_error_code(e) == "ResourceNotFoundException":
                    match config.if_not_exists:
                        case dynamo_config.FailIfNotExists():
                            raise
                        case dynamo_config.CreateIfNotExists(params=params):
                            boto_resp = boto_client.create_table(TableName=config.table_arn, **params)
                            table_status = boto_resp["TableDescription"].get("TableStatus", "UNKNOWN")
        if table_status == "ACTIVE":
            return
        if table_status != "CREATING":
            raise RuntimeError(f"Destination table {config.table_arn} is in unexpected state: {table_status}")
        while table_status == "CREATING":
            execution.wait()
            boto_resp = boto_client.describe_table(TableName=config.table_arn)
            _ensure_table_status(boto_resp["Table"].get("TableStatus", "UNKNOWN"))

    boto_client = create_boto_client()
    return _ensure_table_status(None)


class StreamsLimiter:  # Inspired by CapacityLimiter in Trio/AnyIO
    """Decision maker for scaling up/down the number of streams currently being processed."""

    def __init__(self,
                 config: dynamo_config.DynamoTransfer, progress: TransferProgress,
                 wait_fn: Callable[[float], None], /) -> None:
        self._config = config
        self._progress = progress
        self._wait = wait_fn

    @property
    def throttling_rate(self):
        if len(self._progress.snapshots) == 0:
            return 0.0
        snapshots = itertools.islice(self._progress.snapshots, self._config.streams_stabilisation_window)
        return statistics.fmean(
            s.streams_by_state["PAUSED"] / s.streams_by_state["PROCESSING"] for s in snapshots
        )

    def __iter__(self) -> Iterator[None]:
        while True:
            active_streams = sum(1 for s in self._progress.streams if s.is_active)
            if active_streams >= self._config.streams_max_in_flight:
                self._wait(CHECK_INTERVAL)
                continue
            elif self.throttling_rate >= self._config.throttling_threshold:
                self._wait(CHECK_INTERVAL)
                continue
            yield  # Start processing the next stream
            if active_streams < self._config.streams_start:
                continue  # Start the initial number of streams immediately
            self._wait(self._config.streams_stabilisation_window)


def run(
        execution: Execution,
        config: dynamo_config.DynamoTransfer,
        handler_factory: Callable[[StreamProgressReporter], HandlerManager[BqRow]]
) -> None:
    table_ref = prepare_bq_source_table(execution, config.source)

    _ensure_dest_table(execution, config.destination)
    bq_session = prepare_bq_storage_session(table_ref)

    progress_events, progress_events_reader = config.executor_factory.create_queue()

    execution.transfer = progress = TransferProgress(bq_session, progress_events_reader)
    progress.start()

    processing_limiter = StreamsLimiter(config, progress, execution.wait)

    shutting_down = config.executor_factory.create_event()
    execution.register_cancellation_handler(shutting_down.set)
    stream_processor = StreamProcessor(bq_session, handler_factory, progress_events, shutting_down)
    with config.executor_factory(stream_processor) as executor:
        for bq_stream, _ in zip(bq_session.streams, processing_limiter):
            executor.start(BqReadStream(bq_stream))


def start(
        config: dynamo_config.DynamoTransfer,
        handler_factory: Callable[[StreamProgressReporter], HandlerManager[BqRow]] | None = None,
) -> Execution:
    return Execution.start(run, config, handler_factory or DefaultHandlerFactory(config.destination))


class DefaultHandlerFactory:
    def __init__(self, dest_config: dynamo_config.Destination):
        self.config = dest_config
        self.client_factory = DynamoClientFactory()

    def __call__(self, progress: StreamProgressReporter) -> HandlerManager[BqRow]:
        @flow.handler_manager
        def write_rows():
            # FIXME WriteFailed & WriteSuccess events
            def _write(payload: Collection[Row] | Row) -> None:
                items = cast(Collection[Row], [payload] if isinstance(payload, Mapping) else payload)
                requests = [{'PutRequest': {'Item': item}} for item in items]
                dynamo_client.write_batch(self.config.table_arn, requests)

            with self.client_factory(progress) as dynamo_client:
                yield _write

        # TODO Handle errors (wrapper)
        return (flow.map(to_dynamo)
                >> flow.buffer(self.config.put_max_batch_size)
                >> write_rows())


@click.command()
@click.option("--interactive/--non-interactive", default=sys.stdout.isatty())
@click.option('--set', multiple=True)  # Like in Helm, --set key=value
@click.argument("transfer_config_path", type=click.Path(exists=True, dir_okay=False))
# TODO Accept multiple paths and merge them (like values.yaml + values_prod.yaml in Helm)
def cli(interactive: bool, inputs: Collection[str], transfer_config_path: Path | str):
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("botocore.credentials").setLevel(logging.WARNING)

    transfer_config = dynamo_config.read_transfer_config(transfer_config_path, inputs)
    handler_factory = DefaultHandlerFactory(transfer_config.destination)

    progress_monitor = RichProgressMonitor() if interactive else LoggingProgressMonitor(logger)
    progress_monitor.observe(start(transfer_config, handler_factory))


if __name__ == "__main__":
    cli()
