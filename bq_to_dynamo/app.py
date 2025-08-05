from __future__ import annotations

import dataclasses as dc
import logging
import multiprocessing as mp
import time
from abc import ABC
from collections import deque
from collections.abc import Callable, Collection, Mapping, Sequence
from contextlib import AbstractContextManager
from threading import Thread, Event
from typing import TYPE_CHECKING, Literal, Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from google.cloud import bigquery
from google.cloud.bigquery_storage_v1 import BigQueryReadClient
from google.cloud.bigquery_storage_v1.reader import ReadRowsStream
from google.cloud.bigquery_storage_v1.types import DataFormat
from google.cloud.bigquery_storage_v1.types import ReadSession
from tenacity import wait_exponential_jitter, stop_after_delay, retry_if_exception, Retrying

from .transfer_config import Destination, Source, Transfer, resolve_transform_fn
from .utils import WorkerThread, any_threads_alive

if TYPE_CHECKING:
    from mypy_boto3_dynamodb import DynamoDBClient as CoreDynamoDBClient

logger = logging.getLogger("bq_to_dynamo")

PROGRESS_SPAN_DURATION = 60  # Seconds, how often to recreate a new progress span
PROGRESS_SPAN_HISTORY_SIZE = 3  # Number of last spans to keep in memory

BQ_READERS_MAX_SIZE = 10  # Max number of BigQuery reader threads to run in parallel

WORKER_POOL_STABILISATION_WINDOW = PROGRESS_SPAN_DURATION / 2  # Seconds, to wait before adding more DynamoDB writers

RETRY_STOP_AFTER = 3 * PROGRESS_SPAN_DURATION  # Seconds
RETRY_WAIT_INIT = 3  # Seconds, initial wait time for retrying a throttling error
RETRY_WAIT_MAX = PROGRESS_SPAN_DURATION / 2  # Seconds, max wait time for retrying a throttling error

THROTTLING_ERRORS = [
    "ProvisionedThroughputExceededException",
    "ThrottlingException",
    "RequestLimitExceeded",
    "InternalServerError",
]

AWS_CONNECTION_PARAMS = Config(
    # As we create a new client for each worker, it doesn't matter
    # max_pool_connections=WRITER_POOL_MAX_SIZE,
    retries={  # type: ignore
        "max_attempts": 0,  # We will retry manually, with exponential backoff
        "mode": "standard"
    }
)

BqRow = Mapping[str, Any]


def can_scale_up(progress: TransferProgress) -> bool:
    if any(w.state == "WAITING" for w in progress.writers):
        return False  # Throttling is happening, wait
    if progress.failure_rate > 0.1:
        return False  # More than 10% of rows were not processed (throttled), wait
    return True


# Open a new session every time (when a worker starts), to avoid ExpiredTokenException error
def create_aws_session() -> boto3.session.Session:
    return boto3.session.Session()


# BQ client is thread-safe, see https://github.com/googleapis/python-bigquery/pull/132/files
def create_bq_client(project: str) -> bigquery.Client:
    return bigquery.Client(project=project)


def create_bq_storage_client() -> BigQueryReadClient:
    return BigQueryReadClient()


@dc.dataclass(slots=True)
class TransferProgressSpan:
    """A span of progress (like 1s window)."""
    started_at: float = dc.field(default_factory=time.monotonic)
    rows_written: int = 0
    rows_processed: int = 0  # Rows were sent (not necessarily written) to DynamoDB
    throttled_writes: int = 0


@dc.dataclass()
class TransferProgress:
    total_rows: int  # Total rows in the source table / query results
    writers: list[WriterTransferProgress]
    _last_spans: deque[TransferProgressSpan]  # Last progress spans, to calculate speed and other metrics (newest first)
    _progress_events: "mp.SimpleQueue[WriterEvent]"

    def __init__(self):
        self.total_rows = 0
        self.writers = []
        self._last_spans = deque(maxlen=PROGRESS_SPAN_HISTORY_SIZE)
        self._last_spans.append(TransferProgressSpan())
        self._progress_events = mp.SimpleQueue()

    def add_writer_progress(self) -> WriterTransferProgress:
        writer_index = len(self.writers)
        writer_progress = WriterTransferProgress(writer_index, self._progress_events, self)
        self.writers.append(writer_progress)
        return writer_progress

    def _run_progress_observer(self):
        while True:
            state = self._progress_events.get()
            worker_progress = self.writers[state.writer_index]
            worker_progress.handle(state)

    def _run(self):
        while True:
            time.sleep(PROGRESS_SPAN_DURATION)
            self._last_spans.appendleft(TransferProgressSpan())

    def start(self):
        queue_thread = Thread(target=self._run_progress_observer, daemon=True, name="writers_progress_observer")
        queue_thread.start()
        main_thread = Thread(target=self._run, daemon=True, name="transfer_progress_monitor")
        main_thread.start()

    @property
    def current(self) -> TransferProgressSpan:
        return self._last_spans[0]

    @property
    def rows_written(self) -> int:
        return sum(w.rows_written for w in self.writers)

    @property
    def failure_rate(self) -> float:
        """Failure rate of the last spans, as a percentage of unprocessed rows."""
        rows_written = 0
        rows_processed = 0
        for span in self._last_spans:
            rows_written += span.rows_written
            rows_processed += span.rows_processed
        if rows_processed == 0:
            return 0.0
        return 1.0 - (rows_written / rows_processed)

    @property
    def speed(self) -> float:  # Transfer speed, rows/sec.
        started_at = 0
        rows_written = 0
        for span in self._last_spans:  # From newest to oldest
            started_at = span.started_at
            rows_written += span.rows_written
        return rows_written / (time.monotonic() - started_at)


@dc.dataclass(slots=True, unsafe_hash=True)
class WriterEvent(ABC):
    writer_index: int


@dc.dataclass(slots=True, unsafe_hash=True)
class WriteFailed(WriterEvent):
    pass


@dc.dataclass(slots=True, unsafe_hash=True)
class WriteSucceeded(WriterEvent):
    rows_written: int
    rows_processed: int


@dc.dataclass(slots=True, unsafe_hash=True)
class WriterRunning(WriterEvent):
    pass


@dc.dataclass(slots=True)
class WriterTransferProgress:
    """Progress of a single consumer thread."""
    writer_index: int
    _progress_events: "mp.SimpleQueue[WriterEvent]"
    total: TransferProgress
    started_at: float = dc.field(default_factory=time.monotonic)
    rows_written: int = 0
    rows_processed: int = 0  # Rows were sent (not necessarily written) to DynamoDB
    # rows_unprocessed: int = 0  # Rows (in a batch) that were not written (e.g. due to throttling)
    throttled_writes: int = 0
    state: Literal["RUNNING", "WAITING"] = "RUNNING"  # State of the consumer thread

    def handle(self, state: WriterEvent):
        match state:
            case WriteFailed():
                self.state = "WAITING"
                self.throttled_writes += 1
                self.total.current.throttled_writes += 1
            case WriteSucceeded(_, rows_written, rows_processed):
                self.rows_written += rows_written
                self.rows_processed += rows_processed
                current_span = self.total.current
                current_span.rows_written += rows_written
                current_span.rows_processed += rows_processed
            case WriterRunning():
                self.state = "RUNNING"

    def report_throttled(self):
        self._progress_events.put(WriteFailed(self.writer_index))

    def report_running(self):
        self._progress_events.put(WriterRunning(self.writer_index))

    def report_written(self, num_items: int, num_unprocessed_items: int):
        assert num_items > num_unprocessed_items, "Whole batch was not processed"
        self._progress_events.put(WriteSucceeded(
            self.writer_index,
            rows_written=num_items - num_unprocessed_items,
            rows_processed=num_items
        ))


class UnprocessedItemsError(Exception):
    pass


class DynamoDbClient:
    def __init__(self, progress: WriterTransferProgress):
        self.progress = progress
        self.retryer = self._create_retry_policy()
        # We can refresh the client later, like every time N minutes, to avoid ExpiredTokenException
        self._client: "CoreDynamoDBClient" = create_aws_session().client("dynamodb", config=AWS_CONNECTION_PARAMS)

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
        self.progress.report_throttled()
        time.sleep(seconds)
        self.progress.report_running()

    def _batch_write_item(self, table_arn: str, items: list) -> list:
        response = self._client.batch_write_item(
            RequestItems={  # type: ignore
                table_arn: items
            }
        )
        table_unprocessed_items = []
        if unprocessed_items := response.get("UnprocessedItems"):
            table_unprocessed_items = list(unprocessed_items.values())[0]
        self.progress.report_written(len(items), len(table_unprocessed_items))
        return table_unprocessed_items

    def batch_write_item(self, table_arn: str, items: list) -> None:
        payload = items
        for attempt in self.retryer:
            with attempt:
                if unprocessed := self._batch_write_item(table_arn, payload):
                    payload = unprocessed  # Retry with unprocessed items only
                    raise UnprocessedItemsError()


# See boto3.dynamodb.table.BatchWriter for reference
class BatchWriter(AbstractContextManager):
    def __init__(self, config: Destination, progress: WriterTransferProgress):
        self.config = config
        self.dynamo_client = DynamoDbClient(progress)
        self._items = []

    def __exit__(self, exc_type, _, __):
        if not exc_type:
            while self._items:
                self._flush()

    def put(self, row: dict):
        item = {'PutRequest': {'Item': row}}
        self._items.append(item)
        if len(self._items) >= self.config.put_batch_max_size:
            self._flush()

    def _flush(self):
        items = self._items
        self._items = []
        if not items:
            return  # Nothing to flush
        self.dynamo_client.batch_write_item(self.config.table_arn, items)


def prepare_bq_source(config: Source) -> bigquery.Table:
    bq_client = create_bq_client(config.project)
    if config.query:
        query_job = bq_client.query(config.query)  # Create a query job
        query_job.result()  # Wait for the query to complete

        # Get the destination table for the query results.
        #
        # All queries write to a destination table. If a destination table is not
        # specified, the BigQuery populates it with a reference to a temporary
        # anonymous table after the query completes.
        table_ref = query_job.destination
        if not table_ref:
            raise RuntimeError("No destination table available")
    else:
        table_ref = config.table_ref

    source_table = bq_client.get_table(table_ref)
    return source_table


class WorkerPool:
    @classmethod
    def create(cls, config: Transfer, progress: TransferProgress) -> WorkerPool:
        source_table = prepare_bq_source(config.source)

        # Fetch the last "feature_timestamp" from the source table
        bq_client = create_bq_client(config.source.project)
        results = bq_client.query(
            f"SELECT feature_timestamp, COUNT(*) AS num_rows "
            f"FROM `{source_table.dataset_id}.{source_table.table_id}` "
            f"GROUP BY feature_timestamp ORDER BY 1 DESC "
            f"LIMIT 3"
        ).result()
        last_feature_timestamp = None
        for row in results:
            last_feature_timestamp = row.feature_timestamp
            progress.total_rows = row.num_rows
            break
        assert last_feature_timestamp

        client = create_bq_storage_client()
        read_req = ReadSession()
        read_req.table = source_table.path.lstrip('/')
        read_req.data_format = DataFormat.AVRO
        read_req.read_options.row_restriction = f'feature_timestamp = "{last_feature_timestamp}"'
        session = client.create_read_session(
            parent=f"projects/{source_table.project}",
            read_session=read_req,
            max_stream_count=config.max_read_streams,
        )

        # We got it from the query above already
        # progress.total_rows = session.estimated_row_count

        return cls(session, config, progress)

    def __init__(self,
                 bq_session: ReadSession,
                 config: Transfer, progress: TransferProgress):
        self._bq_session = bq_session
        self._read_streams: Sequence[str] = [stream.name for stream in bq_session.streams]
        self._config = config
        self._progress = progress

        assert config.max_read_streams % config.worker_writers == 0
        self._max_size = config.max_read_streams // config.worker_writers
        self._workers: list[mp.Process] = []

    def __len__(self):
        return len(self._workers)

    def is_any_alive(self) -> bool:
        return any(worker.is_alive() for worker in self._workers)

    def start(self):
        t = Thread(target=self._run_controller, daemon=True, name="worker_pool_controller")
        t.start()

    def _start_next_worker(self) -> None:
        wp_index = len(self._workers)
        num_writers = self._config.worker_writers
        logger.debug(f"Adding new worker process...")
        worker = Worker(self._config, self._progress,
                        self._bq_session, self._read_streams[wp_index * num_writers:(wp_index + 1) * num_writers])
        wp = mp.Process(target=worker.run, name="worker")
        wp.start()
        self._workers.append(wp)

    def _run_controller(self):
        self._start_next_worker()
        while len(self._workers) < self._max_size:
            time.sleep(WORKER_POOL_STABILISATION_WINDOW)
            while True:
                if can_scale_up(self._progress):
                    self._start_next_worker()
                    break
                time.sleep(1)
        logger.debug(f"Worker pool is full, {len(self._workers)} workers started")


class Worker:
    def __init__(self, config: Transfer, progress: TransferProgress,
                 bq_session, read_streams: Collection[str]):
        self._config = config
        self._bq_session = bq_session
        self._read_streams = read_streams
        self._progress_of = [progress.add_writer_progress() for _ in read_streams]

    def _process_stream(self,
                        stream_reader: BqStreamReader, progress: WriterTransferProgress,
                        shutting_down: Event):
        with BatchWriter(self._config.destination, progress) as writer:
            for row in stream_reader.read_rows():
                writer.put(row)
                if shutting_down.is_set():
                    break

    def run(self):
        shutting_down = Event()
        transformers = resolve_transform_fn(self._config)
        bq_storage_client = create_bq_storage_client()
        readers = [
            BqStreamReader(bq_storage_client, self._bq_session, stream_name, transformers)
            for stream_name in self._read_streams
        ]
        worker_threads = [
            WorkerThread("writer", target=self._process_stream, args=(reader, progress, shutting_down))
            for reader, progress in zip(readers, self._progress_of)
        ]
        try:
            for wt in worker_threads:
                wt.start()
            while any_threads_alive(worker_threads):
                time.sleep(1.0)
        except KeyboardInterrupt:
            pass  # Aborted, shutting down gracefully
        finally:
            shutting_down.set()


@dc.dataclass(frozen=True, slots=True)
class BqStreamReader:
    bq_storage_client: BigQueryReadClient
    read_session: ReadSession
    read_stream_name: str
    transformers: list[Callable[[dict], dict]]

    def _transform(self, row) -> dict:
        for transformer in self.transformers:
            row = transformer(row)
        return row

    def read_rows(self):
        read_rows_stream = self.bq_storage_client.read_rows(self.read_stream_name)
        # fastavro returns EOFError instead of StopIterationError starting v1.8.4,
        # see https://github.com/googleapis/python-bigquery-storage/pull/687
        try:
            for row in read_rows_stream.rows(self.read_session):
                yield self._transform(row)
        except EOFError:
            pass
