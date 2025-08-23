from __future__ import annotations

import dataclasses as dc
import logging
import math
import os
import signal
import threading
import time
from abc import ABC
from collections import deque
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from concurrent.futures import Future
from contextlib import AbstractContextManager, contextmanager
from functools import cached_property
from typing import Any, Literal, cast

from google.cloud import bigquery as bq
from google.cloud.bigquery_storage_v1 import BigQueryReadClient
from google.cloud.bigquery_storage_v1 import types as bq_storage

from . import config
from .concurrent._base import SendChannel
from .flow import HandlerManager
from .utils import EventView, QueueReader, QueueWriter

logger = logging.getLogger("bunryu")

WAIT_DEFAULT_DURATION = 1  # Seconds, when waiting for progress during execution

PROGRESS_SPAN_LENGTH = 30  # Number of snapshots
PROGRESS_SPANS_TO_KEEP = 3  # Number of the most recent spans to keep in memory
PROGRESS_SNAPSHOT_INTERVAL = 1  # Fixed to 1s
PROGRESS_SNAPSHOTS_TO_KEEP = PROGRESS_SPAN_LENGTH * PROGRESS_SNAPSHOT_INTERVAL * PROGRESS_SPANS_TO_KEEP

type BqRow = Mapping[str, Any]


# Just monkey-patch it if a custom client config is needed
def create_bq_client(project: str) -> bq.Client:
    # Client is thread-safe, see https://github.com/googleapis/python-bigquery/pull/132/files
    return bq.Client(project=project)


# Just monkey-patch it if a custom client config is needed
def create_bq_storage_client() -> BigQueryReadClient:
    # Client is thread-safe, see https://cloud.google.com/python/docs/reference/bigquerystorage/latest/multiprocessing
    return BigQueryReadClient()


class BqReadClientFactory:
    def __init__(self):
        self._lock = threading.Lock()
        self._client: BigQueryReadClient | None = None
        self._pid: int | None = None

    def _create_client(self) -> None:
        with self._lock:
            if self._client is not None:
                return
            self._client = BigQueryReadClient()
            self._pid = os.getpid()

    @contextmanager
    def __call__(self):
        if self._client is None:
            self._create_client()
        assert self._client
        assert os.getpid() == self._pid, f"{self.__class__.__name__} is already initialized (in another process)"
        yield self._client


class ExecutionExit(Exception):  # Like builtin GeneratorExit
    pass


@dc.dataclass(slots=True)
class Execution:
    source: bq.QueryJob | None
    """Prepare source table (from a query) step progress."""
    transfer: TransferProgress | None
    """Transfer step progress."""

    state_message: str
    # Note: event is replaced with a new one on each change, following Trio/AnyIO approach
    state_changed: EventView

    cancelled: EventView
    _cancellation_handlers: list[Callable[[], None]]

    _source: Future[None]

    @classmethod
    def start(cls, target: Callable[..., None], /, *args, **kwargs) -> Execution:
        def run_target():
            exec_source.set_running_or_notify_cancel()
            try:
                exec_source.set_result(target(execution, *args, **kwargs))
            except ExecutionExit:
                exec_source.set_result(None)  # Graceful shutdown
            except Exception as e:  # noqa: BLE001
                exec_source.set_exception(e)

        def handle_shutdown(signal_code, _):
            execution.cancel()

        signal.signal(signal.SIGINT, handle_shutdown)
        signal.signal(signal.SIGTERM, handle_shutdown)

        exec_source = Future()
        execution = Execution(exec_source)
        exec_thread = threading.Thread(target=run_target)
        exec_thread.start()

        return execution

    def __init__(self, exec_source: Future[None]):
        self.source = None
        self.transfer = None
        self.state_message = "Not started"
        self.state_changed = threading.Event()
        self.cancelled = threading.Event()
        self._cancellation_handlers = []
        self._source = exec_source

    @property
    def is_completed(self) -> bool:
        return self._source.done()

    @property
    def is_cancelled(self) -> bool:
        return self.cancelled.is_set()

    def wait(self, duration: float = WAIT_DEFAULT_DURATION, /) -> None:
        self.cancelled.wait(timeout=duration)
        self.raise_if_cancelled()

    def change_state(self, message: str) -> None:
        if self.state_message == message:
            return
        current_change_event = cast(threading.Event, self.state_changed)
        self.state_message = message
        self.state_changed = threading.Event()
        current_change_event.set()

    def raise_if_cancelled(self) -> None:
        if self.is_cancelled:
            raise ExecutionExit("Execution was cancelled")

    def result(self, timeout: float | None = None) -> None:
        return self._source.result(timeout=timeout)

    def cancel(self) -> None:
        cast(threading.Event, self.cancelled).set()
        for handler in self._cancellation_handlers:
            handler()

    def register_cancellation_handler(self, handler: Callable[[], None]) -> None:
        self._cancellation_handlers.append(handler)


def prepare_bq_source_table(execution: Execution, source_config: config.Source, /) -> bq.TableReference:
    if isinstance(source_config, config.QuerySource):
        execution.change_state("Preparing source table from the query...")
        bq_client = create_bq_client(source_config.project)
        execution.source = query_job = bq_client.query(source_config.query)

        while not query_job.done():
            execution.wait()  # To respect the cancellation

        # Get the destination table for the query results.
        #
        # All queries write to a destination table. If a destination table is not specified, BigQuery populates it
        # with a reference to a temporary table after the query completes.
        table_ref = query_job.destination
        assert table_ref
        return table_ref
    else:
        return source_config.table_ref


def prepare_bq_storage_session(
    source_table: bq.TableReference, source_config: config.Source, /
) -> bq_storage.ReadSession:
    bq_storage_client = create_bq_storage_client()
    bq_read_req = bq_storage.ReadSession()
    bq_read_req.table = source_table.to_bqstorage()
    bq_read_req.data_format = bq_storage.DataFormat.AVRO
    bq_read_req.read_options.selected_fields = list(source_config.select_columns)
    bq_session = bq_storage_client.create_read_session(
        parent=source_config.project,
        read_session=bq_read_req,
        max_stream_count=source_config.max_read_streams,
    )
    return bq_session


@dc.dataclass(slots=True, kw_only=True)
class TransferProgressSnapshot:
    """A snapshot of transfer progress at a given moment (usually taken every 1s)."""

    rows_written: int
    rows_failed: int
    rows_processed: int
    streams_by_state: Mapping[StreamState, int]


@dc.dataclass(slots=True)
class TransferProgressSpan:
    """A span of progress (like 1s window)."""

    started_at: float = dc.field(default_factory=time.monotonic)
    # rows_written: int = 0
    # rows_failed: int = 0
    rows_processed: int = 0  # Some rows can be filtered out, some cannot be written (due to size limits, etc.)
    # rows_skipped = rows_processed - (rows_written + rows_failed)
    # writes_throttled: int = 0
    # writes_failed: int = 0
    # writes_successful: int = 0


StreamState = Literal["SCHEDULED", "PROCESSING", "PAUSED", "COMPLETED"]


@dc.dataclass(slots=True)
class StreamProgress:
    """Progress on a single BigQuery table read stream."""

    bq_stream: BqReadStream
    state: StreamState = "SCHEDULED"
    worker_process_id: int | None = None
    started_at: float = 0.0
    completed_at: float = math.inf
    rows_written: int = 0
    rows_failed: int = 0
    rows_processed: int = 0  # Some rows can be filtered out, some cannot be written (due to size limits, etc.)
    # rows_skipped = rows_processed - (rows_written + rows_failed)
    # writes_throttled: int = 0
    # writes_successful: int = 0

    @property
    def is_active(self) -> bool:
        return self.state in ("PROCESSING", "PAUSED")

    @property
    def processing_duration(self) -> float:
        return self.completed_at - self.started_at


@dc.dataclass(slots=True)
class TransferProgressErrors:
    errors: Collection[tuple[float, str, str]]
    _errors: deque[tuple[float, str, str]]

    def __init__(self):
        self.errors = self._errors = deque()

    def add(self, error_type: str, message: str) -> None:
        self._errors.appendleft((time.monotonic(), error_type, message))

    def group_by_type(self) -> Mapping[str, tuple[int, float, str]]:
        """Group errors by type, returns (occurrences, last occurred timestamp, message) for each type."""
        grouped: dict[str, tuple[int, float, str]] = {}
        for timestamp, error_type, message in self.errors:
            if error_type not in grouped:
                grouped[error_type] = (1, timestamp, message)
            else:
                occurrences, last_timestamp, _ = grouped[error_type]
                grouped[error_type] = (occurrences + 1, max(last_timestamp, timestamp), message)
        return grouped


@dc.dataclass(slots=True)
class TransferProgress:
    total_rows: int
    """Total rows in the source table / query results table."""

    _streams: Mapping[BqReadStream, StreamProgress]
    streams: Sequence[StreamProgress]  # For faster aggregation

    errors: TransferProgressErrors

    snapshots: deque[TransferProgressSnapshot]

    _progress_events: QueueReader[StreamProgressEvent]
    _last_spans: deque[TransferProgressSpan]
    """Last progress spans, to calculate speed and other metrics (newest first)."""

    def __init__(self, bq_session: bq_storage.ReadSession, events_reader: QueueReader[StreamProgressEvent], /):
        self.total_rows = bq_session.estimated_row_count
        self._streams = {rs: StreamProgress(rs) for rs in (BqReadStream(s) for s in bq_session.streams)}
        self.streams = tuple(self._streams.values())
        self.errors = TransferProgressErrors()
        self.snapshots = deque(maxlen=PROGRESS_SNAPSHOTS_TO_KEEP)
        self._progress_events = events_reader
        self._last_spans = deque(maxlen=PROGRESS_SPANS_TO_KEEP)
        self._last_spans.appendleft(TransferProgressSpan())

    def _run_progress_observer(self):
        while True:
            state = self._progress_events.get()
            stream_progress = self._streams[state.bq_stream]
            current_span = self.current_span
            match state:
                case ProcessingStarted(_, worker_process_id):
                    stream_progress.state = "PROCESSING"
                    stream_progress.worker_process_id = worker_process_id
                    stream_progress.started_at = time.monotonic()
                case RowsProcessed(_, num_rows):
                    stream_progress.rows_processed += num_rows
                    current_span.rows_processed += num_rows
                case WriteSucceeded(_, num_rows):
                    stream_progress.rows_written += num_rows
                case WriteFailed(_, num_rows, error_type, error_message):
                    stream_progress.rows_failed += num_rows
                    self.errors.add(error_type, error_message)
                case ProcessingPaused():
                    stream_progress.state = "PAUSED"
                case ProcessingResumed():
                    stream_progress.state = "PROCESSING"
                case ProcessingCompleted():
                    stream_progress.state = "COMPLETED"
                    stream_progress.completed_at = time.monotonic()
                case ProcessingFailed(_, error_type, error_message):
                    stream_progress.state = "COMPLETED"
                    stream_progress.completed_at = time.monotonic()
                    self.errors.add(error_type, error_message)
                case _:
                    logger.error(f"Unknown progress event type: {type(state).__name__}, ignore")

    def _run(self):
        snapshots_left = PROGRESS_SPAN_LENGTH
        while True:
            time.sleep(PROGRESS_SNAPSHOT_INTERVAL)
            snapshot = TransferProgressSnapshot(
                rows_written=self.rows_written,
                rows_failed=self.rows_failed,
                rows_processed=self.rows_processed,
                streams_by_state={
                    stream.state: sum(1 for s in self.streams if s.state == stream.state) for stream in self.streams
                },
            )
            self.snapshots.appendleft(snapshot)
            if snapshots_left <= 0:
                snapshots_left = PROGRESS_SPAN_LENGTH
                self._last_spans.appendleft(TransferProgressSpan())

    def start(self):
        queue_thread = threading.Thread(target=self._run_progress_observer, daemon=True)
        queue_thread.start()
        main_thread = threading.Thread(target=self._run, daemon=True)
        main_thread.start()

    @property
    def current_span(self) -> TransferProgressSpan:
        return self._last_spans[0]

    @property
    def rows_written(self) -> int:
        return sum(s.rows_written for s in self.streams)

    @property
    def rows_failed(self) -> int:
        return sum(s.rows_failed for s in self.streams)

    @property
    def rows_processed(self) -> int:
        return sum(s.rows_processed for s in self.streams)

    @property
    def speed(self) -> float:  # Transfer speed, rows/sec.
        started_at = 0
        rows_processed = 0
        for span in self._last_spans:  # From newest to oldest
            started_at = span.started_at
            rows_processed += span.rows_processed
        return rows_processed / (time.monotonic() - started_at)


@dc.dataclass(slots=True, unsafe_hash=True)
class StreamProgressEvent(ABC):
    bq_stream: BqReadStream


@dc.dataclass(slots=True, unsafe_hash=True)
class ProcessingStarted(StreamProgressEvent):
    worker_process_id: int = dc.field(default_factory=os.getpid)


@dc.dataclass(slots=True, unsafe_hash=True)
class RowsProcessed(StreamProgressEvent):  # RowsRead?..
    num_rows: int


@dc.dataclass(slots=True, unsafe_hash=True)
class WriteSucceeded(StreamProgressEvent):
    num_rows: int


@dc.dataclass(slots=True, unsafe_hash=True)
class WriteFailed(StreamProgressEvent):
    num_rows: int
    error_type: str  # Exception type (e.g. "BatchValidationError"), error code (e.g. "TOO_MANY_ROWS"), etc.
    error_message: str


@dc.dataclass(slots=True, unsafe_hash=True)
class ProcessingPaused(StreamProgressEvent):
    pass


@dc.dataclass(slots=True, unsafe_hash=True)
class ProcessingResumed(StreamProgressEvent):
    pass


@dc.dataclass(slots=True, unsafe_hash=True)
class ProcessingCompleted(StreamProgressEvent):
    pass


@dc.dataclass(slots=True, unsafe_hash=True)
class ProcessingFailed(StreamProgressEvent):
    error_type: str  # Error code or Exception type, e.g. "TypeError"
    error_message: str

    @classmethod
    def from_exception(cls, bq_stream: BqReadStream, error: Exception) -> ProcessingFailed:
        # TODO https://docs.python.org/3/library/traceback.html#traceback.format_exception_only
        return cls(bq_stream, type(error).__name__, str(error))


@dc.dataclass(frozen=True, slots=True)
class StreamProgressReporter:
    bq_stream: BqReadStream
    _progress_events: QueueWriter[StreamProgressEvent]
    _exc_formatter: Callable[[Exception], tuple[str, str]]

    def report_paused(self) -> None:
        self._progress_events.put(ProcessingPaused(self.bq_stream))

    def report_resumed(self) -> None:
        self._progress_events.put(ProcessingResumed(self.bq_stream))

    # Processed != written rows (we can filter out some rows)
    def report_written(self, num_rows: int) -> None:
        self._progress_events.put(WriteSucceeded(self.bq_stream, num_rows))

    def report_error(self, num_rows: int, error: Exception) -> None:
        error_type, error_message = self._exc_formatter(error)
        self._progress_events.put(WriteFailed(self.bq_stream, num_rows, error_type, error_message))


type HandlerFactory = Callable[[StreamProgressReporter], HandlerManager[BqRow]]


class StreamProcessor:
    def __init__(
        self,
        bq_session: bq_storage.ReadSession,
        handler_factory: Callable[[StreamProgressReporter], HandlerManager[BqRow]],
        progress_events: SendChannel[StreamProgressEvent],
    ) -> None:
        self.bq_session = bq_session
        self.handler_factory = handler_factory
        self.progress_events = progress_events

    @cached_property
    def _bq_storage_client_factory(self) -> BqReadClientFactory:
        return BqReadClientFactory()

    @contextmanager
    def _process(self, bq_stream: BqReadStream, /):
        try:
            self.progress_events.put(ProcessingStarted(bq_stream))
            yield
            self.progress_events.put(ProcessingCompleted(bq_stream))
        except Exception as e:
            self.progress_events.put(ProcessingFailed.from_exception(bq_stream, e))
            raise

    def __call__(self, bq_stream: BqReadStream, /) -> None:
        with self._process(bq_stream), self._bq_storage_client_factory() as bq_storage_client:
            progress_reporter = StreamProgressReporter(bq_stream, self.progress_events, self.exc_formatter)
            with self.handler_factory(progress_reporter) as h:
                rows_processed = 0
                for row in bq_stream.read_rows(bq_storage_client, self.bq_session):
                    h(row)
                    rows_processed += 1
                    if rows_processed % 10 == 0:  # To avoid too many events
                        self.progress_events.put(RowsProcessed(bq_stream, rows_processed))
                        rows_processed = 0
                    if self.shutting_down.is_set():
                        break


@dc.dataclass(frozen=True, slots=True)
class BqReadStream:
    """Typed BigQuery read stream (name), to avoid primitive obsession and safely pass it over the wire."""

    name: str

    def __init__(self, source: bq_storage.ReadStream | str):
        object.__setattr__(self, "name", source.name if isinstance(source, bq_storage.ReadStream) else source)

    def __str__(self) -> str:
        return self.name

    # https://github.com/googleapis/python-bigquery-storage/blob/main/samples/quickstart/quickstart.py
    def read_rows(self, bq_storage_client: BigQueryReadClient, session: bq_storage.ReadSession) -> Iterable[BqRow]:
        read_rows_stream = bq_storage_client.read_rows(self.name)
        # fastavro returns EOFError instead of StopIterationError starting v1.8.4, see
        # https://github.com/googleapis/python-bigquery-storage/pull/687
        try:
            yield from read_rows_stream.rows(session)
        except EOFError:
            pass
