from __future__ import annotations

import dataclasses as dc
import logging
import math
import os
import time
from abc import ABC
from collections import deque
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import Any, Literal, Protocol

from google.cloud import bigquery as bq
from google.cloud.bigquery_storage_v1 import BigQueryReadClient
from google.cloud.bigquery_storage_v1 import types as bq_storage

from . import concurrently, config, flow
from .concurrently import CancelScope, ReceiveChannel, SendChannel, threadtools

logger = logging.getLogger("bunryu")

WAIT_DEFAULT_DURATION = 1.0  # Seconds, when waiting for progress during execution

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


class ExecutionView(Protocol):
    @property
    def shutting_down(self) -> bool: ...


@dc.dataclass(slots=True)
class ThreadExecution:
    _shutting_down: bool = False
    _completed: bool = False

    _source_query: bq.QueryJob | None = None
    """(Step 0, optional) Source table preparation (query job progress)."""
    _progress: TransferProgress | None = None
    """(Step 1) Transfer progress."""

    @property
    def source_query(self) -> bq.QueryJob | None:
        return self._source_query

    def prepare_source(self, source_config: config.Source, /) -> bq.TableReference:
        assert not self._source_query

        if isinstance(source_config, config.TableSource):
            return source_config.table_ref

        logger.info("Preparing source table from the query...")  # Maybe execution.logger?..
        bq_client = create_bq_client(source_config.project)
        # TODO Configurable job_id_prefix
        # TODO Custom retry (cancelable)
        self._source_query = query_job = bq_client.query(source_config.query)
        concurrently.notify_all()

        concurrently.wait_for(lambda: query_job.done())

        # All queries write to a destination table. If a destination table is not specified, BigQuery populates it
        # with a reference to a temporary table after the query completes.
        table_ref = query_job.destination
        assert table_ref
        return table_ref

    @property
    def progress(self) -> TransferProgress | None:
        return self._progress

    @contextmanager
    def start_transfer(
        self,
        bq_session: bq_storage.ReadSession,
        handler_factory: Callable[[BqStreamProgressReporter], flow.HandlerManager[BqRow]],
    ) -> Iterator[tuple[TransferProgress, threadtools.ThreadExecutor[BqReadStream]]]:
        assert not self._progress, "transfer is already started"
        progress_updater, progress_reader = threadtools.channel()
        try:
            with TransferProgress.create(bq_session, progress_reader) as progress:
                self._progress = progress
                concurrently.notify_all()

                stream_processor = BqStreamProcessor(bq_session, handler_factory, progress_updater, self.view)
                with threadtools.ThreadExecutor.create(stream_processor) as executor:
                    yield progress, executor
        finally:
            self._completed = True
            concurrently.notify_all()

    @property
    def shutting_down(self) -> bool:
        return self._shutting_down

    def set_shutting_down(self) -> None:
        if not self._shutting_down:
            self._shutting_down = True
            concurrently.notify_all()

    @property
    def completed(self) -> bool:
        return self._completed

    @property
    def view(self) -> ExecutionView:
        return self


@dc.dataclass(slots=True)
class WorkerExecution:  # Draft for multiprocessing
    pass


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

    _progress_events: ReceiveChannel[StreamProgressEvent]
    _last_spans: deque[TransferProgressSpan]
    """Last progress spans, to calculate speed and other metrics (newest first)."""

    @classmethod
    @contextmanager
    def create(cls, bq_session: bq_storage.ReadSession, events_reader: ReceiveChannel[StreamProgressEvent], /):
        progress = cls(bq_session, events_reader)
        with threadtools.task_group() as tg:
            tg.start_soon(progress._process_events, tg.scope)
            tg.start_soon(progress._move_timeline)
            yield progress

    def __init__(self, bq_session: bq_storage.ReadSession, events_reader: ReceiveChannel[StreamProgressEvent], /):
        self.total_rows = bq_session.estimated_row_count
        self._streams = {rs: StreamProgress(rs) for rs in (BqReadStream(s) for s in bq_session.streams)}
        self.streams = tuple(self._streams.values())
        self.errors = TransferProgressErrors()
        self.snapshots = deque(maxlen=PROGRESS_SNAPSHOTS_TO_KEEP)
        self._progress_events = events_reader
        self._last_spans = deque(maxlen=PROGRESS_SPANS_TO_KEEP)
        self._last_spans.appendleft(TransferProgressSpan())

    def _process_events(self, exec_scope: CancelScope) -> None:
        for state in self._progress_events:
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
        exec_scope.cancel()

    def _move_timeline(self):
        snapshots_left = PROGRESS_SPAN_LENGTH
        while True:
            concurrently.wait(PROGRESS_SNAPSHOT_INTERVAL)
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
class BqStreamProgressReporter:
    bq_stream: BqReadStream
    _progress_events: SendChannel[StreamProgressEvent]

    def report_paused(self) -> None:
        self._progress_events.put(ProcessingPaused(self.bq_stream))

    def report_resumed(self) -> None:
        self._progress_events.put(ProcessingResumed(self.bq_stream))

    # Processed != written rows (we can filter out some rows)
    def report_written(self, num_rows: int) -> None:
        self._progress_events.put(WriteSucceeded(self.bq_stream, num_rows))

    def report_error(self, num_rows: int, error: Exception) -> None:
        error_type, error_message = type(error).__name__, str(error)
        self._progress_events.put(WriteFailed(self.bq_stream, num_rows, error_type, error_message))


type StreamHandlerFactory = Callable[[BqStreamProgressReporter], flow.HandlerManager[BqRow]]


# Must be picklable, for multiprocessing (so we can spawn workers with it)
class BqStreamProcessor:
    def __init__(
        self,
        bq_session: bq_storage.ReadSession,
        handler_factory: StreamHandlerFactory,
        progress_events: SendChannel[StreamProgressEvent],
        exec_view: ExecutionView,
    ) -> None:
        self._bq_session = bq_session
        self._handler_factory = handler_factory
        self._progress = progress_events
        self._exec = exec_view

    # Each worker (process) must have its own instance
    def __copy__(self):
        return type(self)(self._bq_session, self._handler_factory, self._progress.clone(), self._exec)

    @contextmanager
    def __call__(self):
        @contextmanager
        def report(bq_stream: BqReadStream, /):
            try:
                progress_events.put(ProcessingStarted(bq_stream))
                yield
                progress_events.put(ProcessingCompleted(bq_stream))
            except Exception as e:
                progress_events.put(ProcessingFailed.from_exception(bq_stream, e))
                raise

        def process(bq_stream: BqReadStream, /) -> None:
            with report(bq_stream):
                progress_reporter = BqStreamProgressReporter(bq_stream, progress_events)
                with self._handler_factory(progress_reporter) as h:
                    rows_processed = 0
                    for row in bq_stream.read_rows(bq_storage_client, self._bq_session):
                        h(row)
                        rows_processed += 1
                        if rows_processed % 10 == 0:  # To avoid too many events
                            progress_events.put(RowsProcessed(bq_stream, rows_processed))
                            rows_processed = 0
                        if self._exec.shutting_down:
                            break

        with (bq_storage_client := create_bq_storage_client()), self._progress as progress_events:
            yield process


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
