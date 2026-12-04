import logging
import signal
from collections import deque
from typing import Any

from rich.align import Align
from rich.console import Console, RenderableType
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.progress import BarColumn, Progress, TextColumn, TimeElapsedColumn, TimeRemainingColumn
from rich.table import Table

from . import concurrently
from .app import ThreadExecution as Execution
from .app import TransferProgress

__all__ = [
    "LoggingProgressMonitor",
    "RichProgressMonitor",
]


class LoggingProgressMonitor:
    def __init__(self, log_format: str, logger: logging.Logger):
        self._log_format = log_format
        self._logger = logger

    def setup_logging(self, level: int | str) -> None:
        root_logger = logging.getLogger()

        if self._log_format == "plain":
            logging.basicConfig()
        elif self._log_format == "json":
            from pythonjsonlogger.json import JsonFormatter

            stdout_writer = logging.StreamHandler()
            formatter = JsonFormatter()
            stdout_writer.setFormatter(formatter)
            root_logger.addHandler(stdout_writer)
        elif self._log_format == "rich":
            from rich.logging import RichHandler

            rich_stdout_writer = RichHandler()
            root_logger.addHandler(rich_stdout_writer)
        else:
            raise ValueError(f"Unknown log format: {self._log_format}")

        root_logger.setLevel(level)

    def observe(self, execution: Execution, /):
        while not execution.completed:
            if execution.progress:
                self._report_progress(execution.status, execution.progress)
                concurrently.wait(10.0)
            else:
                concurrently.wait_for(lambda: execution.progress is not None)

    def _report_progress(self, status: str, progress: TransferProgress):
        self._logger.info(
            status,
            extra=dict(
                streams=dict(
                    scheduled=sum(1 for s in progress.streams if s.state == "SCHEDULED"),
                    processing=sum(1 for s in progress.streams if s.state == "PROCESSING"),
                    paused=sum(1 for s in progress.streams if s.state == "PAUSED"),
                    completed=sum(1 for s in progress.streams if s.state == "COMPLETED"),
                ),
                rows=dict(
                    total=progress.total_rows,
                    processed=progress.rows_processed,
                ),
                speed=f"{progress.speed:.2f}",
            ),
        )


class ExecutionLayoutParts:
    def __init__(self):
        self.total_progress = Layout(name="transfer_progress")
        self.streams_progress = Layout(name="transfer_streams_progress")
        self.logs = Layout(name="logs")

        self.progress_bar = progress_bar = Progress(
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            "[progress.percentage]{task.percentage:>3.0f}%",
            "•",
            TextColumn("{task.completed}/{task.total} rows"),
            TimeElapsedColumn(),
            TimeRemainingColumn(),
            expand=True,
            transient=True,
        )
        self.progress_bar_task: Any = None

        progress = Layout(name="progress", size=10)
        progress.split_row(self.total_progress, self.streams_progress)

        self.layout = layout = Layout()
        layout.split_column(
            Layout(Panel(progress_bar), name="progress_bar", size=3),
            progress,
            self.logs,
        )

    def update_progress(self, transfer_progress: TransferProgress):
        if self.progress_bar_task is None:
            self.progress_bar_task = self.progress_bar.add_task(
                "Transfer Progress", total=transfer_progress.total_rows, completed=transfer_progress.rows_written
            )
        else:
            self.progress_bar.update(self.progress_bar_task, completed=transfer_progress.rows_written)


class ExecutionLayout:
    def __init__(self, execution: Execution, logs: deque[str], /):
        self._execution = execution
        self._logs = logs
        self._layout: ExecutionLayoutParts = None  # type: ignore[assignment]

    def _render_current(self):
        t = Table("State", "Speed (rows/sec)", title="Transfer Overview")
        t.add_row(self._execution.status, f"{self._execution.progress.speed:.2f}" if self._execution.progress else "")
        self._layout.total_progress.update(Align(t, "center"))

    def _render_streams(self):
        columns = ("Scheduled", "Processing", "Paused/Throttled", "Completed")
        t = Table(*columns, title="Transfer Streams Overview")
        if transfer_progress := self._execution.progress:
            scheduled = sum(1 for s in transfer_progress.streams if s.state == "SCHEDULED")
            processing = sum(1 for s in transfer_progress.streams if s.state == "PROCESSING")
            paused = sum(1 for s in transfer_progress.streams if s.state == "PAUSED")
            completed = sum(1 for s in transfer_progress.streams if s.state == "COMPLETED")
            t.add_row(str(scheduled), str(processing), str(paused), str(completed))

        self._layout.streams_progress.update(Align(t, "center"))

    # TODO Errors (grouped by type)
    # def render_last_errors(tp: TransferProgress):
    #     t = Table("Occurrences", "Last Occurred", "Type", "Message", title="Errors")
    #     return t

    def _render_logs(self):
        log_text = "\n".join(self._logs)
        self._layout.logs.update(Panel(log_text, title="Logs"))

    def __rich__(self) -> RenderableType:
        if not self._layout:
            self._layout = ExecutionLayoutParts()

        if transfer_progress := self._execution.progress:
            self._layout.update_progress(transfer_progress)
        self._render_current()
        self._render_streams()
        self._render_logs()
        return self._layout.layout


class CapturingLoggingHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.last_logs = deque(maxlen=50)  # Newest entries first

    def emit(self, record):
        msg = self.format(record)
        self.last_logs.appendleft(msg)


class RichProgressMonitor:
    def __init__(self, console: Console | None = None):
        self._console = console
        self._logging_handler = CapturingLoggingHandler()
        # TODO Support RichHandler (colored)
        self._logging_handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(name)s: %(message)s"))

    def setup_logging(self, level: int | str):
        root_logger = logging.getLogger()
        root_logger.setLevel(level)
        root_logger.addHandler(self._logging_handler)

    def observe(self, execution: Execution, /):
        # First Ctrl-C — graceful shutdown or exit (if already completed)
        # Second Ctrl-C — exit (cancel the execution scope and restore the original signal handler)
        # Third Ctrl-C — KeyboardInterrupt (default behavior) — hope for the best
        layout = ExecutionLayout(execution, self._logging_handler.last_logs)
        with Live(layout, transient=True, console=self._console):
            with concurrently.open_signal_receiver(signal.SIGINT, signal.SIGTERM) as signals:
                for _ in signals:
                    if execution.completed:
                        break
                    elif not execution.shutting_down:
                        execution.set_shutting_down()
                    else:
                        break
