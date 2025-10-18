import dataclasses as dc
import logging
import signal
from collections import deque
from typing import Any

from rich.console import RenderableType, Console
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.progress import BarColumn, Progress, TextColumn, TimeElapsedColumn, TimeRemainingColumn
from rich.table import Table

from . import concurrently
from .app import ThreadExecution as Execution, TransferProgress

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
                self._report_progress(execution.progress)
                concurrently.wait(10.0)
            else:
                concurrently.wait_for(lambda: execution.progress is not None)

    def _report_progress(self, progress: TransferProgress):
        self._logger.info(
            "Transfer is in progress",
            extra=dict(
                total_rows=progress.total_rows,
                rows_processed=progress.rows_written,
                speed=f"{progress.speed:.2f}",
                # TODO failure_rate
                # TODO throttle_rate
            ),
        )


@dc.dataclass(slots=True)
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
        )
        self.progress_bar_task: Any = None

        self.layout = layout = Layout()
        layout.split_column(
            Layout(Panel(progress_bar), name="progress_bar", size=3),
            self.total_progress,
            self.streams_progress,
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
        self._layout = ExecutionLayoutParts()

    def _update_progress(self):
        if transfer_progress := self._execution.progress:
            self._layout.update_progress(transfer_progress)

    def _render_current(self):
        t = Table("State", "Transfer speed (rows/sec)")
        if transfer_progress := self._execution.progress:
            t.add_row("Transferring data", f"{transfer_progress.speed:.2f}")
        else:
            t.add_row("Preparing BigQuery source", "")
        self._layout.total_progress.update(Panel(t, title="Transfer Overview"))

    def _render_streams(self):
        columns = ("Scheduled", "Processing", "Paused/Throttled", "Completed")
        t = Table(*columns, title="Streams Progress")
        if transfer_progress := self._execution.progress:
            scheduled = sum(1 for s in transfer_progress.streams if s.state == "SCHEDULED")
            processing = sum(1 for s in transfer_progress.streams if s.state == "PROCESSING")
            paused = sum(1 for s in transfer_progress.streams if s.state == "PAUSED")
            completed = sum(1 for s in transfer_progress.streams if s.state == "COMPLETED")
            # avg_speed = (
            #     sum(s.speed for s in transfer_progress.streams) / len(transfer_progress.streams)
            #     if transfer_progress.streams
            #     else 0.0
            # )
            t.add_row(str(scheduled), str(processing), str(paused), str(completed))

        self._layout.streams_progress.update(Panel(t, title="Transfer Streams Overview"))

    # TODO Errors (grouped by type)
    # def render_last_errors(tp: TransferProgress):
    #     t = Table("Occurrences", "Last Occurred", "Type", "Message", title="Errors")
    #     return t

    def _render_logs(self):
        log_text = "\n".join(self._logs)
        self._layout.logs.update(Panel(log_text, title="Stdlib Logs", border_style="green"))

    def __rich__(self) -> RenderableType:
        self._update_progress()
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
        self._logging_handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))

    def setup_logging(self, level: int | str):
        root_logger = logging.getLogger()
        root_logger.setLevel(level)
        root_logger.addHandler(self._logging_handler)

    def observe(self, execution: Execution, /):
        # First Ctrl-C — graceful shutdown
        # Second Ctrl-C — cancel the execution scope and restore the original signal handler
        # Third Ctrl-C — KeyboardInterrupt (default behavior) — hope for the best
        layout = ExecutionLayout(execution, self._logging_handler.last_logs)
        with Live(layout, console=self._console):
            with concurrently.open_signal_receiver(signal.SIGINT, signal.SIGTERM) as signals:
                for _ in signals:
                    if not execution.shutting_down:
                        execution.set_shutting_down()
                    else:
                        break
