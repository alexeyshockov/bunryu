import logging
import signal
import time

from rich.console import RenderableType
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.progress import BarColumn, Progress, TextColumn, TimeElapsedColumn, TimeRemainingColumn
from rich.table import Table

from . import concurrently
from .app import Execution, TransferProgress


class LoggingProgressMonitor:
    def __init__(self, logger: logging.Logger):
        self._logger = logger

    def observe(self, execution: Execution, /):
        while not execution.is_completed.is_set():
            self._report_progress(execution.transfer)
            concurrently.wait(10.0)

    def _report_progress(self, progress: TransferProgress):
        self._logger.info(
            "Transfer is in progress",
            extra={
                "total_rows": progress.total_rows,
                "rows_processed": progress.rows_written,
                "speed": progress.speed,
                # TODO failure_rate
                # TODO throttle_rate
            },
        )


class ExecutionLayout:
    def __init__(self, execution: Execution, /):
        self._execution = execution

        self._details = Layout(name="details")
        self._progress_bar = progress_bar = Progress(
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            "[progress.percentage]{task.percentage:>3.0f}%",
            "•",
            TextColumn("{task.completed}/{task.total} rows"),
            TimeElapsedColumn(),
            TimeRemainingColumn(),
            expand=True,
        )
        self._progress_bar_task = None

        self._layout = layout = Layout()
        layout.split(
            Layout(Panel(progress_bar), name="progress_bar", size=3),
            self._details,
        )

    def _update_progress(self):
        if transfer_progress := self._execution.transfer:
            if self._progress_bar_task is None:
                self._progress_bar_task = self._progress_bar.add_task(
                    "Transfer Progress", total=transfer_progress.total_rows, completed=transfer_progress.rows_written
                )
            else:
                self._progress_bar.update(self._progress_bar_task, completed=transfer_progress.rows_written)

    def _update(self):
        def render_current():
            t = Table("State", "Transfer speed (rows/sec)")
            # t.add_row(f"{len(progress.workers)}", f"{len(progress.writers)}", f"{progress.speed:.2f}")
            # TODO
            return t

        def render_streams():
            columns = ("Scheduled", "Processing", "Paused/Throttled", "Completed", "avg speed")
            t = Table(*columns, title="Streams Progress")

            # t.add_row(f"{len(progress.workers)}", f"{len(progress.writers)}", f"{progress.speed:.2f}")
            # TODO
            return t

        def render_last_errors():
            t = Table("Occurrences", "Last Occurred", "Type", "Message", title="Errors")
            # TODO
            return t

        self._details.update(render_streams())

    def __rich__(self) -> RenderableType:
        self._update()
        return self._layout


class RichProgressMonitor:
    def __init__(self, console: Console | None = None):
        self._console = console

    def observe(self, execution: Execution, /):
        # TODO logging.StreamHandler.setStream(self._console.file) — to print to Rich...
        # No, just replace the handler, that's enough

        # First Ctrl-C — graceful shutdown
        # Second Ctrl-C — cancel the execution scope and restore the original signal handler
        # Third Ctrl-C — KeyboardInterrupt (default behavior) — hope for the best
        layout = ExecutionLayout(execution)
        with Live(layout, console=self._console):
            with concurrently.open_signal_receiver(signal.SIGINT, signal.SIGTERM) as signals:
                for _ in signals:
                    if not execution.shutting_down.is_set():
                        execution.shutting_down.set()
                    else:
                        break
