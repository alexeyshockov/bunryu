import logging
import time
from contextlib import contextmanager
from sys import stdout

from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.progress import Progress, BarColumn, TextColumn, TimeElapsedColumn, TimeRemainingColumn
from rich.table import Table

from .app import TransferProgress, WorkerPool

logger = logging.getLogger("bq_to_dynamo")


class LoggingProgressMonitor:
    def __init__(self, stats: TransferProgress, workers: WorkerPool):
        self.stats = stats
        self.workers = workers
        self.last_update_time = 0.0

    def update(self):
        if (time.monotonic() - self.last_update_time) < 10:  # Update once in 10 seconds
            return

        self.last_update_time = time.monotonic()
        extra_info = {
            "workers": len(self.workers),
            "writers": 0,
            "written": 0,
            "sent": 0,
            "throttled_batch_requests": 0,
        }
        for w in self.stats.writers:
            extra_info["writers"] += 1
            extra_info["written"] += w.rows_written
            extra_info["sent"] += w.rows_processed
            extra_info["throttled_batch_requests"] += w.throttled_writes
        logger.info(
            f"Rows written: {self.stats.rows_written}, speed: {self.stats.speed:.2f} rows/sec",
            extra=extra_info,
        )


class RichProgressMonitor:
    def __init__(self, stats: TransferProgress, workers: WorkerPool):
        self.stats = stats
        self.workers = workers
        self.layout = layout = Layout()
        layout.split(
            Layout(name="progress_bar", size=3),
            Layout(name="current_progress", size=5),
            Layout(name="writer_pool"),
        )
        self.overall_progress = overall_progress = Progress(
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            "[progress.percentage]{task.percentage:>3.0f}%",
            "•",
            TextColumn("{task.completed}/{task.total} rows"),
            TimeElapsedColumn(),
            TimeRemainingColumn(),
            expand=True,
        )
        self.overall_task = overall_progress.add_task(
            "Overall Progress", total=stats.total_rows, completed=stats.rows_written)
        layout["progress_bar"].update(Panel(overall_progress))

    def _render_current(self):
        t = Table("Workers", "Writers", "Transfer speed (rows/sec)")
        t.add_row(f"{len(self.workers)}", f"{len(self.stats.writers)}", f"{self.stats.speed:.2f}")
        return t

    def _render_writers(self):
        t = Table("Writer", "State", "Written", "Sent", "Throttled", "Throttled (batch requests)",
                  title="Writers")
        for w in self.stats.writers:
            if w.state == "RUNNING":
                continue
            t.add_row(f"{w.writer_index + 1}",
                      f"{w.state}",
                      f"{w.rows_written}",
                      f"{w.rows_processed}",
                      f"{w.rows_processed - w.rows_written}",
                      f"{w.throttled_writes}")
        return t

    def update(self):
        self.overall_progress.update(self.overall_task, completed=self.stats.rows_written)
        self.layout["current_progress"].update(self._render_current())
        self.layout["writer_pool"].update(self._render_writers())


@contextmanager
def progress_monitor(stats: TransferProgress, workers: WorkerPool):
    if stdout.isatty():
        monitor = RichProgressMonitor(stats, workers)
        with Live(monitor.layout, refresh_per_second=1, screen=True):
            yield monitor
    else:
        monitor = LoggingProgressMonitor(stats, workers)
        yield monitor
