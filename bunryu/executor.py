import dataclasses as dc
import multiprocessing as mp
import os
import queue
import signal
import threading
from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Any

from .utils import Event, QueueReader, QueueWriter

CPU_COUNT = os.cpu_count() or 1


# Other possible executor implementations: ProcessExecutor, LambdaExecutor, etc.


class ThreadExecutor[T](AbstractContextManager["ThreadExecutor"]):
    @staticmethod
    def create_event() -> Event:
        return threading.Event()

    @staticmethod
    def create_queue() -> tuple[QueueWriter[Any], QueueReader[Any]]:
        q = queue.SimpleQueue()
        return q, q

    def __init__(self, handler: Callable[[T], None]):
        self._handler = handler
        self._threads: list[threading.Thread] = []

    def start(self, bq_stream_id: T, /) -> None:
        thread = threading.Thread(
            target=self._handler,
            args=(bq_stream_id,),
            daemon=True,
        )
        thread.start()
        # TODO Cleanup already completed threads
        self._threads.append(thread)

    def __exit__(self, exc_type: type[BaseException] | None, exc_value: BaseException | None, _, /) -> bool | None:
        for thread in self._threads:
            thread.join()


class _WorkerExit:
    pass


class WorkerExecutor[T](AbstractContextManager["WorkerExecutor"]):
    @staticmethod
    def create_event() -> Event:
        return mp.Event()

    @staticmethod
    def create_queue() -> tuple[QueueWriter[Any], QueueReader[Any]]:
        q = mp.SimpleQueue()
        return q, q

    def __init__(self, handler: Callable[[T], None], /, *, size: int = CPU_COUNT):
        self._handler = handler
        assert size > 0, "Worker pool size must be greater than 0"
        self._processes: list[tuple[QueueWriter[T | _WorkerExit], mp.Process]] = list(self._start_worker_pool(size))
        self._next_worker_index = 0

    def _start_worker_pool(self, size: int):
        for _ in range(size):
            workload, workload_reader = self.create_queue()
            worker = Worker(workload_reader, ThreadExecutor(self._handler))
            worker_process = mp.Process(target=worker.run, daemon=True)
            worker_process.start()
            yield workload, worker_process

    def start(self, item: T, /) -> None:
        workload, _ = self._processes[self._next_worker_index]
        workload.put(item)
        self._next_worker_index = (self._next_worker_index + 1) % len(self._processes)

    def __exit__(self, exc_type: type[BaseException] | None, exc_value: BaseException | None, _, /) -> bool | None:
        for workload, _ in self._processes:
            workload.put(_WorkerExit())
        for _, worker_process in self._processes:
            worker_process.join()


@dc.dataclass(frozen=True, slots=True)
class Worker[T]:
    workload: QueueReader[T | _WorkerExit]
    thread_executor: ThreadExecutor[T]

    def run(self):
        def handle_shutdown(signal_code, _):
            pass  # Assume that the handler is able to handle shutdown gracefully

        signal.signal(signal.SIGINT, handle_shutdown)
        signal.signal(signal.SIGTERM, handle_shutdown)

        with self.thread_executor:
            while True:
                item = self.workload.get()
                if isinstance(item, _WorkerExit):
                    break
                self.thread_executor.start(item)
