from __future__ import annotations

import dataclasses as dc
import multiprocessing as mp
import os
import queue
import signal
from collections.abc import Callable, Sequence, Iterator
from concurrent.futures import Future
from contextlib import contextmanager
from typing import Any

from anyio.lowlevel import checkpoint

from . import threadtools, _process
from ._base import QueueWriter, QueueReader, CancelScope, ensure_tasks_completion, TaskCancelledError, CHECK_INTERVAL

__all__ = ["ThreadExecutor", "WorkerThreadExecutor"]

CPU_COUNT = os.cpu_count() or 1


# Work item of T should be:
#  - picklable (e.g. not a lambda or a local function)
#  - value type (object == pickle.loads(pickle.dumps(object)))
#  - relatively small (e.g. not a large image, but a URL to it or a local path)


class ThreadExecutor[T]:
    @staticmethod
    def create_queue() -> tuple[QueueWriter[Any], QueueReader[Any]]:
        q = queue.SimpleQueue()
        return q, q

    @classmethod
    @contextmanager
    def create(cls, handler: Callable[[T], None], /) -> Iterator[ThreadExecutor[T]]:
        with threadtools.task_group() as tg:
            yield cls(handler, tg)

    def __init__(self, handler: Callable[[T], None], tg: threadtools.TaskGroup) -> None:
        self._handler = handler
        self._tg = tg

    def start(self, item: T, /) -> None:
        self._tg.start(self._handler, item)

    @property
    def scope(self) -> CancelScope:
        return self._tg.scope


# Worker is a process that runs a ThreadExecutor to handle items from its input queue
class WorkerThreadExecutor[T]:
    @staticmethod
    def create_queue() -> tuple[QueueWriter[Any], QueueReader[Any]]:
        q = mp.SimpleQueue()
        return q, _process.SimpleQueueReader(q)

    @classmethod
    @contextmanager
    def create(cls, handler: Callable[[T], None], /, size: int = CPU_COUNT) -> Iterator[WorkerThreadExecutor[T]]:
        assert size > 0, "Worker pool size must be greater than 0"

        mp.set_start_method("spawn")  # Find a better place?..

        def start_workers():
            for _ in range(size):
                workload, workload_reader = cls.create_queue()
                worker = Worker(workload_reader, results_q, handler)
                worker_process = mp.Process(target=worker.run, daemon=True)
                worker_process.start()
                worker_process.join()
                yield RemoteWorker(workload, worker_process)

        def observe_results():
            while not threadtools.is_cancelled() or any(wi.running() for wi in work_items.values()):
                try:
                    result: WorkItemCompleted = results_q_reader.get(timeout=CHECK_INTERVAL)
                except queue.Empty:
                    continue
                task = work_items[result.id]
                if isinstance(result, WorkItemCanceled):
                    task.set_exception(TaskCancelledError())
                elif isinstance(result, WorkItemFaulted):
                    # TODO Better error formatting
                    task.set_exception(ValueError(f"Work item {result.id} faulted: {result.error}"))
                else:
                    task.set_result(None)
                    del work_items[result.id]  # Clean up completed work item

        results_q, results_q_reader = cls.create_queue()
        scope = CancelScope()
        work_items: dict[int, Future[None]] = {}
        executor = cls(scope, workers := RemoteWorkers(start_workers()), work_items)

        with CancelScope.activate(scope):
            with threadtools.task_group() as tg, ensure_tasks_completion(scope, work_items.values()):
                tg.start(observe_cancellation)
                tg.start(observe_results)
                yield executor
                workers.complete()  # Only if there is no exception from yield
                tg.scope.cancel()  # Stop all the observers

    def __init__(self, scope: CancelScope,
                 workers: Sequence[RemoteWorker[T]], work_items: dict[int, Future[None]]) -> None:
        assert len(workers) > 0
        self._scope = scope
        self._workers = workers
        self._work_items = work_items
        self._next_worker_index = 0
        self._next_work_item_id = 1

    def _handle_task_completion(self, task: Future[None]) -> None:
        if task.cancelled():
            return
        if task.exception():
            self._scope.cancel()

    def start(self, item: T, /) -> None:
        threadtools.checkpoint()
        self._workers[self._next_worker_index].input.put(
            WorkItem(self._next_work_item_id, item))
        task = self._work_items[self._next_work_item_id] = Future()
        task.set_running_or_notify_cancel()
        self._next_work_item_id += 1
        self._next_worker_index = (self._next_worker_index + 1) % len(self._workers)

    @property
    def scope(self) -> CancelScope:
        return self._scope


@dc.dataclass(frozen=True, slots=True)
class RemoteWorker[T]:
    input: QueueWriter[WorkItem[T] | WorkCompleted]
    process: mp.Process


class RemoteWorkers(tuple[RemoteWorker[Any], ...]):
    def complete(self) -> None:
        threadtools.checkpoint()  # Ensure there is no cancellation (there is another thread delivering it)
        for rw in self:
            rw.input.put(WorkCompleted())

    def observe_cancellation(self) -> None:
        try:
            threadtools.wait_forever()
        finally:
            if scope.cancel_called:
                workers.cancel()

    def cancel(self) -> None:
        for rw in self:
            rw.input.put(WorkCancelled())


@dc.dataclass(frozen=True, slots=True)
class WorkCompleted:  # Kinda like GeneratorExit
    pass


@dc.dataclass(frozen=True, slots=True)
class WorkCancelled(WorkCompleted):
    pass


@dc.dataclass(frozen=True, slots=True)
class WorkItem[T]:
    id: int
    item: T


@dc.dataclass(frozen=True, slots=True)
class WorkItemCompleted:
    id: int
    worker_pid: int


@dc.dataclass(frozen=True, slots=True)
class WorkItemCanceled[T](WorkItemCompleted):
    pass


@dc.dataclass(frozen=True, slots=True)
class WorkItemFaulted[T](WorkItemCompleted):
    error: str


class Worker[T]:
    def __init__(self,
                 input_q: QueueReader[WorkItem[T] | WorkCompleted],  # WorkCompleted, WorkCancelled
                 results_q: QueueWriter[WorkItemCompleted],  # WorkItemCompleted, WorkItemCanceled, WorkItemFaulted
                 handler: Callable[[T], None]) -> None:
        self._input = input_q
        self._results = results_q
        self._handler = handler

    def run(self):
        def skip_for_completion(signal_code, _):
            pass

        signal.signal(signal.SIGINT, skip_for_completion)
        signal.signal(signal.SIGTERM, skip_for_completion)

        def process_item(wi: WorkItem[T]) -> None:
            try:
                self._handler(wi.item)
                self._results.put(WorkItemCompleted(wi.id, worker_pid))
            except TaskCancelledError:
                self._results.put(WorkItemCanceled(wi.id, worker_pid))
            except BaseException as e:
                # TODO Format exception traceback...
                self._results.put(WorkItemFaulted(wi.id, worker_pid, str(e)))
                raise

        worker_pid = os.getpid()
        with threadtools.task_group() as tg:
            while True:
                work_item = self._input.get()
                if isinstance(work_item, WorkCancelled):
                    tg.scope.cancel()
                if isinstance(work_item, WorkCompleted):
                    break
                tg.start(process_item, work_item)
