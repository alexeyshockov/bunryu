from __future__ import annotations

import dataclasses as dc
import multiprocessing as mp
import multiprocessing.synchronize as mp_types
import os
import queue
import signal
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Future
from contextlib import contextmanager
from typing import Any

from . import _process, threadtools, _thread
from ._base import CHECK_INTERVAL, CancelScope, TaskCancelledError, ensure_tasks_completion, \
    ReceiveChannel, SendChannel, Channel

__all__ = ["ThreadExecutor", "WorkerThreadExecutor"]

CPU_COUNT = os.cpu_count() or 1


# Work item of T should be:
#  - picklable (e.g. not a lambda or a local function)
#  - value type (object == pickle.loads(pickle.dumps(object)))
#  - relatively small (e.g. not a large image, but a URL to it or a local path)


class ThreadExecutor[T]:
    @staticmethod
    def create_queue() -> Channel[Any]:
        return _thread.Channel()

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
    def create_queue() -> Channel[Any]:
        return _process.Channel()

    @classmethod
    @contextmanager
    def create(cls, handler: Callable[[T], None], /, size: int = CPU_COUNT) -> Iterator[WorkerThreadExecutor[T]]:
        assert size > 0, "Worker pool size must be greater than 0"

        mp.set_start_method("spawn")  # TODO Find a better place?..

        def start_workers():
            for _ in range(size):
                workload = cls.create_queue()
                worker = Worker(shared_cancellation_source, workload.open_receiver(), results.open_sender(), handler)
                worker_process = mp.Process(target=worker.run, daemon=True)
                yield RemoteWorker(workload.open_sender(), worker_process)

        def observe_results(results_receiver: ReceiveChannel[WorkItemCompleted]) -> None:
            # FIXME Shield, otherwise deadlock (futures never complete, executor never exits)
            with results_receiver:
                for result in results_receiver:
                    task = work_items[result.id]
                    if isinstance(result, WorkItemFaulted):
                        task.set_exception(result.exception)
                    else:
                        task.set_result(None)
                        del work_items[result.id]  # Clean up completed work item

        shared_cancellation_source = mp.Event()
        external_scope = CancelScope(shared_cancellation_source)
        results = cls.create_queue()
        work_items: dict[int, Future[None]] = {}
        executor = cls(external_scope, workers := RemoteWorkers(start_workers()), work_items)

        with threadtools.task_group() as tg:
            with ensure_tasks_completion(external_scope, work_items.values()):
                # FIXME Wrong context will be copied...
                tg.start(observe_results, results.open_receiver())
                yield executor
                workers.complete()  # Only if there is no exception from yield

    def __init__(
        self, scope: CancelScope, workers: Sequence[RemoteWorker[T]], work_items: dict[int, Future[None]]
    ) -> None:
        assert len(workers) > 0
        self._scope = scope
        self._workers = workers
        self._work_items = work_items
        self._next_worker_index = 0
        self._next_work_item_id = 1

    def _handle_task_completion(self, task: Future[None]) -> None:
        assert not task.cancelled()
        if task.exception():
            self._scope.cancel()

    def start(self, item: T, /) -> None:
        threadtools.checkpoint()
        # TODO Probably we need to do all of it under a lock...
        self._workers[self._next_worker_index].input.put(WorkItem(self._next_work_item_id, item))
        task = self._work_items[self._next_work_item_id] = Future()
        task.set_running_or_notify_cancel()
        task.add_done_callback(self._handle_task_completion)
        self._next_work_item_id += 1
        self._next_worker_index = (self._next_worker_index + 1) % len(self._workers)

    @property
    def scope(self) -> CancelScope:
        return self._scope


@dc.dataclass(frozen=True, slots=True)
class RemoteWorker[T]:
    input: SendChannel[WorkItem[T]]
    process: mp.Process


class RemoteWorkers(tuple[RemoteWorker[Any], ...]):
    def complete(self) -> None:
        threadtools.checkpoint()  # Ensure not cancelled
        for rw in self:
            rw.input.close()

    def start(self) -> None:
        threadtools.checkpoint()  # Ensure not cancelled
        for rw in self:
            rw.process.start()

    # def observe_cancellation(self) -> None:
    #     try:
    #         threadtools.wait_forever()
    #     finally:
    #         if scope.cancel_called:
    #             workers.cancel()


@dc.dataclass(frozen=True, slots=True)
class WorkItem[T]:
    id: int
    item: T


@dc.dataclass(frozen=True, slots=True)
class WorkItemCompleted:
    id: int
    worker_pid: int


@dc.dataclass(frozen=True, slots=True)
class WorkItemCanceled(WorkItemCompleted):
    pass


@dc.dataclass(frozen=True, slots=True)
class WorkItemFaulted(WorkItemCompleted):
    exception: BaseException


class Worker[T]:
    def __init__(
        self,
        scope_event: mp_types.Event,
        work_items: ReceiveChannel[WorkItem[T]],
        work_results: SendChannel[WorkItemCompleted],  # WorkItemCompleted, WorkItemCanceled, WorkItemFaulted
        handler: Callable[[T], None],
    ) -> None:
        self._scope_event = scope_event
        self._input = work_items
        self._results = work_results
        self._handler = handler

    def run(self):
        def skip_for_completion(signal_code, _):
            pass

        signal.signal(signal.SIGINT, skip_for_completion)
        signal.signal(signal.SIGTERM, skip_for_completion)

        def process_item(wi: WorkItem[T]) -> None:
            try:
                self._handler(wi.item)
                work_results.put(WorkItemCompleted(wi.id, worker_pid))
            except TaskCancelledError:
                work_results.put(WorkItemCanceled(wi.id, worker_pid))
                raise
            except BaseException as exc:
                # TODO Try to pickle and wrap if it fails
                work_results.put(WorkItemFaulted(wi.id, worker_pid, exc))
                raise

        worker_pid = os.getpid()
        with (self._results as work_results,
              threadtools.task_group(CancelScope(self._scope_event)) as tg,
              self._input as workload):
            for work_item in workload:
                tg.start(process_item, work_item)
