from __future__ import annotations

import contextvars
import functools
import threading
from collections.abc import Callable, Iterator
from concurrent.futures import Future
from contextlib import contextmanager

from . import cancel_scope
from ._base import CancelScope, FutureView, checkpoint, ensure_tasks_completion, is_cancelled, wait, wait_forever

__all__ = [
    # "TaskCancelledError",
    "checkpoint",
    "is_cancelled",
    "wait",
    "wait_forever",
    "to_thread",
    "TaskGroup",
    "task_group",
]


class _TaskExecution(FutureView):
    def __init__(self, scope: CancelScope) -> None:
        self.source: Future[object] = Future()
        self._scope = scope

    def wait(self, *, timeout: float | None = None) -> None:
        self.source.result(timeout)

    @property
    def is_completed(self) -> bool:
        return self.source.done()

    @property
    def scope(self) -> CancelScope:
        return self._scope


def _to_thread[**P](target: Callable[P, object]) -> Callable[P, Future[None]]:
    @functools.wraps(target)
    def start_target(*args: P.args, **kwargs: P.kwargs) -> Future[None]:
        target_execution = Future()
        exec_context = contextvars.copy_context()
        threading.Thread(  # Thread pool option, later
            target=exec_context.run, args=(run_target, target_execution) + args, kwargs=kwargs, daemon=True
        ).start()
        return target_execution

    def run_target(target_execution: Future[None], *args: P.args, **kwargs: P.kwargs) -> None:
        if not target_execution.set_running_or_notify_cancel():
            return
        try:
            checkpoint()
            target(*args, **kwargs)
        except BaseException as e:  # noqa: BLE001
            target_execution.set_exception(e)
        else:
            target_execution.set_result(None)

    return start_target


# Decorator to run a function in a separate thread
def to_thread[**P](target: Callable[P, object]) -> Callable[P, FutureView]:
    @functools.wraps(target)
    def start_target(*args: P.args, **kwargs: P.kwargs) -> _TaskExecution:
        target_execution = _TaskExecution(CancelScope())
        exec_context = contextvars.copy_context()
        threading.Thread(  # Thread pool option, later
            target=exec_context.run, args=(run_target, target_execution) + args, kwargs=kwargs, daemon=True
        ).start()
        return target_execution

    def run_target(target_execution: _TaskExecution, *args: P.args, **kwargs: P.kwargs) -> None:
        if not target_execution.source.set_running_or_notify_cancel():
            return
        try:
            with CancelScope.activate(target_execution.scope):
                checkpoint()
                target(*args, **kwargs)
        except BaseException as e:  # noqa: BLE001
            target_execution.source.set_exception(e)
        else:
            target_execution.source.set_result(None)

    return start_target


class TaskGroup:  # Like Trio nursery or AnyIO task group
    def __init__(self, scope: CancelScope, threads: list[Future[None]]) -> None:
        self._scope = scope
        self._threads = threads

    def _handle_task_completion(self, task: Future[None]) -> None:
        if task.cancelled():
            return
        if task.exception():
            self._scope.cancel()
        else:
            self._threads.remove(task)  # Cleanup completed successfully

    def start[**P](self, target: Callable[P, None], *args: P.args, **kwargs: P.kwargs) -> None:
        checkpoint()
        task = _to_thread(target)(*args, **kwargs)
        task.add_done_callback(self._handle_task_completion)
        self._threads.append(task)

    @property
    def scope(self) -> CancelScope:
        return self._scope


@contextmanager
def task_group(scope: CancelScope | None = None) -> Iterator[TaskGroup]:
    threads: list[Future[None]] = []
    with CancelScope.activate(scope or CancelScope()) as tg_scope:
        tg = TaskGroup(tg_scope, threads)  # max_size (via semaphore)?
        with ensure_tasks_completion(tg_scope, threads):
            yield tg
