from __future__ import annotations

import contextvars
import dataclasses as dc
import functools
import threading
from collections import deque
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from typing import Any, Self

from ..flow import Handler, HandlerManager
from . import _base
from ._base import (
    CHECK_INTERVAL,
    CancelScope,
    ClosedResourceError,
    EndOfChannel,
    FutureView,
    checkpoint,
    ensure_tasks_completion,
)

__all__ = [
    "CREATE_NEW_SCOPE",
    "COPY_CURRENT_CONTEXT",
    "channel",
    "default_thread_pool",
    "to_thread",
    "task_group",
    "ThreadExecutor",
]

# Sentinel objects
CREATE_NEW_SCOPE = object()
COPY_CURRENT_CONTEXT = object()

default_thread_pool = ThreadPoolExecutor()


def _run_in_thread[**P, R](fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> Future[R]:
    def run_target() -> None:
        try:
            result = fn(*args, **kwargs)
        except BaseException as exc:  # noqa: BLE001  # noqa: S5754
            future.set_exception(exc)
        else:
            future.set_result(result)

    future: Future[R] = Future()
    thread = threading.Thread(target=run_target, daemon=True)
    thread.start()
    return future


# Decorator to run a function in a separate thread
def to_thread[**P, R](
    *,
    scope: CancelScope | None | object = CREATE_NEW_SCOPE,
    pool: ThreadPoolExecutor | None = default_thread_pool,
) -> Callable[[Callable[P, R]], Callable[P, tuple[FutureView[R], CancelScope | None]]]:
    return _to_thread(scope=scope, pool=pool)


def _to_thread[**P, R](
    *,
    scope: CancelScope | None | object = CREATE_NEW_SCOPE,
    pool: ThreadPoolExecutor | None = default_thread_pool,
    context: contextvars.Context | None | object = COPY_CURRENT_CONTEXT,
) -> Callable[[Callable[P, R]], Callable[P, tuple[Future[R], CancelScope | None]]]:
    def decorator(target: Callable[P, R]) -> Callable[P, tuple[Future[R], CancelScope | None]]:
        @functools.wraps(target)
        def start_target(*args: P.args, **kwargs: P.kwargs) -> tuple[Future[R], CancelScope | None]:
            exec_context: Any = contextvars.copy_context() if context is COPY_CURRENT_CONTEXT else context
            task_scope: Any = CancelScope() if scope is CREATE_NEW_SCOPE else scope
            submit_for_exec = pool.submit if pool else _run_in_thread

            if exec_context:
                task = submit_for_exec(exec_context.run, run_target, task_scope, *args, **kwargs)
            else:
                task = submit_for_exec(run_target, task_scope, *args, **kwargs)
            return task, task_scope

        def run_target(task_scope: CancelScope | None, *args: P.args, **kwargs: P.kwargs) -> R:
            with CancelScope.activate(task_scope) if task_scope else nullcontext():
                checkpoint()
                return target(*args, **kwargs)

        return start_target

    return decorator


class TaskGroup:  # Like Trio nursery or AnyIO task group
    def __init__(self, scope: CancelScope, tasks: list[Future[Any]], thread_pool: ThreadPoolExecutor | None) -> None:
        self._scope = scope
        self._tasks = tasks
        self._thread_pool = thread_pool
        self._context = contextvars.copy_context()

    def _handle_task_completion(self, task: Future[Any]) -> None:
        if task.cancelled():
            return
        if task.exception():
            self._scope.cancel()
        else:
            self._tasks.remove(task)  # Cleanup completed successfully

    def start_soon[**P](self, target: Callable[P, None], *args: P.args, **kwargs: P.kwargs) -> None:
        # checkpoint()  # No checkpoint here, intentionally
        task, _ = _to_thread(scope=None, pool=self._thread_pool, context=self._context.copy())(target)(*args, **kwargs)
        task.add_done_callback(self._handle_task_completion)
        self._tasks.append(task)

    @property
    def scope(self) -> CancelScope:
        return self._scope


@contextmanager
def task_group(thread_pool: ThreadPoolExecutor | None = default_thread_pool) -> Iterator[TaskGroup]:
    tasks: list[Future[Any]] = []
    with CancelScope.activate(CancelScope()) as tg_scope:
        tg = TaskGroup(tg_scope, tasks, thread_pool)  # max_size (via semaphore)?
        with ensure_tasks_completion(tg_scope, tasks):
            yield tg


def channel() -> tuple[SendChannel[Any], ReceiveChannel[Any]]:
    with ChannelState() as state:
        state.open_send_channels += 1
        tx = SendChannel(state)
        state.open_receive_channels += 1
        rx = ReceiveChannel(state)
        return tx, rx


@dc.dataclass(slots=True)
class ChannelState[T]:
    buffer: deque[T]  # Thread-safe
    open_send_channels: int
    open_receive_channels: int
    not_empty: threading.Condition

    def __init__(self):
        self.buffer = deque()
        self.open_send_channels = 0
        self.open_receive_channels = 0
        self.not_empty = threading.Condition()

    def __enter__(self) -> Self:
        self.not_empty.acquire()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        if self.open_send_channels == 0 or self.open_receive_channels == 0:
            self.not_empty.notify_all()
        self.not_empty.release()


class SendChannel[T](_base.SendChannel[T]):
    def __init__(self, state: ChannelState[T]) -> None:
        self._state = state
        self._closed = False

    def clone(self):
        with self._state as state:
            if self._closed:
                raise ClosedResourceError("send channel is already closed")
            state.open_send_channels += 1
        return SendChannel(state)

    def put(self, item: T, /) -> None:
        checkpoint()
        with self._state as state:
            if self._closed:
                raise ClosedResourceError("send channel has been closed")
            state.buffer.append(item)
            state.not_empty.notify()

    def close(self) -> None:
        with self._state as state:
            if not self._closed:
                self._closed = True
                state.open_send_channels -= 1


class ReceiveChannel[T](_base.ReceiveChannel[T]):
    def __init__(self, state: ChannelState[T]) -> None:
        self._state = state
        self._closed = False

    def clone(self):
        with self._state as state:
            if self._closed:
                raise ClosedResourceError("receive channel is already closed")
            state.open_receive_channels += 1
        return ReceiveChannel(state)

    def get(self) -> T:
        while True:
            if self._closed:
                raise ClosedResourceError("receive channel has been closed")
            checkpoint()
            try:
                return self._state.buffer.popleft()
            except IndexError:
                with self._state as state:
                    if state.open_send_channels == 0:
                        raise EndOfChannel("no more senders")
                    state.not_empty.wait(timeout=CHECK_INTERVAL)

    def close(self) -> None:
        with self._state as state:
            if not self._closed:
                self._closed = True
                state.open_receive_channels -= 1


class ThreadExecutor[T]:
    # @staticmethod
    # def create_queue() -> tuple[SendChannel[Any], ReceiveChannel[Any]]:
    #     return channel()
    #
    # @staticmethod
    # def create_event() -> Event:
    #     return threading.Event()

    @classmethod
    @contextmanager
    def create(cls, handler_factory: Callable[[], HandlerManager[T]], /) -> Iterator[ThreadExecutor[T]]:
        # As always, order matters: handler factory should be closed only after all the tasks are done
        with handler_factory() as handler, task_group(thread_pool=None) as tg:
            # TODO Thread pool, in most of the cases we know the max concurrency
            yield cls(handler, tg)

    def __init__(self, handler: Handler[T], tg: TaskGroup) -> None:
        self._handler = handler
        self._tg = tg

    # TODO Rename to "process_soon"
    def start(self, item: T, /) -> None:
        self._tg.start_soon(self._handler, item)

    @property
    def scope(self) -> CancelScope:
        return self._tg.scope
