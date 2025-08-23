from __future__ import annotations

import contextvars
import random
import threading
import time
from collections.abc import Iterable, Iterator
from concurrent.futures import Future
from concurrent.futures import wait as wait_futures
from contextlib import AbstractContextManager, contextmanager
from typing import Any, Protocol, Self, overload

CHECK_INTERVAL = 0.1  # seconds, sleep time between cancellation checks


def enable_multiprocessing() -> None:
    import multiprocessing as mp

    mp.set_start_method("spawn")
    # TODO mp.Condition


# Unbounded queue (FIFO) for sending and receiving items of type T
class Channel[T](Protocol):
    def open_receiver(self) -> ReceiveChannel[T]: ...

    def open_sender(self) -> SendChannel[T]: ...


class ReceiveChannel[T](Protocol):
    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()

    def __iter__(self) -> Iterator[T]:
        while True:
            try:
                yield self.get()
            except EndOfChannel:
                break

    # Raises:
    # EndOfChannel – if the sender has been closed cleanly, and no more objects are coming. This is not an error condition.
    # ClosedResourceError – if you previously closed this ReceiveChannel object.
    # BrokenResourceError – if something has gone wrong, and the channel is broken.
    def get(self) -> T: ...

    def close(self): ...


class SendChannel[T](Protocol):
    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()

    # Raises:
    # BrokenResourceError – if something has gone wrong, and the channel is broken. For example, you may get this if the receiver has already been closed.
    # ClosedResourceError – if you previously closed this SendChannel object, or if another task closes it while send() is running.
    def put(self, item: T, /) -> None: ...

    def close(self) -> None: ...


class BrokenResourceError(Exception):
    pass


class ClosedResourceError(Exception):
    pass


class EndOfChannel(Exception):
    pass


class EventView(Protocol):
    def is_set(self) -> bool: ...

    def wait(self, *, timeout: float | None = None) -> bool:
        """Block as long as the internal flag is false and the timeout, if given, has not expired."""
        ...


class Event(EventView, Protocol):
    def set(self): ...


class FutureView[T](Protocol):
    @property
    def result(self, *, timeout: float | None = None) -> T: ...

    @property
    def exception(self, *, timeout: float | None = None) -> BaseException | None: ...

    def done(self) -> bool: ...

    # @property
    # def scope(self) -> CancelScope: ...


# FIFO queue of active cancel scopes
_cancel_scopes: contextvars.ContextVar[tuple[CancelScope, ...]] = contextvars.ContextVar("_cancel_scopes", default=())


def is_cancelled() -> bool:
    for cs in _cancel_scopes.get():
        if cs.cancel_called:
            return True
    return False


def checkpoint() -> None:
    for cs in _cancel_scopes.get():
        if cs.cancel_called:
            raise TaskCancelledError()


@overload
def wait(duration: float, /) -> None: ...


@overload
def wait(duration_min: float, duration_max: float, /) -> None: ...


# TODO Use threading.Condition
def wait(duration_min: float, duration_max: float | None = None) -> None:
    duration = duration_min if duration_max is None else random.uniform(duration_min, duration_max)
    if duration < 0:
        checkpoint()
    elif len(scopes := _cancel_scopes.get()) > 0:
        scope = scopes[0]
        iter_time = time.monotonic()
        end_time = iter_time + duration
        while iter_time < end_time:
            scope.wait_til_canceled(timeout=CHECK_INTERVAL)
            checkpoint()
            iter_time = time.monotonic()
    else:
        time.sleep(duration)  # No active cancel scope, just sleep


def wait_forever() -> None:
    if len(scopes := _cancel_scopes.get()) > 0:
        scope = scopes[0]
        while True:
            scope.wait_til_canceled(timeout=CHECK_INTERVAL)
            checkpoint()
    else:
        while True:  # Does not make sense, should not really happen...
            time.sleep(1)


class TaskCancelledError(Exception):
    def __init__(self) -> None:
        super().__init__("task execution was cancelled")


class CancelScope:
    @staticmethod
    @contextmanager
    def activate(scope: CancelScope) -> Iterator[CancelScope]:
        if scope._active:
            raise RuntimeError("Cannot enter an already active cancel scope")
        scope._active = True
        parent_scopes = _cancel_scopes.get()
        prev_scopes_token = _cancel_scopes.set((scope,) + parent_scopes)
        try:
            yield scope
        except TaskCancelledError:
            parent_cancel_called = any(ps.cancel_called for ps in parent_scopes)
            scope._cancelled_caught = scope.cancel_called and not parent_cancel_called
            if not scope._cancelled_caught:
                raise
        finally:
            _cancel_scopes.reset(prev_scopes_token)
            scope._active = False

    def __init__(self) -> None:
        super().__init__()
        self._active = False  # Whether the scope is entered or not
        self._cancelled = source or threading.Event()
        self._cancelled_caught = False

    # def wait_til_canceled(self, *, timeout: float | None = None) -> bool:
    #     return self._cancelled.wait(timeout=timeout)

    def cancel(self) -> None:
        if not self._cancelled.is_set():
            self._cancelled.set()

    @property
    def cancel_called(self) -> bool:
        return self._cancelled.is_set()

    @property
    def cancelled_caught(self) -> bool:
        return self._cancelled_caught


# def cancel_scope() -> AbstractContextManager[CancelScope]:
#     return CancelScope.activate(CancelScope())


@contextmanager
def ensure_tasks_completion(tg_scope: CancelScope, tg_tasks: Iterable[Future[Any]]) -> Iterator[None]:
    def wait_tasks() -> Iterable[BaseException]:
        wait_futures(tg_tasks)
        for f in tg_tasks:
            if thread_exc := f.exception():
                yield thread_exc

    def exc_group(*exceptions: BaseException) -> BaseExceptionGroup:
        return BaseExceptionGroup("Unhandled exceptions in a task group", exceptions)

    try:
        yield
    except TaskCancelledError:
        _, errors = exc_group(*wait_tasks()).split(TaskCancelledError)
        if errors:
            raise errors from None
        else:
            raise
    except BaseException as exc:
        tg_scope.cancel()
        _, errors = BaseExceptionGroup("Unhandled exceptions in a task group", [exc, *wait_tasks()]).split(
            TaskCancelledError
        )
        assert errors
        raise errors from None
    else:
        cancellations, errors = exc_group(*wait_tasks()).split(TaskCancelledError)
        if errors:
            raise errors from None
        if cancellations:
            raise TaskCancelledError()
