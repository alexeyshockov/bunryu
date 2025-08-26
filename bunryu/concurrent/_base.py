from __future__ import annotations

import contextvars
import dataclasses as dc
import random
import signal
import sys
import threading
import time
from collections import deque
from collections.abc import Iterable, Iterator, Callable
from concurrent.futures import Future
from concurrent.futures import wait as wait_futures
from contextlib import contextmanager, AbstractContextManager
from math import inf
from typing import Any, Protocol, Self, overload

CHECK_INTERVAL = 0.1  # Seconds, wait time between cancellation checks

DEADLINE_CHECK_INTERVAL = 0.01  # Seconds, how often to check for deadline expiry


class Clock(Protocol):
    def current_time(self) -> float: ...


class SystemClock(Clock):
    def current_time(self) -> float:
        # See:
        #  - https://github.com/python-trio/trio/issues/33
        #  - https://github.com/python-trio/trio/issues/1586
        return time.monotonic()


_clock = SystemClock()


class EventView(Protocol):
    def is_set(self) -> bool: ...

    def wait(self, *, timeout: float | None = None) -> bool:
        """Block as long as the internal flag is false and the timeout, if given, has not expired."""
        ...


class Event(EventView, Protocol):
    def set(self): ...


class FutureView[T](Protocol):
    def result(self, *, timeout: float | None = None) -> T: ...

    def exception(self, *, timeout: float | None = None) -> BaseException | None: ...

    def done(self) -> bool: ...


# Simple version of open_signal_receiver from Trio/AnyIO
@contextmanager
def open_signal_receiver(*signals: int) -> Iterator[Iterable[int]]:
    received = deque()
    original_handlers = {}
    def handler(signum, frame):
        received.append(signum)

    def receiver():
        while True:
            try:
                while True:
                    yield received.popleft()
            except IndexError:
                wait(CHECK_INTERVAL)

    try:
        for sig in signals:
            original_handlers[sig] = signal.signal(sig, handler)
        yield receiver()
    finally:
        for sig in signals:
            signal.signal(sig, original_handlers[sig])


# class CancelableEventView(Event):
#     def __init__(self, source: Event) -> None:
#         super().__init__()
#         self._source = source
#
#     def set(self) -> None:
#         self._source.set()
#
#     def is_set(self) -> bool:
#         return self._source.is_set()
#
#     def wait(self, *, timeout: float | None = None) -> bool:
#         duration = timeout if timeout is not None else inf
#         start_time = _clock.current_time()
#         while duration > 0:
#             checkpoint()
#             if self._source.wait(timeout=duration):
#                 checkpoint()
#                 return True  # Event was set
#             duration -= _clock.current_time() - start_time
#         return False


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

    def clone(self) -> ReceiveChannel[T]: ...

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

    def clone(self) -> SendChannel[T]: ...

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


# Stack (LIFO) of active cancel scopes
_cancel_scopes: contextvars.ContextVar[CancelStack | None] = contextvars.ContextVar("_cancel_scopes", default=None)


def is_cancelled() -> bool:
    if cs := _cancel_scopes.get():
        return cs.cancelled
    return False


def checkpoint() -> None:
    if cs := _cancel_scopes.get():
        cs.checkpoint()


@overload
def wait(duration: float, /) -> None: ...


@overload
def wait(duration_min: float, duration_max: float, /) -> None: ...


def wait(duration_min: float, duration_max: float | None = None) -> None:
    duration = duration_min if duration_max is None else random.uniform(duration_min, duration_max)
    if cs := _cancel_scopes.get():
        cs.wait(duration)
    else:
        time.sleep(duration)


# To set a timeout use a cancel scope (move_on_after, etc.)
# Useful in combination with concurrent.notify_all()
def wait_for(predicate: Callable[[], bool], /) -> None:
    if cs := _cancel_scopes.get():
        cs.wait_for(predicate)
    else:
        while not predicate():
            time.sleep(CHECK_INTERVAL)


def wait_forever() -> None:
    if cs := _cancel_scopes.get():
        cs.wait_til_canceled()
    else:
        while True:  # Sounds like a logical error if we end up here
            time.sleep(1)


# Useful in combination with concurrent.wait_for()
def notify_all() -> None:
    if cs := _cancel_scopes.get():
        cs.notify_changed()



class TaskCancelled(Exception):
    def __init__(self, scope: CancelScope) -> None:
        super().__init__("task execution was cancelled")
        self.scope = scope


@dc.dataclass(slots=True, unsafe_hash=True)  # Actually immutable
class EnteredScope:
    scope: CancelScope
    entered_at: float

    def __init__(self, scope: CancelScope) -> None:
        self.scope = scope
        self.entered_at = _clock.current_time()


@dc.dataclass(slots=True)
class CancelStack:
    _scopes: tuple[EnteredScope, ...]
    _changed: threading.Condition = dc.field(repr=False)

    def __init__(self, root_scope: CancelScope) -> None:
        super().__init__()
        self._scopes = (EnteredScope(root_scope),)
        self._changed = threading.Condition()

    def __add__(self, scope: CancelScope) -> CancelStack:
        return dc.replace(self, _scopes=(EnteredScope(scope),) + self._scopes)

    def notify_changed(self) -> None:
        with self._changed:
            self._changed.notify_all()

    @property
    def cancelled(self) -> bool:
        try:
            self.checkpoint()
            return False
        except TaskCancelled:
            return True

    def checkpoint(self) -> None:
        now = _clock.current_time()
        for es in self._scopes:
            if (es.entered_at + es.scope._relative_deadline) <= now:
                es.scope.cancel()  # TODO Run a separate thread for it
            if es.scope.cancel_called:
                raise TaskCancelled(es.scope)
            if es.scope._shield:
                break

    def wait(self, duration: float) -> None:
        checkpoint()
        if duration <= 0:
            return
        start_time = _clock.current_time()
        while duration > 0:
            with self._changed:
                if self._changed.wait(timeout=duration):
                    checkpoint()
            duration -= _clock.current_time() - start_time

    def wait_for(self, predicate: Callable[[], bool]) -> None:
        checkpoint()
        # We cannot simply use threading.Condition.wait_for() because we need to checkpoint() periodically
        while not predicate():
            with self._changed:
                if self._changed.wait(timeout=CHECK_INTERVAL):
                    checkpoint()  #

    def wait_til_canceled(self) -> None:
        checkpoint()
        with self._changed:
            self._changed.wait()
            checkpoint()


# See:
#  - https://vorpus.org/blog/timeouts-and-cancellation-for-humans
#  - https://trio.readthedocs.io/en/stable/reference-core.html#trio.CancelScope
class CancelScope:
    @staticmethod
    @contextmanager
    def activate(scope: CancelScope) -> Iterator[CancelScope]:
        if scope._current_stack:
            raise RuntimeError("Cannot enter an already active cancel scope")
        if scopes := _cancel_scopes.get():
            current_stack = scopes + scope
        else:
            current_stack = CancelStack(scope)
        scope._current_stack = current_stack
        prev_scopes_state = _cancel_scopes.set(current_stack)
        try:
            yield scope
        except TaskCancelled as exc:
            scope._cancelled_caught = exc.scope is scope
            if not scope._cancelled_caught:
                raise
        finally:
            _cancel_scopes.reset(prev_scopes_state)
            scope._current_stack = None

    def __init__(self, *, relative_deadline: float = inf, shield: bool = False) -> None:
        super().__init__()
        self._relative_deadline = relative_deadline
        self._shield = shield
        self._cancel_called: bool = False
        self._cancelled_caught: bool = False

        self._current_stack: CancelStack | None = None  # Scope is active if not None

    def cancel(self) -> None:
        self._cancel_called = True
        if self._current_stack:
            self._current_stack.notify_changed()

    @property
    def cancel_called(self) -> bool:
        """Whether cancel() was called or deadline elapsed."""
        return self._cancel_called

    @property
    def cancelled_caught(self) -> bool:
        return self._cancelled_caught


def move_on_after(seconds: float, /, shield: bool = False) -> AbstractContextManager[CancelScope]:
    scope = CancelScope(relative_deadline=seconds, shield=shield)
    return CancelScope.activate(scope)


@contextmanager
def ensure_tasks_completion(tg_scope: CancelScope, tg_tasks: Iterable[Future[Any]]) -> Iterator[None]:
    def wait_tasks() -> Iterable[BaseException]:
        wait_futures(tg_tasks)
        for f in tg_tasks:  # Should only contain failed tasks at this point
            if thread_exc := f.exception():
                yield thread_exc

    def exc_groups(*exceptions: BaseException) -> tuple[BaseExceptionGroup | None, BaseExceptionGroup | None]:
        if not exceptions:
            return None, None
        return BaseExceptionGroup("unhandled exceptions in a task group", exceptions).split(TaskCancelled)

    try:
        yield
    except TaskCancelled:
        _, errors = exc_groups(*wait_tasks())
        if errors:
            raise errors from None
        else:
            raise
    except BaseException as exc:
        tg_scope.cancel()
        _, errors = exc_groups(exc, *wait_tasks())
        assert errors
        raise errors from None
    else:
        cancellations, errors = exc_groups(*wait_tasks())
        if errors:
            raise errors from None
        if cancellations:
            raise cancellations.exceptions[0]  # Or just call checkpoint() and expect it to raise?..
