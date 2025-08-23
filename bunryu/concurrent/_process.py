from __future__ import annotations

import dataclasses as dc
import multiprocessing as mp
import multiprocessing.synchronize as mp_types
import time
from contextlib import contextmanager
from multiprocessing import connection
from multiprocessing.connection import Connection as SharedConnection
from multiprocessing.sharedctypes import Synchronized as SharedValue

from . import _base, threadtools
from ._base import CHECK_INTERVAL, BrokenResourceError, ClosedResourceError, EndOfChannel, checkpoint, wait_forever, \
    CancelScope, is_cancelled


@dc.dataclass(slots=True)
class SharedCancelScope:  # Child processes should use this scope as the root scope
    _lock: mp_types.RLock
    _cancel_called: SharedValue[bool]
    _condition: mp_types.Condition

    def __init__(self):
        ctx = mp.get_context()
        self._lock = ctx.RLock()
        # TODO Check bool typecode
        self._cancel_called = ctx.Value("b", False, lock=self._lock)
        self._condition = ctx.Condition(self._lock)

    def cancel_called(self) -> bool:
        return self._cancel_called.value


@contextmanager
def shared_cancel_scope():
    def observe_parent_cancellation():
        try:
            with CancelScope.activate(observer_scope):
                wait_forever()
        finally:
            if is_cancelled():
                with shared_scope._lock:
                    shared_scope._cancel_called.value = True
                    shared_scope._condition.notify_all()

    shared_scope = SharedCancelScope()
    observer_scope = CancelScope()
    with threadtools.task_group() as tg:
        tg.start(observe_parent_cancellation)
        yield shared_scope
        observer_scope.cancel()


@dc.dataclass(slots=True)
class ChannelState:
    open_send_channels: SharedValue
    open_receive_channels: SharedValue
    _lock: mp_types.RLock

    def __init__(self):
        ctx = mp.get_context()
        self._lock = ctx.RLock()
        self.open_send_channels = ctx.Value("i", 0, lock=self._lock)
        self.open_receive_channels = ctx.Value("i", 0, lock=self._lock)

    def __enter__(self) -> ChannelState:
        self._lock.acquire()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self._lock.release()


# Unbounded channel for sending and receiving items of type T.
class Channel[T](_base.Channel[T]):
    def __init__(self):
        ctx = mp.get_context()
        self._reader, self._writer = connection.Pipe(duplex=False)
        self._rlock, self._wlock = ctx.Lock(), ctx.Lock()
        self._state = ChannelState()

    def open_receiver(self) -> ReceiveChannel[T]:
        with self._state as state:
            state.open_receive_channels.value += 1
        return ReceiveChannel(self._reader, self._rlock, self._state)

    def open_sender(self) -> SendChannel[T]:
        with self._state as state:
            state.open_send_channels.value += 1
        return SendChannel(self._writer, self._wlock, self._state)


class SendChannel[T](_base.SendChannel[T]):
    def __init__(self, conn: SharedConnection, lock: mp_types.Lock, state: ChannelState):
        self._conn = conn
        self._lock = lock
        self._state = state
        self._closed = False

    def put(self, item: T, /) -> None:
        while True:
            checkpoint()
            if self._lock.acquire(timeout=CHECK_INTERVAL):
                try:
                    if self._closed:
                        raise ClosedResourceError("send channel has been closed")
                    self._conn.send(item)
                    return
                except Exception as e:
                    raise BrokenResourceError("send channel is broken") from e
                finally:
                    self._lock.release()

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            with self._state as state:
                state.open_send_channels.value -= 1
                if state.open_send_channels.value == 0:
                    self._conn.close()


class ReceiveChannel[T](_base.ReceiveChannel[T]):
    def __init__(self, conn: SharedConnection, lock: mp_types.Lock, state: ChannelState):
        self._state = state
        self._conn = conn
        self._lock = lock
        self._closed = False

    def get(self) -> T:
        while True:
            checkpoint()
            timeout = CHECK_INTERVAL
            deadline = time.monotonic() + timeout
            if self._lock.acquire(timeout=timeout):
                try:
                    if self._closed:
                        raise ClosedResourceError("receive channel has been closed")
                    timeout = deadline - time.monotonic()
                    if not self._conn.poll(timeout=timeout):
                        continue
                    item = self._conn.recv()
                    return item
                except EOFError:
                    raise EndOfChannel("no more senders") from None
                except Exception as e:
                    raise BrokenResourceError("receive channel is broken") from e
                finally:
                    self._lock.release()

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            with self._state as state:
                state.open_receive_channels.value -= 1
                if state.open_receive_channels.value == 0:
                    self._conn.close()
