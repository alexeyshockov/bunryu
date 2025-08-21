from __future__ import annotations

import dataclasses as dc
import threading
from collections import deque
from typing import Self

from . import _base
from ._base import ClosedResourceError, EndOfChannel, checkpoint, CHECK_INTERVAL


@dc.dataclass(slots=True)
class ChannelState[T]:
    buffer: deque[T]  # Thread-safe
    open_send_channels: int
    open_receive_channels: int
    not_empty: threading.Condition
    _lock: threading.RLock

    def __init__(self):
        self.buffer = deque()
        self.open_send_channels = 0
        self.open_receive_channels = 0
        self._lock = threading.RLock()
        self.not_empty = threading.Condition(self._lock)

    def __enter__(self) -> Self:
        self._lock.acquire()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        if self.open_send_channels == 0 or self.open_receive_channels == 0:
            self.not_empty.notify_all()
        self._lock.release()


class Channel[T](_base.Channel[T]):
    def __init__(self):
        self._state = ChannelState[T]()
        
    def open_receiver(self) -> ReceiveChannel[T]:
        with self._state as state:
            state.open_receive_channels += 1
            return ReceiveChannel(state)
    
    def open_sender(self) -> SendChannel[T]:
        with self._state as state:
            state.open_send_channels += 1
            return SendChannel(state)


class SendChannel[T](_base.SendChannel[T]):
    def __init__(self, state: ChannelState[T]) -> None:
        self._state = state
        self._closed = False
        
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
