from __future__ import annotations

import threading
from collections import deque, OrderedDict
from contextlib import contextmanager
from typing import Any

from . import _base

import dataclasses as dc


@dc.dataclass(slots=True)
class ChannelState[T]:
    buffer: deque[T] = dc.field(init=False, default_factory=deque)  # Deque is thread-safe
    open_send_channels: int = dc.field(init=False, default=0)
    open_receive_channels: int = dc.field(init=False, default=0)


class Channel[T](_base.Channel[T]):
    def __init__(self):
        self._state = ChannelState[T]()
        self._lock = threading.Lock()
        self._not_empty = threading.Condition(self._lock)
        
    def open_receiver(self) -> ReceiveChannel[T]:
        with self._lock:
            self._state.open_receive_channels += 1
            return ReceiveChannel(self._state, self._lock, self._not_empty)
    
    def open_sender(self) -> SendChannel[T]:
        with self._lock:
            self._state.open_send_channels += 1
            return SendChannel(self._state, self._lock, self._not_empty)


class SendChannel[T](_base.SendChannel[T]):
    def __init__(self, state: ChannelState[T], lock: threading.Lock, not_empty: threading.Condition):
        self._state = state
        # self._lock = lock
        self._lock = self._not_empty = not_empty
        self._closed = False
        
    def put(self, item: T, /) -> None:
        with self._lock:
            if self._closed:
                raise _base.ClosedResourceError("cannot use a closed channel")
            self._state.buffer.append(item)
            self._not_empty.notify()
    
    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._closed = True
                self._state.open_send_channels -= 1
                # Notify all waiting receivers if no more senders
                if self._state.open_send_channels == 0:
                    self._not_empty.notify_all()


class ReceiveChannel[T](_base.ReceiveChannel[T]):
    def __init__(self, state: ChannelState[T], lock: threading.Lock, not_empty: threading.Condition):
        self._state = state
        self._lock = lock
        self._not_empty = not_empty
        self._closed = False
        
    def get(self) -> T:
        with self._lock:
            if self._closed:
                raise _base.ClosedResourceError("cannot use a closed channel")
            while len(self._state.buffer) == 0:
                if self._state.open_send_channels == 0:
                    raise _base.EndOfChannel("no more senders")
                self._not_empty.wait()
                if self._closed:
                    raise _base.ClosedResourceError("Channel was closed while waiting")

            return self._state.buffer.popleft()
    
    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._closed = True
                self._state.open_receive_channels -= 1
                # Wake up any waiting threads
                self._not_empty.notify_all()
