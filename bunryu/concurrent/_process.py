from __future__ import annotations

import multiprocessing as mp
import multiprocessing.synchronize as mp_types
import pickle
import queue
import time
from multiprocessing.connection import Connection as ProcessConnection

from . import _base

import dataclasses as dc


# class SimpleQueueReader[T]:
#     def __init__(self, q: mp.SimpleQueue[T]) -> None:
#         self._queue = q
#
#     def get(self, *, timeout: float | None = None) -> T:
#         if timeout is None:
#             return self._queue.get()
#
#         reader: ProcessConnection = self._queue._reader  # type: ignore[attr-defined] # noqa
#         rlock: mp_types.Lock = self._queue._rlock  # type: ignore[attr-defined] # noqa
#
#         deadline = time.monotonic() + timeout
#         if not rlock.acquire(timeout=timeout):
#             raise queue.Empty
#         try:
#             timeout = deadline - time.monotonic()
#             if not reader.poll(timeout):
#                 raise queue.Empty
#             res = reader.recv_bytes()
#         finally:
#             rlock.release()
#         return pickle.loads(res)


@dc.dataclass(slots=True)
class ChannelState[T]:
    buffer: deque[T] = dc.field(init=False, default_factory=deque)
    open_send_channels: int = dc.field(init=False, default=0)
    open_receive_channels: int = dc.field(init=False, default=0)
    # FIXME waiting_receivers, waiting_senders — simpler? Do we really need dict?
    # waiting_receivers: OrderedDict[threading.Event, MemoryObjectItemReceiver[T]] = dc.field(
    #     init=False, default_factory=OrderedDict
    # )
    # waiting_senders: OrderedDict[Event, T] = dc.field(
    #     init=False, default_factory=OrderedDict
    # )


# Unbounded channel for sending and receiving items of type T.
class Channel[T](_base.Channel[T]):
    pass  # FIXME Implement


class SendChannel(_base.SendChannel):
    pass  # FIXME Implement


class ReceiveChannel(_base.ReceiveChannel):
    pass  # FIXME Implement
