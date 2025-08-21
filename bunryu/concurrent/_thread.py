from __future__ import annotations

import threading
from collections import deque, OrderedDict

from . import _base

import dataclasses as dc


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
