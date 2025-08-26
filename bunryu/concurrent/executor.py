from __future__ import annotations

import os
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

from . import threadtools
from ._base import CancelScope, Channel, Event

__all__ = ["ThreadExecutor"]

from ..flow import HandlerManager, Handler

CPU_COUNT = os.cpu_count() or 1


# Work item of T should be:
#  - picklable (e.g. not a lambda or a local function)
#  - value type (object == pickle.loads(pickle.dumps(object)))
#  - relatively small (e.g. not a large image, but a URL to it or a local path)

# Handler factory should be:
#  - picklable (e.g. not a lambda or a local function), so it can be sent to another process


class ThreadExecutor[T]:
    @staticmethod
    def create_queue() -> Channel[Any]:
        return threadtools.channel()

    @staticmethod
    def create_event() -> Event:
        return threading.Event()

    @classmethod
    @contextmanager
    def create(cls, handler_factory: Callable[[], HandlerManager[T]], /) -> Iterator[ThreadExecutor[T]]:
        # As always, order matters: handler factory should be closed only after all the tasks are done
        with handler_factory() as handler, threadtools.task_group(thread_pool=None) as tg:
            yield cls(handler, tg)

    def __init__(self, handler: Handler[T], tg: threadtools.TaskGroup) -> None:
        self._handler = handler
        self._tg = tg

    def start(self, item: T, /) -> None:
        self._tg.start_soon(self._handler, item)

    @property
    def scope(self) -> CancelScope:
        return self._tg.scope
