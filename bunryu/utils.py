from typing import Protocol


class QueueReader[T](Protocol):
    def get(self) -> T: ...


class QueueWriter[T](Protocol):
    def put(self, item: T, /) -> None: ...

    # TODO shutdown(), with queue.ShutDown exception...
    # def close(self) -> None: ...


class EventView(Protocol):
    def is_set(self) -> bool: ...

    def wait(self, *, timeout: float | None = None) -> bool: ...

    """Block as long as the internal flag is false and the timeout, if given, has not expired."""


class Event(EventView, Protocol):
    def set(self): ...
