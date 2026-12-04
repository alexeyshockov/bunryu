from __future__ import annotations

import dataclasses as dc
import inspect
from collections.abc import Callable, Generator, Iterable, Sequence
from contextlib import AbstractContextManager, ExitStack, contextmanager, nullcontext
from typing import Any, overload

type Handler[T] = Callable[[T], None]
type HandlerManager[T] = AbstractContextManager[Handler[T]]

type HandlerDecorator[T2, T] = Callable[[HandlerManager[T2]], HandlerManager[T]]
type _HandlerMiddleware[T2, T] = Callable[[Handler[T2]], HandlerManager[T]]
type HandlerMiddleware[T2, T] = Callable[[Handler[T2]], HandlerManager[T] | Generator[Handler[T], None, None]]

__all__ = ["Handler", "HandlerManager", "handler_manager", "handler_middleware", "map", "flatten", "buffer"]


@dc.dataclass(frozen=True, slots=True)
class HandlerPipeline[T2, T]:  # HandlerDecorator[T2, T]:
    middlewares: Sequence[_HandlerMiddleware[Any, Any]]

    @classmethod
    def from_decorator(cls, t: HandlerDecorator[T2, T]) -> HandlerPipeline[T2, T]:
        return cls([lambda next_h: t(nullcontext(next_h))])

    def __call__(self, next_hm: HandlerManager[T2]) -> HandlerManager[T]:  # Decorator
        @contextmanager
        def resolve():
            with ExitStack() as handler_stack:
                next_h: Handler[Any] = handler_stack.enter_context(next_hm)
                for m in self.middlewares:
                    next_h = handler_stack.enter_context(m(next_h))
                yield next_h

        return resolve()

    @overload
    def __rshift__(self, n: HandlerManager[T2]) -> HandlerManager[T]:
        """Resolve the pipeline."""

    @overload
    def __rshift__[T3](self, n: HandlerPipeline[T3, T2]) -> HandlerPipeline[T3, T2]: ...

    @overload
    def __rshift__[T3](self, n: HandlerDecorator[T3, T2]) -> HandlerPipeline[T3, T2]: ...

    def __rshift__(self, n: Any) -> Any:
        if isinstance(n, AbstractContextManager):  # Resolve the pipeline (apply)
            return self(n)
        np = n if isinstance(n, HandlerPipeline) else HandlerPipeline.from_decorator(n)
        return HandlerPipeline([*np.middlewares, *self.middlewares])  # Chain the pipelines


# Basically an alias of contextmanager decorator, but with more specific type hints
def handler_manager[**P, T](target: Callable[P, Generator[Handler[T]]], /) -> Callable[P, HandlerManager[T]]:
    assert inspect.isgeneratorfunction(target)
    hm = contextmanager(target)

    def decorator(*args: P.args, **kwargs: P.kwargs) -> HandlerManager[T]:
        return hm(*args, **kwargs)

    return decorator


def handler[T](target: Callable[[T], None], /) -> Callable[[], HandlerManager[T]]:
    return lambda: nullcontext(target)


def _handler_middleware[T2, T](m: HandlerMiddleware[T2, T], /) -> _HandlerMiddleware[T2, T]:
    return contextmanager(m) if inspect.isgeneratorfunction(m) else m  # type: ignore[return-value]


def handler_middleware[T2, T](target: HandlerMiddleware[T2, T], /) -> HandlerPipeline[T2, T]:
    return HandlerPipeline([_handler_middleware(target)])


# noinspection PyShadowingBuiltins
def map[T, T2](fn: Callable[[T], T2]) -> HandlerPipeline[T2, T]:
    @handler_middleware
    def decorator(next_h: Handler[T2]):
        def handler(item: T):
            next_h(fn(item))

        yield handler

    return decorator


def flatten[T]() -> HandlerPipeline[T, Iterable[T]]:
    @handler_middleware
    def decorator(next_h: Handler[T]):
        def handler(items: Iterable[T]):
            for item in items:
                next_h(item)

        yield handler

    return decorator


def buffer(max_size: int) -> HandlerPipeline[list[Any], Any]:
    @handler_middleware
    def decorator[T](next_h: Handler[list[T]]):
        items_buffer: list[T] = []

        def handler(item: T):
            nonlocal items_buffer
            items_buffer.append(item)
            if len(items_buffer) >= max_size:
                items = items_buffer
                items_buffer = []
                next_h(items)

        try:
            yield handler
        finally:
            if items_buffer:
                next_h(items_buffer)

    return decorator
