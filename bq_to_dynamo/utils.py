import logging
from collections.abc import Collection
from queue import ShutDown
from threading import Thread

logger = logging.getLogger("bq_to_dynamo")


class WorkerThread(Thread):
    def __init__(self, type_name: str, *, target=None, name=None, args=(), kwargs=None, daemon=None):
        super().__init__(name=name or type_name, daemon=daemon, target=target, args=args, kwargs=kwargs)
        self._type_name = type_name
        self.exception: Exception | None = None

    def run(self):
        try:
            super().run()
        except ShutDown:
            logger.info(f"Queue has been closed, exiting {self._type_name}")
        except Exception as e:
            self.exception = e  # Will be reraised by the pool


def any_threads_alive(workers: Collection[WorkerThread]) -> bool:
    exceptions = [worker.exception for worker in workers if worker.exception]
    if exceptions:
        raise ExceptionGroup("Unhandled exception(s) in workers", exceptions)
    return any(c.is_alive() for c in workers)
