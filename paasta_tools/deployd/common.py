import logging
import time
from contextlib import contextmanager
from queue import Empty
from queue import PriorityQueue
from queue import Queue
from threading import Condition
from threading import Event
from threading import Thread
from typing import Any
from typing import Generator
from typing import Iterable
from typing import NamedTuple
from typing import Optional
from typing import Tuple

from typing_extensions import Protocol

from paasta_tools.metrics.metrics_lib import TimerProtocol

SUPPORTED_INSTANCE_TYPES = ("eks", "kubernetes")


class ReconcileTimers(NamedTuple):
    processed_by_worker: TimerProtocol
    setup_kubernetes: TimerProtocol
    reconcile_length: TimerProtocol


class ServiceInstance(NamedTuple):
    service: str
    instance: str
    watcher: str
    bounce_by: float
    wait_until: float
    enqueue_time: float
    bounce_start_time: float
    failures: int = 0
    processed_count: int = 0
    instance_type: str = "eks"


class PaastaThread(Thread):
    @property
    def log(self) -> logging.Logger:
        name = ".".join([type(self).__module__, type(self).__name__])
        return logging.getLogger(name)


class PaastaQueue(Queue[Any]):
    def __init__(self, name: str, *args: Any, **kwargs: Any) -> None:
        self.name = name
        super().__init__(*args, **kwargs)

    @property
    def log(self) -> logging.Logger:
        name = ".".join([type(self).__module__, type(self).__name__])
        return logging.getLogger(name)

    def put(self, item: Any, *args: Any, **kwargs: Any) -> None:
        self.log.debug(f"Adding {item} to {self.name} queue")
        super().put(item, *args, **kwargs)


def exponential_back_off(
    failures: int, factor: float, base: float, max_time: float
) -> float:
    seconds = factor * base**failures
    return min(seconds, max_time)


class DelayDeadlineQueueProtocol(Protocol):
    def put(self, si: ServiceInstance) -> None:
        ...

    @contextmanager
    def get(
        self, block: bool = True, timeout: Optional[float] = None
    ) -> Generator[ServiceInstance, None, None]:
        ...

    def get_available_service_instances(
        self, fetch_service_instances: bool
    ) -> Iterable[Tuple[float, Optional[ServiceInstance]]]:
        ...

    def get_unavailable_service_instances(
        self, fetch_service_instances: bool
    ) -> Iterable[Tuple[float, float, Optional[ServiceInstance]]]:
        ...


class DelayDeadlineQueue(DelayDeadlineQueueProtocol):
    """An in-memory queue ordered by deadline, with delayed availability.

    Entries are invisible to consumers until ``wait_until``. Available entries
    are returned in ``bounce_by`` order. Successfully yielding an entry consumes
    it; an exception from the consumer puts it back. This queue is deliberately
    process-local and is empty after a restart or leader failover.
    """

    def __init__(self) -> None:
        self.available_service_instances: PriorityQueue[
            Tuple[float, ServiceInstance]
        ] = PriorityQueue()
        self.unavailable_service_instances: PriorityQueue[
            Tuple[float, float, ServiceInstance]
        ] = PriorityQueue()

        self.unavailable_service_instances_modify = Condition()
        self.background_thread_started = Event()
        Thread(target=self.move_from_unavailable_to_available, daemon=True).start()
        self.background_thread_started.wait()

    @property
    def log(self) -> logging.Logger:
        name = ".".join([type(self).__module__, type(self).__name__])
        return logging.getLogger(name)

    def put(self, si: ServiceInstance) -> None:
        self.log.debug(
            f"adding {si.service}.{si.instance} to queue with wait_until "
            f"{si.wait_until} and bounce_by {si.bounce_by}"
        )
        with self.unavailable_service_instances_modify:
            self.unavailable_service_instances.put((si.wait_until, si.bounce_by, si))
            self.unavailable_service_instances_modify.notify()

    def move_from_unavailable_to_available(self) -> None:
        self.background_thread_started.set()
        with self.unavailable_service_instances_modify:
            while True:
                try:
                    while True:
                        (
                            wait_until,
                            bounce_by,
                            si,
                        ) = self.unavailable_service_instances.get_nowait()
                        if wait_until <= time.time():
                            self.available_service_instances.put_nowait((bounce_by, si))
                        else:
                            self.unavailable_service_instances.put_nowait(
                                (wait_until, bounce_by, si)
                            )
                            timeout = max(0, wait_until - time.time())
                            break
                except Empty:
                    timeout = None

                self.unavailable_service_instances_modify.wait(timeout=timeout)

    @contextmanager
    def get(
        self, block: bool = True, timeout: Optional[float] = None
    ) -> Generator[ServiceInstance, None, None]:
        bounce_by, si = self.available_service_instances.get(
            block=block, timeout=timeout
        )
        try:
            yield si
        except BaseException:
            self.available_service_instances.put((bounce_by, si))
            raise

    def get_available_service_instances(
        self, fetch_service_instances: bool
    ) -> Iterable[Tuple[float, Optional[ServiceInstance]]]:
        with self.available_service_instances.mutex:
            entries = list(self.available_service_instances.queue)
        return [
            (bounce_by, si if fetch_service_instances else None)
            for bounce_by, si in entries
        ]

    def get_unavailable_service_instances(
        self, fetch_service_instances: bool
    ) -> Iterable[Tuple[float, float, Optional[ServiceInstance]]]:
        with self.unavailable_service_instances.mutex:
            entries = list(self.unavailable_service_instances.queue)
        return [
            (wait_until, bounce_by, si if fetch_service_instances else None)
            for wait_until, bounce_by, si in entries
        ]
