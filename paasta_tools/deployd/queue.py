import json
import time
import uuid
from contextlib import contextmanager
from queue import Empty
from threading import Condition
from typing import Any
from typing import Dict
from typing import Generator
from typing import Iterable
from typing import List
from typing import Optional
from typing import Set
from typing import Tuple

from kazoo.client import KazooClient
from kazoo.exceptions import NodeExistsError
from kazoo.exceptions import NoNodeError
from kazoo.protocol.states import WatchedEvent
from kazoo.protocol.states import ZnodeStat

from paasta_tools.deployd.common import DelayDeadlineQueueProtocol
from paasta_tools.deployd.common import ServiceInstance

DEPLOYD_QUEUE_ROOT = "/paasta-deployd-kubernetes-queue"
MAX_SLEEP_TIME = 3600


class ZKDelayDeadlineQueue(DelayDeadlineQueueProtocol):
    """A ZooKeeper-backed delayed/deadline queue with ephemeral entry locks.

    Entry data is persistent. A consumer creates an ephemeral lock before
    yielding an entry, then atomically deletes the entry and lock on success.
    If the consumer exits with an exception it releases only the lock, making
    the entry available again. If its ZooKeeper session disappears, the lock
    disappears while the persistent entry remains for another leader/worker.

    ZooKeeper makes handoff durable; it does not make workers distributed. The
    deployd leader still owns all local worker threads consuming this queue.
    """

    def __init__(self, client: KazooClient, path: str = DEPLOYD_QUEUE_ROOT) -> None:
        self.client = client
        self.id = uuid.uuid4().hex.encode()

        root_path = path.rstrip("/")
        self.locks_path = root_path + "/locks"
        self.entries_path = root_path + "/entries"
        for zk_path in (self.locks_path, self.entries_path):
            self.client.ensure_path(zk_path)

        self.local_state_condition = Condition()
        self.entry_nodes: List[str] = []
        self.locked_entry_nodes: Set[str] = set()
        self._update_local_state(None)

    def _update_local_state(self, event: Optional[WatchedEvent]) -> None:
        with self.local_state_condition:
            entry_nodes = self.client.retry(
                self.client.get_children,
                self.entries_path,
                watch=self._update_local_state,
            )
            self.entry_nodes = sorted(entry_nodes)
            self.locked_entry_nodes = set(
                self.client.retry(
                    self.client.get_children,
                    self.locks_path,
                    watch=self._update_local_state,
                )
            )
            self.local_state_condition.notify_all()

    @staticmethod
    def _format_timestamp(timestamp: float) -> str:
        if not isinstance(timestamp, (int, float)):
            raise TypeError(f"timestamp must be int or float, got {timestamp!r}")
        if not (0 < timestamp < 9999999999.9995):
            raise ValueError(
                f"timestamp must be between 0 and 9999999999.9995, got {timestamp}"
            )

        formatted = f"{timestamp:014.3f}"
        if len(formatted) != 14:
            raise ValueError(f"timestamp cannot be represented safely: {timestamp}")
        return formatted

    def put(self, si: ServiceInstance) -> None:
        bounce_by = self._format_timestamp(si.bounce_by)
        wait_until = self._format_timestamp(si.wait_until)

        self.client.create(
            f"{self.entries_path}/entry-{bounce_by}-{wait_until}-",
            value=self._serialize_si(si),
            sequence=True,
        )

    @staticmethod
    def _serialize_si(si: ServiceInstance) -> bytes:
        return json.dumps(si._asdict()).encode("utf-8")

    @contextmanager
    def get(
        self, block: bool = True, timeout: Optional[float] = None
    ) -> Generator[ServiceInstance, None, None]:
        if not block:
            timeout = 0.0
        timeout_timestamp = (
            time.time() + timeout if timeout is not None else float("inf")
        )

        entry: Optional[Tuple[bytes, ZnodeStat]] = None
        first_available_entry_node: Optional[str] = None
        with self.local_state_condition:
            while True:
                first_available_entry_node = self._get_first_available_entry_node()
                if first_available_entry_node is not None:
                    entry = self._lock_and_get_entry(first_available_entry_node)
                    if entry is not None:
                        break

                next_upcoming_wait_until = self._get_next_upcoming_wait_until()
                cond_wait_until = min(
                    timeout_timestamp,
                    next_upcoming_wait_until,
                    time.time() + MAX_SLEEP_TIME,
                )
                hit_timeout = not self.local_state_condition.wait(
                    timeout=max(0, cond_wait_until - time.time())
                )
                if hit_timeout and time.time() >= timeout_timestamp:
                    raise Empty()

        if entry is None or first_available_entry_node is None:
            raise Empty()
        entry_data, _ = entry

        try:
            yield self._parse_data(entry_data)
        except BaseException:
            self._release(first_available_entry_node)
            raise
        else:
            self._consume(first_available_entry_node)

    @staticmethod
    def _parse_data(entry_data: bytes) -> ServiceInstance:
        now = time.time()
        defaults: Dict[str, Any] = {
            "watcher": "unknown",
            "bounce_by": now,
            "wait_until": now,
            "enqueue_time": now,
            "bounce_start_time": now,
            "failures": 0,
            "processed_count": 0,
            # Fail closed for pre-Kubernetes entries, which had no type.
            "instance_type": "unknown",
        }
        si_dict = json.loads(entry_data.decode("utf-8"))
        merged = {**defaults, **si_dict}
        return ServiceInstance(**merged)  # type: ignore[arg-type]

    @staticmethod
    def _parse_entry_node(path: str) -> Tuple[float, float]:
        basename = path.split("/")[-1]
        _, priority, wait_until, _ = basename.split("-", maxsplit=3)
        return float(priority), float(wait_until)

    def _get_first_available_entry_node(self) -> Optional[str]:
        for entry_node in self.entry_nodes:
            if entry_node not in self.locked_entry_nodes:
                _, wait_until = self._parse_entry_node(entry_node)
                if wait_until <= time.time():
                    return entry_node
        return None

    def _get_next_upcoming_wait_until(self) -> float:
        next_upcoming_wait_until = float("inf")
        for entry_node in self.entry_nodes:
            if entry_node not in self.locked_entry_nodes:
                _, wait_until = self._parse_entry_node(entry_node)
                next_upcoming_wait_until = min(next_upcoming_wait_until, wait_until)
        return next_upcoming_wait_until

    def _lock_and_get_entry(self, entry_node: str) -> Optional[Tuple[bytes, ZnodeStat]]:
        lock_path = f"{self.locks_path}/{entry_node}"
        try:
            self.locked_entry_nodes.add(entry_node)
            self.client.create(lock_path, value=self.id, ephemeral=True)
        except NodeExistsError:
            self.locked_entry_nodes.add(entry_node)
            return None

        try:
            return self.client.get(f"{self.entries_path}/{entry_node}")
        except NoNodeError:
            self.locked_entry_nodes.discard(entry_node)
            try:
                self.client.delete(lock_path)
            except NoNodeError:
                pass
            return None

    def _consume(self, entry_node: str) -> None:
        # A lost session must not consume an entry now owned by someone else.
        if not self._holds_lock(entry_node):
            return
        with self.client.transaction() as transaction:
            transaction.delete(f"{self.locks_path}/{entry_node}")
            transaction.delete(f"{self.entries_path}/{entry_node}")

    def _holds_lock(self, entry_node: str) -> bool:
        lock_path = f"{self.locks_path}/{entry_node}"
        try:
            self.client.sync(lock_path)
            value, _ = self.client.retry(self.client.get, lock_path)
        except NoNodeError:
            return False
        return value == self.id

    def _release(self, entry_node: str) -> None:
        if not self._holds_lock(entry_node):
            return
        try:
            self.client.delete(f"{self.locks_path}/{entry_node}")
        except NoNodeError:
            pass
        with self.local_state_condition:
            self.locked_entry_nodes.discard(entry_node)
            self.local_state_condition.notify_all()

    def _get_all_unlocked_service_instances(
        self, fetch_service_instances: bool
    ) -> Iterable[Tuple[float, float, Optional[ServiceInstance]]]:
        results = []
        with self.local_state_condition:
            for entry_node in self.entry_nodes:
                if entry_node not in self.locked_entry_nodes:
                    deadline, wait_until = self._parse_entry_node(entry_node)
                    if fetch_service_instances:
                        data, _ = self.client.get(f"{self.entries_path}/{entry_node}")
                        si = self._parse_data(data)
                    else:
                        si = None
                    results.append((deadline, wait_until, si))
        return results

    def get_available_service_instances(
        self, fetch_service_instances: bool
    ) -> Iterable[Tuple[float, Optional[ServiceInstance]]]:
        now = time.time()
        for deadline, wait_until, si in self._get_all_unlocked_service_instances(
            fetch_service_instances
        ):
            if wait_until <= now:
                yield deadline, si

    def get_unavailable_service_instances(
        self, fetch_service_instances: bool
    ) -> Iterable[Tuple[float, float, Optional[ServiceInstance]]]:
        now = time.time()
        for deadline, wait_until, si in self._get_all_unlocked_service_instances(
            fetch_service_instances
        ):
            if wait_until > now:
                yield wait_until, deadline, si
