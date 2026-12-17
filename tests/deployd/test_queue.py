import json
import time
from queue import Empty
from typing import Iterator

import pytest
from zake.fake_client import FakeClient

from paasta_tools.deployd.common import ServiceInstance
from paasta_tools.deployd.queue import ZKDelayDeadlineQueue


def make_si(
    wait_until: float, bounce_by: float, instance_type: str = "eks"
) -> ServiceInstance:
    return ServiceInstance(
        service="service",
        instance="instance",
        bounce_by=bounce_by,
        wait_until=wait_until,
        watcher="watcher",
        enqueue_time=2.0,
        bounce_start_time=1.0,
        instance_type=instance_type,
    )


@pytest.fixture
def client() -> Iterator[FakeClient]:
    zk_client = FakeClient()
    zk_client.start()
    yield zk_client
    zk_client.stop()
    zk_client.close()


@pytest.fixture
def queue(client: FakeClient) -> ZKDelayDeadlineQueue:
    return ZKDelayDeadlineQueue(client, "/deployd-test")


def test_put_get_consumes_persistent_entry(
    queue: ZKDelayDeadlineQueue, client: FakeClient
) -> None:
    now = time.time()
    expected = make_si(now - 0.01, now, instance_type="kubernetes")
    queue.put(expected)

    with queue.get(timeout=1) as actual:
        assert actual == expected
        assert client.get_children("/deployd-test/locks")
        assert client.get_children("/deployd-test/entries")

    assert client.get_children("/deployd-test/locks") == []
    assert client.get_children("/deployd-test/entries") == []


def test_consumer_exception_releases_lock_and_preserves_entry(
    queue: ZKDelayDeadlineQueue,
) -> None:
    now = time.time()
    expected = make_si(now - 0.01, now)
    queue.put(expected)

    with pytest.raises(RuntimeError):
        with queue.get(timeout=1):
            raise RuntimeError("worker failed")

    with queue.get(timeout=1) as actual:
        assert actual == expected


def test_future_entry_does_not_block_indefinitely(
    queue: ZKDelayDeadlineQueue,
) -> None:
    now = time.time()
    queue.put(make_si(now + 100, now + 100))
    with pytest.raises(Empty):
        with queue.get(block=False):
            pass
    with pytest.raises(Empty):
        with queue.get(timeout=0.001):
            pass

    wait_until = time.time() + 0.02
    expected = make_si(wait_until, wait_until)
    queue.put(expected)
    with queue.get(timeout=1) as actual:
        assert actual == expected
    assert time.time() + 0.001 >= wait_until


def test_second_queue_cannot_take_locked_entry(
    queue: ZKDelayDeadlineQueue, client: FakeClient
) -> None:
    second_queue = ZKDelayDeadlineQueue(client, "/deployd-test")
    now = time.time()
    expected = make_si(now - 0.01, now)
    queue.put(expected)

    with pytest.raises(RuntimeError):
        with queue.get(timeout=1):
            second_queue._update_local_state(None)
            with pytest.raises(Empty):
                with second_queue.get(block=False):
                    pass
            raise RuntimeError("release without consuming")

    second_queue._update_local_state(None)
    with second_queue.get(timeout=1) as actual:
        assert actual == expected


def test_round_trip_preserves_instance_type(queue: ZKDelayDeadlineQueue) -> None:
    now = time.time()
    serialized = queue._serialize_si(make_si(now, now, instance_type="kubernetes"))
    assert queue._parse_data(serialized).instance_type == "kubernetes"


def test_legacy_entry_without_type_is_not_assumed_to_be_eks(
    queue: ZKDelayDeadlineQueue,
) -> None:
    now = time.time()
    entry = make_si(now, now)._asdict()
    del entry["instance_type"]
    assert queue._parse_data(json.dumps(entry).encode()).instance_type == "unknown"


@pytest.mark.parametrize("timestamp", [0, -1, 10000000000])
def test_invalid_timestamp_is_rejected(
    queue: ZKDelayDeadlineQueue, timestamp: float
) -> None:
    with pytest.raises(ValueError):
        queue._format_timestamp(timestamp)
