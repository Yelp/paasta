import time
from queue import Empty

import pytest

from paasta_tools.deployd.common import DelayDeadlineQueue
from paasta_tools.deployd.common import ServiceInstance
from paasta_tools.deployd.common import exponential_back_off


def make_si(
    wait_until: float,
    bounce_by: float,
    service: str = "service",
    instance: str = "instance",
) -> ServiceInstance:
    return ServiceInstance(
        service=service,
        instance=instance,
        bounce_by=bounce_by,
        wait_until=wait_until,
        watcher="test",
        enqueue_time=1.0,
        bounce_start_time=1.0,
    )


def test_exponential_back_off() -> None:
    assert exponential_back_off(0, 60, 2, 6000) == 60
    assert exponential_back_off(2, 60, 2, 6000) == 240
    assert exponential_back_off(99, 60, 2, 6000) == 6000


def test_empty_queue_honors_block_and_timeout() -> None:
    queue = DelayDeadlineQueue()
    with pytest.raises(Empty):
        with queue.get(block=False):
            pass

    start = time.monotonic()
    with pytest.raises(Empty):
        with queue.get(timeout=0.01):
            pass
    assert time.monotonic() - start >= 0.005


def test_waits_until_entry_is_available() -> None:
    queue = DelayDeadlineQueue()
    now = time.time()
    queue.put(make_si(wait_until=now + 100, bounce_by=now + 100))
    with pytest.raises(Empty):
        with queue.get(block=False):
            pass

    wait_until = time.time() + 0.02
    expected = make_si(wait_until=wait_until, bounce_by=wait_until)
    queue.put(expected)
    with queue.get(timeout=1) as actual:
        assert actual == expected
    assert time.time() >= wait_until


def test_available_entries_use_deadline_priority() -> None:
    queue = DelayDeadlineQueue()
    now = time.time()
    later_deadline = make_si(now - 1, now + 20, instance="later")
    first_deadline = make_si(now - 1, now + 10, instance="first")
    queue.put(later_deadline)
    queue.put(first_deadline)

    with queue.get(timeout=1) as actual:
        assert actual == first_deadline
    with queue.get(timeout=1) as actual:
        assert actual == later_deadline


def test_consumer_exception_requeues_without_suppressing_exception() -> None:
    queue = DelayDeadlineQueue()
    now = time.time()
    expected = make_si(now - 1, now)
    queue.put(expected)

    with pytest.raises(RuntimeError, match="try again"):
        with queue.get(timeout=1) as actual:
            assert actual == expected
            raise RuntimeError("try again")

    with queue.get(timeout=1) as actual:
        assert actual == expected
    with pytest.raises(Empty):
        with queue.get(block=False):
            pass


def test_service_instance_defaults_to_eks() -> None:
    assert make_si(1, 1).instance_type == "eks"
