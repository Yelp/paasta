from unittest import mock

from paasta_tools.deployd.metrics import QueueAndWorkerMetrics


def test_queue_and_worker_metrics() -> None:
    provider = mock.Mock()
    provider.create_gauge.side_effect = lambda *args, **kwargs: mock.Mock()
    queue = mock.Mock()
    queue.get_available_service_instances.return_value = [(5, None), (20, None)]
    queue.get_unavailable_service_instances.return_value = [(30, 40, None)]
    worker = mock.Mock(busy=True, is_alive=mock.Mock(return_value=True))
    metrics = QueueAndWorkerMetrics(queue, [worker], "cluster", provider)

    with mock.patch(
        "paasta_tools.deployd.metrics.time.time", autospec=True, return_value=10
    ):
        metrics.run_once()

    metrics.instances_to_bounce_now_gauge.set.assert_called_once_with(2)
    metrics.instances_to_bounce_later_gauge.set.assert_called_once_with(1)
    metrics.instances_with_past_deadline_gauge.set.assert_called_once_with(1)
    metrics.max_time_past_deadline_gauge.set.assert_called_once_with(5)
    metrics.sum_time_past_deadline_gauge.set.assert_called_once_with(5)
    metrics.workers_busy_gauge.set.assert_called_once_with(1)
    metrics.workers_idle_gauge.set.assert_called_once_with(0)
    metrics.workers_dead_gauge.set.assert_called_once_with(0)
