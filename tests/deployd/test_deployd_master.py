from typing import Iterator
from unittest import mock

import pytest

from paasta_tools.deployd.common import DelayDeadlineQueue
from paasta_tools.deployd.master import DeployDaemon
from paasta_tools.deployd.master import parse_args
from paasta_tools.deployd.queue import ZKDelayDeadlineQueue
from paasta_tools.utils import SystemPaastaConfig


def make_config(use_zk_queue: bool = False) -> SystemPaastaConfig:
    return SystemPaastaConfig(
        {
            "cluster": "cluster",
            "deployd_log_level": "INFO",
            "deployd_number_workers": 2,
            "deployd_use_zk_queue": use_zk_queue,
            "deployd_zk_queue_path": "/test-queue",
            "deployd_leader_path": "/test-leader",
        },
        "/etc/paasta",
    )


@pytest.fixture
def deployd() -> Iterator[DeployDaemon]:
    with mock.patch(
        "paasta_tools.deployd.master.get_metrics_interface", autospec=True
    ), mock.patch.object(DeployDaemon, "setup_logging", autospec=True):
        yield DeployDaemon(config=make_config(), soa_dir="/soa")


def test_zk_queue_is_default_for_canary_and_rollout() -> None:
    config = SystemPaastaConfig({}, "/etc/paasta")
    assert config.get_deployd_use_zk_queue() is True


def test_selects_in_memory_queue_when_explicitly_disabled(
    deployd: DeployDaemon,
) -> None:
    deployd.setup_instances_to_bounce()
    assert isinstance(deployd.instances_to_bounce, DelayDeadlineQueue)


def test_selects_persistent_zk_queue_when_enabled() -> None:
    with mock.patch(
        "paasta_tools.deployd.master.get_metrics_interface", autospec=True
    ), mock.patch.object(DeployDaemon, "setup_logging", autospec=True), mock.patch(
        "paasta_tools.deployd.master.ZKDelayDeadlineQueue", autospec=True
    ) as queue_class:
        daemon = DeployDaemon(config=make_config(use_zk_queue=True), soa_dir="/soa")
        daemon.zk = mock.Mock()
        daemon.setup_instances_to_bounce()

    assert daemon.instances_to_bounce == queue_class.return_value
    queue_class.assert_called_once_with(client=daemon.zk, path="/test-queue")


def test_run_uses_zookeeper_for_election_even_with_memory_queue(
    deployd: DeployDaemon,
) -> None:
    zk = mock.Mock()
    with mock.patch(
        "paasta_tools.deployd.master.ZookeeperPool", autospec=True
    ) as pool, mock.patch(
        "paasta_tools.deployd.master.PaastaLeaderElection", autospec=True
    ) as election_class:
        pool.return_value.__enter__.return_value = zk
        deployd.run()

    election_class.assert_called_once_with(
        zk, "/test-leader", mock.ANY, control=deployd.control
    )
    election_class.return_value.run.assert_called_once_with(deployd.startup)


def test_startup_does_not_enqueue_full_cluster(deployd: DeployDaemon) -> None:
    queue = mock.Mock(spec=ZKDelayDeadlineQueue)
    deployd.instances_to_bounce = queue
    with mock.patch.object(
        deployd, "start_watchers", autospec=True
    ) as start_watchers, mock.patch.object(
        deployd, "start_workers", autospec=True
    ) as start_workers, mock.patch.object(
        deployd, "main_loop", autospec=True
    ) as main_loop, mock.patch(
        "paasta_tools.deployd.master.QueueAndWorkerMetrics", autospec=True
    ):
        deployd.startup()

    start_watchers.assert_called_once_with()
    start_workers.assert_called_once_with()
    main_loop.assert_called_once_with()
    queue.put.assert_not_called()
    assert deployd.started
    assert not deployd.is_leader


def test_start_workers_uses_configured_local_pool(deployd: DeployDaemon) -> None:
    deployd.instances_to_bounce = mock.Mock()
    with mock.patch(
        "paasta_tools.deployd.master.PaastaDeployWorker", autospec=True
    ) as worker_class:
        deployd.start_workers()
    assert worker_class.call_count == 2
    assert all(call.kwargs["soa_dir"] == "/soa" for call in worker_class.call_args_list)


def test_start_watchers_passes_cluster_type_and_soa_dir(
    deployd: DeployDaemon,
) -> None:
    deployd.instances_to_bounce = mock.Mock()
    with mock.patch(
        "paasta_tools.deployd.master.SoaFileWatcher", autospec=True
    ) as watcher_class:
        watcher_class.return_value.is_ready = True
        deployd.start_watchers()

    watcher_class.assert_called_once_with(
        instances_to_bounce=deployd.instances_to_bounce,
        cluster="cluster",
        config=deployd.config,
        soa_dir="/soa",
        instance_type="eks",
    )
    watcher_class.return_value.start.assert_called_once_with()


def test_eks_cli_alias_and_kubernetes_override() -> None:
    assert parse_args(["--eks"]).instance_type == "eks"
    assert parse_args(["--instance-type=kubernetes"]).instance_type == "kubernetes"
