from unittest import mock

from paasta_tools.contrib import add_to_deploy_queue
from paasta_tools.utils import SystemPaastaConfig


def make_config(use_zk_queue: bool = True) -> SystemPaastaConfig:
    return SystemPaastaConfig(
        {
            "cluster": "cluster",
            "zookeeper": "zk://zk-hosts",
            "deployd_use_zk_queue": use_zk_queue,
            "deployd_zk_queue_path": "/test-queue",
        },
        "/etc/paasta",
    )


def test_manual_enqueue_validates_and_writes_targeted_instance() -> None:
    with mock.patch(
        "paasta_tools.contrib.add_to_deploy_queue.load_system_paasta_config",
        autospec=True,
        return_value=make_config(),
    ), mock.patch(
        "paasta_tools.contrib.add_to_deploy_queue.get_service_instance_list_no_cache",
        autospec=True,
    ) as list_instances, mock.patch(
        "paasta_tools.contrib.add_to_deploy_queue.KazooClient", autospec=True
    ) as client_class, mock.patch(
        "paasta_tools.contrib.add_to_deploy_queue.ZKDelayDeadlineQueue", autospec=True
    ) as queue_class, mock.patch(
        "paasta_tools.contrib.add_to_deploy_queue.time.time",
        autospec=True,
        return_value=100,
    ):
        list_instances.return_value = [("universe", "c137")]
        result = add_to_deploy_queue.main(
            ["universe.c137", "--instance-type=kubernetes", "--soa-dir=/soa"]
        )

    assert result == 0
    list_instances.assert_called_once_with(
        service="universe",
        instance_type="kubernetes",
        cluster="cluster",
        soa_dir="/soa",
    )
    client_class.assert_called_once_with(hosts="zk-hosts")
    queue_class.assert_called_once_with(
        client=client_class.return_value, path="/test-queue"
    )
    queued = queue_class.return_value.put.call_args.args[0]
    assert queued.service == "universe"
    assert queued.instance == "c137"
    assert queued.instance_type == "kubernetes"
    assert queued.wait_until == 100
    client_class.return_value.stop.assert_called_once_with()
    client_class.return_value.close.assert_called_once_with()


def test_manual_enqueue_rejects_in_memory_queue() -> None:
    with mock.patch(
        "paasta_tools.contrib.add_to_deploy_queue.load_system_paasta_config",
        autospec=True,
        return_value=make_config(use_zk_queue=False),
    ), mock.patch(
        "paasta_tools.contrib.add_to_deploy_queue.KazooClient", autospec=True
    ) as client_class:
        assert add_to_deploy_queue.main(["universe.c137"]) == 2
    client_class.assert_not_called()


def test_manual_enqueue_rejects_unknown_instance() -> None:
    with mock.patch(
        "paasta_tools.contrib.add_to_deploy_queue.load_system_paasta_config",
        autospec=True,
        return_value=make_config(),
    ), mock.patch(
        "paasta_tools.contrib.add_to_deploy_queue.get_service_instance_list_no_cache",
        autospec=True,
        return_value=[],
    ), mock.patch(
        "paasta_tools.contrib.add_to_deploy_queue.KazooClient", autospec=True
    ) as client_class:
        assert add_to_deploy_queue.main(["universe.missing"]) == 1
    client_class.assert_not_called()
