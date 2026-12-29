from typing import Iterator
from unittest import mock

import pytest

from paasta_tools.deployd.common import ServiceInstance
from paasta_tools.deployd.workers import PaastaDeployWorker
from paasta_tools.utils import SystemPaastaConfig


def make_si(
    failures: int = 0, instance_type: str = "eks", processed_count: int = 0
) -> ServiceInstance:
    return ServiceInstance(
        service="universe",
        instance="c137",
        watcher="test",
        bounce_by=50,
        wait_until=50,
        enqueue_time=90,
        bounce_start_time=80,
        failures=failures,
        processed_count=processed_count,
        instance_type=instance_type,
    )


@pytest.fixture
def worker() -> Iterator[PaastaDeployWorker]:
    config = SystemPaastaConfig(
        {
            "cluster": "cluster",
            "deployd_max_service_instance_failures": 3,
            "deployd_worker_failure_backoff_factor": 30,
            "deployd_worker_max_backoff": 300,
        },
        "/etc/paasta",
    )
    with mock.patch(
        "paasta_tools.deployd.workers.KubeClient", autospec=True
    ) as kube_client:
        worker = PaastaDeployWorker(
            worker_number=1,
            instances_to_bounce=mock.Mock(),
            config=config,
            metrics_provider=mock.Mock(),
            soa_dir="/soa",
        )
        worker.kube_client = kube_client.return_value
        yield worker


@pytest.mark.parametrize(
    ("instance_type", "expected_eks"), [("eks", True), ("kubernetes", False)]
)
def test_process_service_instance_uses_targeted_skj_apis(
    worker: PaastaDeployWorker, instance_type: str, expected_eks: bool
) -> None:
    service_instance = make_si(instance_type=instance_type)
    config = mock.Mock()
    config.get_namespace.return_value = "paasta"
    configs = [(True, config)]
    overrides = {"universe": {"c137": {"min_instances": 2}}}

    with mock.patch(
        "paasta_tools.deployd.workers.get_service_instances_with_valid_names",
        autospec=True,
    ) as valid_names, mock.patch(
        "paasta_tools.deployd.workers.get_kubernetes_deployment_config", autospec=True
    ) as get_configs, mock.patch(
        "paasta_tools.deployd.workers.ensure_namespace", autospec=True
    ) as ensure_namespace, mock.patch(
        "paasta_tools.deployd.workers.get_hpa_overrides", autospec=True
    ) as get_overrides, mock.patch(
        "paasta_tools.deployd.workers.setup_kube_deployments", autospec=True
    ) as setup_deployments:
        valid_names.return_value = [("universe", "c137", "git", "config")]
        get_configs.return_value = configs
        get_overrides.return_value = overrides
        setup_deployments.return_value = True

        assert worker.process_service_instance(service_instance)

    valid_names.assert_called_once_with(["universe.c137"])
    get_configs.assert_called_once_with(
        service_instances_with_valid_names=valid_names.return_value,
        cluster="cluster",
        soa_dir="/soa",
        eks=expected_eks,
    )
    ensure_namespace.assert_called_once_with(worker.kube_client, namespace="paasta")
    get_overrides.assert_called_once_with(worker.kube_client)
    setup_deployments.assert_called_once_with(
        kube_client=worker.kube_client,
        cluster="cluster",
        service_instance_configs_list=configs,
        rate_limit=0,
        soa_dir="/soa",
        metrics_interface=worker.metrics,
        eks=expected_eks,
        hpa_overrides=overrides,
        raise_on_error=True,
    )


def test_process_service_instance_propagates_skj_failure(
    worker: PaastaDeployWorker,
) -> None:
    with mock.patch(
        "paasta_tools.deployd.workers.get_service_instances_with_valid_names",
        autospec=True,
    ) as valid_names, mock.patch(
        "paasta_tools.deployd.workers.get_kubernetes_deployment_config", autospec=True
    ) as get_configs, mock.patch(
        "paasta_tools.deployd.workers.get_hpa_overrides", autospec=True
    ), mock.patch(
        "paasta_tools.deployd.workers.setup_kube_deployments", autospec=True
    ) as setup_deployments:
        valid_names.return_value = [("universe", "c137", "git", "config")]
        get_configs.return_value = [(False, None)]
        setup_deployments.return_value = True
        assert not worker.process_service_instance(make_si())


def test_success_consumes_entry_without_retry(worker: PaastaDeployWorker) -> None:
    service_instance = make_si()
    with mock.patch.object(
        worker, "process_service_instance", autospec=True, return_value=True
    ):
        worker.handle_service_instance(service_instance)
    worker.instances_to_bounce.put.assert_not_called()
    worker.metrics.create_counter.assert_called_once_with(
        "reconcile_success",
        service="universe",
        instance="c137",
        instance_type="eks",
        paasta_cluster="cluster",
    )


def test_failure_enqueues_exponential_backoff(worker: PaastaDeployWorker) -> None:
    service_instance = make_si()
    with mock.patch.object(
        worker, "process_service_instance", autospec=True, return_value=False
    ), mock.patch(
        "paasta_tools.deployd.workers.time.time", autospec=True, return_value=100
    ):
        worker.handle_service_instance(service_instance)

    worker.instances_to_bounce.put.assert_called_once_with(
        service_instance._replace(
            watcher="Worker1",
            bounce_by=160,
            wait_until=160,
            enqueue_time=100,
            failures=1,
            processed_count=1,
        )
    )


def test_exception_is_retried_without_killing_worker(
    worker: PaastaDeployWorker,
) -> None:
    with mock.patch.object(
        worker,
        "process_service_instance",
        autospec=True,
        side_effect=RuntimeError("Kubernetes unavailable"),
    ):
        worker.handle_service_instance(make_si())
    assert worker.instances_to_bounce.put.call_count == 1


def test_failure_limit_drops_entry_for_periodic_cron(
    worker: PaastaDeployWorker,
) -> None:
    with mock.patch.object(
        worker, "process_service_instance", autospec=True, return_value=False
    ):
        worker.handle_service_instance(make_si(failures=2))
    worker.instances_to_bounce.put.assert_not_called()
    assert any(
        call.args[0] == "reconcile_dropped"
        for call in worker.metrics.create_counter.call_args_list
    )
