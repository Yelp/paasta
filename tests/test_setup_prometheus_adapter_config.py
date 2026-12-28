from pathlib import Path
from types import SimpleNamespace
from typing import Dict
from typing import List
from unittest import mock

import pytest
import ruamel.yaml as yaml
from kubernetes.client import V1ConfigMap
from kubernetes.client import V1ObjectMeta
from kubernetes.client import V1Pod
from kubernetes.client import V1PodStatus
from kubernetes.client.rest import ApiException
from kubernetes.config import ConfigException

from paasta_tools.autoscaling.utils import MetricsProviderDict
from paasta_tools.kubernetes_tools import KubeClient
from paasta_tools.kubernetes_tools import KubernetesDeploymentConfig
from paasta_tools.long_running_service_tools import METRICS_PROVIDER_ACTIVE_REQUESTS
from paasta_tools.long_running_service_tools import METRICS_PROVIDER_CPU
from paasta_tools.long_running_service_tools import METRICS_PROVIDER_MEMORY
from paasta_tools.long_running_service_tools import METRICS_PROVIDER_PISCINA
from paasta_tools.long_running_service_tools import METRICS_PROVIDER_TEMPORAL
from paasta_tools.long_running_service_tools import METRICS_PROVIDER_WORKER_LOAD
from paasta_tools.setup_prometheus_adapter_config import (
    PROMETHEUS_ADAPTER_CONFIGMAP_FILENAME,
)
from paasta_tools.setup_prometheus_adapter_config import (
    PROMETHEUS_ADAPTER_CONFIGMAP_NAME,
)
from paasta_tools.setup_prometheus_adapter_config import (
    PROMETHEUS_ADAPTER_CONFIGMAP_NAMESPACE,
)
from paasta_tools.setup_prometheus_adapter_config import (
    PROMETHEUS_ADAPTER_EXTRA_RULES_LABEL_SELECTOR,
)
from paasta_tools.setup_prometheus_adapter_config import PrometheusAdapterRule
from paasta_tools.setup_prometheus_adapter_config import _minify_promql
from paasta_tools.setup_prometheus_adapter_config import (
    create_instance_active_requests_scaling_rule,
)
from paasta_tools.setup_prometheus_adapter_config import (
    create_instance_arbitrary_promql_scaling_rule,
)
from paasta_tools.setup_prometheus_adapter_config import (
    create_instance_worker_load_scaling_rule,
)
from paasta_tools.setup_prometheus_adapter_config import (
    create_prometheus_adapter_config,
)
from paasta_tools.setup_prometheus_adapter_config import (
    create_shared_piscina_scaling_rule,
)
from paasta_tools.setup_prometheus_adapter_config import (
    create_shared_temporal_scaling_rule,
)
from paasta_tools.setup_prometheus_adapter_config import (
    create_shared_worker_load_scaling_rule,
)
from paasta_tools.setup_prometheus_adapter_config import get_rules_for_service_instance
from paasta_tools.setup_prometheus_adapter_config import main

LABEL_MATCHERS = "<<.LabelMatchers>>"


@pytest.mark.parametrize(
    "registrations,expected_instance",
    [
        (
            ["test_service.abc", "test_service.xyz", "test_service.123"],
            "test_instance",
        ),
        (
            ["test_service.xyz"],
            "xyz",
        ),
    ],
)
def test_create_instance_active_requests_scaling_rule(
    registrations: list, expected_instance: str
) -> None:
    service_name = "test_service"
    instance_config = mock.Mock(
        instance="test_instance",
        get_registrations=mock.Mock(return_value=registrations),
    )
    metrics_provider_config = MetricsProviderDict(
        {
            "type": METRICS_PROVIDER_ACTIVE_REQUESTS,
            "desired_active_requests_per_replica": 12,
            "moving_average_window_seconds": 20120302,
        }
    )
    paasta_cluster = "test_cluster"
    metric_name = "test_service-test_instance-active-requests-prom"
    rule = create_instance_active_requests_scaling_rule(
        service=service_name,
        instance_config=instance_config,
        metrics_provider_config=metrics_provider_config,
        paasta_cluster=paasta_cluster,
        metric_name=metric_name,
    )

    # we test that the format of the dictionary is as expected with mypy
    # and we don't want to test the full contents of the retval since then
    # we're basically just writting a change-detector test - instead, we test
    # that we're actually using our inputs
    assert service_name in rule["seriesQuery"]
    assert instance_config.instance in rule["seriesQuery"]
    assert paasta_cluster in rule["seriesQuery"]
    # these two numbers are distinctive and unlikely to be used as constants
    assert (
        str(metrics_provider_config["desired_active_requests_per_replica"])
        in rule["metricsQuery"]
    )
    assert (
        str(metrics_provider_config["moving_average_window_seconds"])
        in rule["metricsQuery"]
    )
    assert f"paasta_instance='{expected_instance}'" in rule["metricsQuery"]
    assert rule["name"]["as"].endswith("-active-requests-prom")


def test_create_instance_worker_load_scaling_rule() -> None:
    service_name = "test_service"
    instance_config = mock.Mock(instance="test_instance")
    metrics_provider_config = MetricsProviderDict(
        {
            "type": METRICS_PROVIDER_WORKER_LOAD,
            "setpoint": 0.1234567890,
            "moving_average_window_seconds": 20120302,
        }
    )
    paasta_cluster = "test_cluster"
    metric_name = "test_service-test_instance-worker-load-prom"
    rule = create_instance_worker_load_scaling_rule(
        service=service_name,
        instance_config=instance_config,
        metrics_provider_config=metrics_provider_config,
        paasta_cluster=paasta_cluster,
        metric_name=metric_name,
    )

    # we test that the format of the dictionary is as expected with mypy
    # and we don't want to test the full contents of the retval since then
    # we're basically just writing a change-detector test - instead, we test
    # that we're actually using our inputs
    assert service_name in rule["seriesQuery"]
    assert instance_config.instance in rule["seriesQuery"]
    assert paasta_cluster in rule["seriesQuery"]

    # We don't use the setpoint in this query -- the HPA will have the setpoint as its target.
    assert str(metrics_provider_config["setpoint"]) not in rule["metricsQuery"]
    assert (
        str(metrics_provider_config["moving_average_window_seconds"])
        in rule["metricsQuery"]
    )

    # Verify that we're using the generic worker_busy metric instead of uwsgi_worker_busy
    assert "worker_busy" in rule["seriesQuery"]
    assert "worker_busy" in rule["metricsQuery"]
    assert "uwsgi_worker_busy" not in rule["seriesQuery"]
    assert "uwsgi_worker_busy" not in rule["metricsQuery"]

    # Verify the metric name uses worker-load-prom suffix
    assert rule["name"]["as"].endswith("-worker-load-prom")


@pytest.mark.parametrize(
    "instance_config,expected_rules",
    [
        (
            mock.Mock(
                instance="instance",
                get_namespace=mock.Mock(return_value="test_namespace"),
                get_autoscaling_metrics_provider=mock.Mock(
                    side_effect=lambda x: (
                        {
                            "type": METRICS_PROVIDER_CPU,
                            "setpoint": 0.1234567890,
                            "moving_average_window_seconds": 20120302,
                        }
                        if x == METRICS_PROVIDER_CPU
                        else None
                    )
                ),
            ),
            0,
        ),
        (
            mock.Mock(
                instance="instance",
                get_namespace=mock.Mock(return_value="test_namespace"),
                get_autoscaling_metrics_provider=mock.Mock(
                    side_effect=lambda x: (
                        {
                            "type": METRICS_PROVIDER_MEMORY,
                            "setpoint": 0.8,
                            "moving_average_window_seconds": 20120302,
                        }
                        if x == METRICS_PROVIDER_MEMORY
                        else None
                    )
                ),
            ),
            0,
        ),
        (
            mock.Mock(
                instance="instance",
                get_namespace=mock.Mock(return_value="test_namespace"),
                get_autoscaling_metrics_provider=mock.Mock(
                    side_effect=lambda x: (
                        {
                            "type": METRICS_PROVIDER_PISCINA,
                            "setpoint": 0.1234567890,
                            "moving_average_window_seconds": 20120302,
                        }
                        if x == METRICS_PROVIDER_PISCINA
                        else None
                    )
                ),
            ),
            1,
        ),
        (
            mock.Mock(
                instance="instance",
                get_namespace=mock.Mock(return_value="test_namespace"),
                get_autoscaling_metrics_provider=mock.Mock(
                    side_effect=lambda x: (
                        {
                            "type": METRICS_PROVIDER_WORKER_LOAD,
                            "setpoint": 0.1234567890,
                            "moving_average_window_seconds": 20120302,
                        }
                        if x == METRICS_PROVIDER_WORKER_LOAD
                        else (
                            {
                                "type": METRICS_PROVIDER_CPU,
                                "setpoint": 0.1234567890,
                                "moving_average_window_seconds": 20120302,
                            }
                            if x == METRICS_PROVIDER_CPU
                            else None
                        )
                    )
                ),
            ),
            1,
        ),
        (
            mock.Mock(
                instance="instance",
                get_namespace=mock.Mock(return_value="test_namespace"),
                get_autoscaling_metrics_provider=mock.Mock(
                    side_effect=lambda x: (
                        {
                            "type": METRICS_PROVIDER_WORKER_LOAD,
                            "setpoint": 0.1234567890,
                            "moving_average_window_seconds": 20120302,
                        }
                        if x == METRICS_PROVIDER_WORKER_LOAD
                        else (
                            {
                                "type": METRICS_PROVIDER_PISCINA,
                                "setpoint": 0.1234567890,
                                "moving_average_window_seconds": 20120302,
                            }
                            if x == METRICS_PROVIDER_PISCINA
                            else None
                        )
                    )
                ),
            ),
            2,
        ),
        (
            mock.Mock(
                instance="instance",
                get_namespace=mock.Mock(return_value="test_namespace"),
                get_autoscaling_metrics_provider=mock.Mock(
                    side_effect=lambda x: (
                        {
                            "type": METRICS_PROVIDER_WORKER_LOAD,
                            "setpoint": 0.1234567890,
                            "moving_average_window_seconds": 20120302,
                        }
                        if x == METRICS_PROVIDER_WORKER_LOAD
                        else None
                    )
                ),
            ),
            1,
        ),
    ],
)
def test_get_rules_for_service_instance(
    instance_config: KubernetesDeploymentConfig,
    expected_rules: int,
) -> None:
    assert (
        len(
            get_rules_for_service_instance(
                service_name="service",
                instance_config=instance_config,
                paasta_cluster="cluster",
            )
        )
        == expected_rules
    )


@pytest.mark.parametrize(
    "rule_func,expected_series_metric,expected_name_prefix",
    [
        (create_shared_worker_load_scaling_rule, "worker_busy", "worker-load-prom"),
        (
            create_shared_piscina_scaling_rule,
            "piscina_pool_utilization",
            "piscina-prom",
        ),
        (
            create_shared_temporal_scaling_rule,
            "temporal_worker_task_slots_used",
            "temporal-prom",
        ),
    ],
)
def test_create_shared_scaling_rule(
    rule_func, expected_series_metric, expected_name_prefix
) -> None:
    paasta_cluster = "test_cluster"
    moving_average_window = 20120302

    rule = rule_func(paasta_cluster, moving_average_window)

    assert str(moving_average_window) in rule["metricsQuery"]
    assert paasta_cluster in rule["seriesQuery"]
    assert expected_series_metric in rule["seriesQuery"]
    assert rule["name"]["as"] == f"{expected_name_prefix}-{moving_average_window}"
    assert "<<index .LabelValuesByName" in rule["metricsQuery"]
    assert "kube_deployment_status_replicas_ready" in rule["metricsQuery"]
    assert "kube_deployment_labels" in rule["metricsQuery"]
    assert "k8s:deployment:pods_status_ready" not in rule["metricsQuery"]
    # no hardcoded service/instance values — only template references
    assert "paasta_service='" not in rule["metricsQuery"].replace(
        "paasta_service='<<index .LabelValuesByName", ""
    )


def test_create_shared_temporal_scaling_rule() -> None:
    rule = create_shared_temporal_scaling_rule("test_cluster", 1800)
    query = rule["metricsQuery"]

    assert f"temporal_worker_task_slots_used{{{LABEL_MATCHERS}}}" in query
    assert f"temporal_worker_task_slots_available{{{LABEL_MATCHERS}}}" in query
    assert "task_queue" in query
    # guard against 0/0 when a pool has no slots
    assert "clamp_min(" in query
    assert "namespace" not in query.replace("namespace=~'paastasvc-.*'", "")


def _make_instance_config(
    provider_type: str, window: int, service: str = "svc", instance: str = "inst"
) -> mock.Mock:
    m = mock.Mock(spec=KubernetesDeploymentConfig)
    m.instance = instance
    m.get_namespace.return_value = "paastasvc-test"
    m.get_registrations.return_value = []
    m.namespace_custom_prometheus_metric_name.return_value = (
        f"{service}-{instance}-{provider_type}-prom"
    )
    m.get_autoscaling_metrics_provider.side_effect = lambda x: (
        {
            "type": provider_type,
            "setpoint": 0.5,
            "moving_average_window_seconds": window,
        }
        if x == provider_type
        else None
    )
    return m


def test_create_prometheus_adapter_config_shared_rules() -> None:
    # Two services both using worker-load with the same window → should collapse to 1 shared rule
    with mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.get_services_for_cluster",
        autospec=True,
        return_value=[("svc_a", "inst1"), ("svc_b", "inst1")],
    ), mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.PaastaServiceConfigLoader",
        autospec=True,
    ) as mock_loader_cls:
        mock_loader_cls.return_value.instance_configs.return_value = [
            _make_instance_config(METRICS_PROVIDER_WORKER_LOAD, 1800),
        ]
        config = create_prometheus_adapter_config("test_cluster", Path("/fake/soa"))
        rules = config["rules"]

    # Only 1 shared rule for worker-load-1800, not 2 per-instance rules
    worker_load_rules = [r for r in rules if "worker-load-prom" in r["name"]["as"]]
    assert len(worker_load_rules) == 1
    assert worker_load_rules[0]["name"]["as"] == "worker-load-prom-1800"
    assert LABEL_MATCHERS in worker_load_rules[0]["metricsQuery"]


def test_create_prometheus_adapter_config_shared_rules_multiple_windows() -> None:
    # Two instances with different windows → 2 shared rules
    with mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.get_services_for_cluster",
        autospec=True,
        return_value=[("svc_a", "inst1")],
    ), mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.PaastaServiceConfigLoader",
        autospec=True,
    ) as mock_loader_cls:
        mock_loader_cls.return_value.instance_configs.return_value = [
            _make_instance_config(METRICS_PROVIDER_WORKER_LOAD, 1800),
            _make_instance_config(METRICS_PROVIDER_WORKER_LOAD, 300),
        ]
        config = create_prometheus_adapter_config("test_cluster", Path("/fake/soa"))

    worker_load_rules = [
        r for r in config["rules"] if "worker-load-prom" in r["name"]["as"]
    ]
    assert len(worker_load_rules) == 2
    names = {r["name"]["as"] for r in worker_load_rules}
    assert names == {"worker-load-prom-1800", "worker-load-prom-300"}


def test_create_prometheus_adapter_config_shared_temporal_rule() -> None:
    with mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.get_services_for_cluster",
        autospec=True,
        return_value=[("svc_a", "inst1"), ("svc_b", "inst1")],
    ), mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.PaastaServiceConfigLoader",
        autospec=True,
    ) as mock_loader_cls:
        mock_loader_cls.return_value.instance_configs.return_value = [
            _make_instance_config(METRICS_PROVIDER_TEMPORAL, 1800),
        ]
        config = create_prometheus_adapter_config("test_cluster", Path("/fake/soa"))

    assert [r["name"]["as"] for r in config["rules"]] == ["temporal-prom-1800"]


@pytest.mark.parametrize(
    "query,expected",
    [
        # empty strings shouldn't be touched (or happen...)
        ("", ""),
        # we should have no leading/trailing whitespace
        ("\t\t\ttest{label='a'}\n", "test{label='a'}"),
        # we should collapse internal whitespace
        ("\t \ttest{label='a'}\n   test{label='b'}", "test{label='a'} test{label='b'}"),
        # we shouldn't touch whitespace inside of labels
        ("\t \ttest{label='a  b'}\n", "test{label='a  b'}"),
    ],
)
def test__minify_promql(query: str, expected: str) -> None:
    assert _minify_promql(query) == expected


def test_create_instance_arbitrary_promql_scaling_rule_no_series_query():
    metric_name = "service-instance-arbitrary-promql-prom"
    rule = create_instance_arbitrary_promql_scaling_rule(
        service="service",
        instance_config=mock.Mock(
            instance="instance",
            get_namespace=mock.Mock(return_value="paasta"),
        ),
        metrics_provider_config={"metrics_query": "foo"},
        paasta_cluster="cluster",
        metric_name=metric_name,
    )

    assert rule == {
        "name": {"as": "service-instance-arbitrary-promql-prom"},
        "resources": {
            "overrides": {
                "namespace": {"resource": "namespace"},
                "deployment": {"group": "apps", "resource": "deployments"},
            },
        },
        "metricsQuery": "label_replace( label_replace( foo, 'deployment', 'service-instance', '', '' ), 'namespace', 'paasta', '', '' )",
        "seriesQuery": "kube_deployment_labels{ deployment='service-instance', paasta_cluster='cluster', namespace='paasta' }",
    }


def test_create_instance_arbitrary_promql_scaling_rule_with_series_query():
    metric_name = "service-instance-arbitrary-promql-prom"
    rule = create_instance_arbitrary_promql_scaling_rule(
        service="service",
        instance_config=mock.Mock(
            instance="instance",
            get_namespace=mock.Mock(return_value="test_namespace"),
        ),
        metrics_provider_config={
            "metrics_query": "foo",
            "series_query": "bar",
        },
        paasta_cluster="cluster",
        metric_name=metric_name,
    )

    assert rule == {
        "name": {"as": "service-instance-arbitrary-promql-prom"},
        "resources": {
            "overrides": {
                "namespace": {"resource": "namespace"},
                "deployment": {"group": "apps", "resource": "deployments"},
            },
        },
        "metricsQuery": "foo",  # if series_query is specified, the user's metrics_query should be unaltered.
        "seriesQuery": "bar",
    }


def test_create_instance_arbitrary_promql_scaling_rule_with_custom_resources():
    metric_name = "service-instance-arbitrary-promql-prom"
    rule = create_instance_arbitrary_promql_scaling_rule(
        service="service",
        instance_config=mock.Mock(
            instance="instance",
            get_namespace=mock.Mock(return_value="test_namespace"),
        ),
        metrics_provider_config={
            "metrics_query": "foo",
            "series_query": "bar",
            "resources": {"template": "kube_<<.Resource>>"},
        },
        paasta_cluster="cluster",
        metric_name=metric_name,
    )

    assert rule == {
        "name": {"as": "service-instance-arbitrary-promql-prom"},
        "resources": {"template": "kube_<<.Resource>>"},
        "metricsQuery": "foo",
        "seriesQuery": "bar",
    }


def make_temporal_history_rule(
    metric_name: str = "temporal_history_service_rps",
    metrics_query: str = (
        'sum(rate(<<.Series>>{<<.LabelMatchers>>,service_name="history",'
        'paasta_cluster="pnw-prod"}[2m])) by (<<.GroupBy>>)'
    ),
) -> PrometheusAdapterRule:
    return {
        "seriesQuery": 'temporal_service_requests{service_name="history",paasta_cluster="pnw-prod"}',
        "name": {"as": metric_name},
        "resources": {
            "overrides": {
                "kube_namespace": {"resource": "namespace"},
                "kube_pod": {"resource": "pod"},
            }
        },
        "metricsQuery": metrics_query,
    }


def make_configmap(name: str, data: Dict[str, str]) -> V1ConfigMap:
    return V1ConfigMap(metadata=V1ObjectMeta(name=name), data=data)


def make_kube_client(
    extra_configmaps: List[V1ConfigMap],
    existing_adapter_config: V1ConfigMap,
) -> KubeClient:
    kube_client: KubeClient = mock.create_autospec(KubeClient, instance=True)
    kube_client.core = mock.MagicMock()
    kube_client.core.list_namespaced_config_map.return_value = SimpleNamespace(
        items=extra_configmaps
    )
    kube_client.core.read_namespaced_config_map.return_value = existing_adapter_config
    kube_client.core.list_namespaced_pod.return_value = SimpleNamespace(
        items=[
            V1Pod(
                metadata=V1ObjectMeta(
                    name="custom-metrics-apiserver-abc123",
                    namespace=PROMETHEUS_ADAPTER_CONFIGMAP_NAMESPACE,
                ),
                status=V1PodStatus(phase="Running"),
            )
        ]
    )
    return kube_client


def test_main_merges_extra_rules_from_configmaps() -> None:
    paasta_rule = make_temporal_history_rule(
        metric_name="worker-load-prom-1800",
        metrics_query="paasta_owned_query",
    )
    colliding_extra = make_temporal_history_rule(
        metric_name="worker-load-prom-1800",
        metrics_query="hijack_attempt",
    )
    first_temporal = make_temporal_history_rule(
        metric_name="temporal_history_service_rps",
        metrics_query="first_wins_query",
    )
    duplicate_temporal = make_temporal_history_rule(
        metric_name="temporal_history_service_rps",
        metrics_query="second_is_skipped",
    )
    z_rule = make_temporal_history_rule("z_custom_metric")
    self_rule = make_temporal_history_rule("should_be_ignored")

    kube_client = make_kube_client(
        extra_configmaps=[
            make_configmap(
                "prometheus-adapter-rules-z",
                {"rules.yaml": yaml.dump({"rules": [duplicate_temporal, z_rule]})},
            ),
            make_configmap(
                PROMETHEUS_ADAPTER_CONFIGMAP_NAME,
                {"config.yaml": yaml.dump({"rules": [self_rule]})},
            ),
            make_configmap("bad-yaml", {"rules.yaml": "rules: [:::"}),
            make_configmap("bad-shape", {"rules.yaml": yaml.dump({"rules": "nope"})}),
            make_configmap(
                "prometheus-adapter-rules-temporal",
                {
                    "README.txt": "not a yaml rule file",
                    "rules.yaml": yaml.dump(
                        {
                            "rules": [
                                colliding_extra,
                                first_temporal,
                                {
                                    "seriesQuery": "temporal_service_requests",
                                    "name": {"as": "missing_metrics_query"},
                                    "resources": {"template": "kube_<<.Resource>>"},
                                },
                                {
                                    "seriesQuery": "temporal_service_requests",
                                    "name": {"matches": "^(.*)$", "as": "${1}"},
                                    "resources": {"template": "kube_<<.Resource>>"},
                                    "metricsQuery": "sum(<<.Series>>)",
                                },
                                {
                                    "seriesQuery": "temporal_service_requests",
                                    "name": {"as": "empty_resources"},
                                    "resources": {},
                                    "metricsQuery": "sum(<<.Series>>)",
                                },
                                {
                                    "seriesQuery": "temporal_service_requests",
                                    "name": {"as": "unknown_key_rule"},
                                    "resources": {"template": "kube_<<.Resource>>"},
                                    "metricsQuery": "sum(<<.Series>>)",
                                    "unexpectedKey": True,
                                },
                            ]
                        }
                    ),
                },
            ),
        ],
        existing_adapter_config=make_configmap(
            PROMETHEUS_ADAPTER_CONFIGMAP_NAME,
            {
                PROMETHEUS_ADAPTER_CONFIGMAP_FILENAME: yaml.dump(
                    {"rules": [paasta_rule]}
                )
            },
        ),
    )

    with mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.parse_args",
        autospec=True,
        return_value=SimpleNamespace(
            cluster="pnw-prod",
            soa_dir=Path("/fake/soa"),
            verbose=False,
            dry_run=False,
        ),
    ), mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.create_prometheus_adapter_config",
        autospec=True,
        return_value={"rules": [paasta_rule]},
    ), mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.KubeClient",
        autospec=True,
        return_value=kube_client,
    ), mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.ensure_namespace",
        autospec=True,
    ):
        assert main() == 0

    kube_client.core.list_namespaced_config_map.assert_called_once_with(
        namespace=PROMETHEUS_ADAPTER_CONFIGMAP_NAMESPACE,
        label_selector=PROMETHEUS_ADAPTER_EXTRA_RULES_LABEL_SELECTOR,
    )
    kube_client.core.replace_namespaced_config_map.assert_called_once()
    written_body = kube_client.core.replace_namespaced_config_map.call_args.kwargs[
        "body"
    ]
    written_config = yaml.safe_load(
        written_body.data[PROMETHEUS_ADAPTER_CONFIGMAP_FILENAME]
    )
    assert [r["name"]["as"] for r in written_config["rules"]] == [
        "temporal_history_service_rps",
        "worker-load-prom-1800",
        "z_custom_metric",
    ]
    by_name = {r["name"]["as"]: r for r in written_config["rules"]}
    assert by_name["worker-load-prom-1800"]["metricsQuery"] == "paasta_owned_query"
    assert by_name["temporal_history_service_rps"]["metricsQuery"] == "first_wins_query"
    kube_client.core.delete_namespaced_pod.assert_called_once()


def test_main_refuses_to_overwrite_when_soaconfigs_rules_empty() -> None:
    with mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.parse_args",
        autospec=True,
        return_value=SimpleNamespace(
            cluster="pnw-prod",
            soa_dir=Path("/fake/soa"),
            verbose=False,
            dry_run=False,
        ),
    ), mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.create_prometheus_adapter_config",
        autospec=True,
        return_value={"rules": []},
    ), mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.KubeClient",
        autospec=True,
    ) as mock_kube_cls:
        assert main() == 0

    mock_kube_cls.assert_not_called()


@pytest.mark.parametrize(
    "kube_error",
    [
        ConfigException("no kubeconfig"),
        ApiException(status=403, reason="Forbidden"),
    ],
)
def test_main_dry_run_continues_when_unauthorized(kube_error: Exception) -> None:
    paasta_rule = make_temporal_history_rule(metric_name="worker-load-prom-1800")
    kube_client: KubeClient = mock.create_autospec(KubeClient, instance=True)
    kube_client.core = mock.MagicMock()
    kube_client.core.list_namespaced_config_map.side_effect = kube_error

    kube_patch = (
        mock.patch(
            "paasta_tools.setup_prometheus_adapter_config.KubeClient",
            autospec=True,
            side_effect=kube_error,
        )
        if isinstance(kube_error, ConfigException)
        else mock.patch(
            "paasta_tools.setup_prometheus_adapter_config.KubeClient",
            autospec=True,
            return_value=kube_client,
        )
    )

    with mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.parse_args",
        autospec=True,
        return_value=SimpleNamespace(
            cluster="pnw-prod",
            soa_dir=Path("/fake/soa"),
            verbose=False,
            dry_run=True,
        ),
    ), mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.create_prometheus_adapter_config",
        autospec=True,
        return_value={"rules": [paasta_rule]},
    ), kube_patch, mock.patch(
        "paasta_tools.setup_prometheus_adapter_config.ensure_namespace",
        autospec=True,
    ) as mock_ensure_ns:
        assert main() == 0

    mock_ensure_ns.assert_not_called()
