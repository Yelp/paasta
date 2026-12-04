from unittest import mock

import pytest
from kubernetes.client import V1DeleteOptions
from kubernetes.client import V1LabelSelector
from kubernetes.client import V1NetworkPolicy
from kubernetes.client import V1NetworkPolicySpec

from paasta_tools.firewall_tools import FirewallConfigDict
from paasta_tools.kubernetes.application.controller_wrappers import Application
from paasta_tools.utils import SystemPaastaConfig
from paasta_tools.utils import SystemPaastaConfigDict

try:
    from kubernetes.client import ApiException
except ImportError:
    from kubernetes.client.rest import ApiException


@pytest.fixture
def mock_network_policy_for_service_instance():
    with mock.patch(
        "paasta_tools.kubernetes.application.controller_wrappers.network_policy_for_service_instance",
        autospec=True,
    ) as mock_fn:
        yield mock_fn


@pytest.fixture
def mock_load_system_paasta_config():
    config = SystemPaastaConfig(
        SystemPaastaConfigDict(
            {
                "network_policy_baseline_egress": [
                    {
                        "to_cidrs": ["10.0.0.0/8"],
                        "ports": [{"protocol": "UDP", "port": 53}],
                    }
                ],
                "network_policy_baseline_ingress": [],
            }
        ),
        "/mock/system/configs",
    )
    with mock.patch(
        "paasta_tools.kubernetes.application.controller_wrappers.load_system_paasta_config",
        autospec=True,
        return_value=config,
    ) as m:
        yield m


@pytest.fixture
def mock_firewall_config():
    return FirewallConfigDict(
        egress=[
            {"to_cidrs": ["52.94.0.0/16"], "ports": [{"protocol": "TCP", "port": 443}]}
        ]
    )


def _make_app(firewall_config):
    # No spec: Application's soa_config/kube_deployment/item are instance
    # attributes assigned in __init__, invisible to class-based specs
    app = mock.MagicMock()
    app.soa_config.get_firewall_config.return_value = firewall_config
    app.soa_config.get_namespace.return_value = "paasta"
    app.kube_deployment.service = "fake_service"
    app.kube_deployment.instance = "fake_instance"
    return app


def _make_policy():
    # Bare metadata mock: only name/namespace are read, and a spec=V1ObjectMeta
    # would reject the attribute writes the other tests configure on it
    return V1NetworkPolicy(
        metadata=mock.Mock(name="paasta"),
        spec=V1NetworkPolicySpec(
            pod_selector=V1LabelSelector(
                match_labels={"paasta.yelp.com/service": "fake_service"}
            ),
            policy_types=["Egress"],
        ),
    )


def test_ensure_network_policy_create(
    mock_network_policy_for_service_instance,
    mock_load_system_paasta_config,
    mock_firewall_config,
):
    policy = _make_policy()
    mock_network_policy_for_service_instance.return_value = policy

    # No spec: KubeClient's api groups (networking, ...) are __init__ instance
    # attributes, invisible to class-based specs -- same as test_firewall_tools
    mock_client = mock.MagicMock()
    mock_client.networking.read_namespaced_network_policy.side_effect = ApiException(
        status=404
    )

    app = _make_app(mock_firewall_config)
    Application.ensure_network_policy(
        self=app, kube_client=mock_client, namespace="paasta"
    )

    mock_network_policy_for_service_instance.assert_called_once_with(
        service="fake_service",
        instance="fake_instance",
        namespace="paasta",
        firewall_config=mock_firewall_config,
        baseline_egress=mock_load_system_paasta_config.return_value.config_dict[
            "network_policy_baseline_egress"
        ],
        baseline_ingress=[],
    )
    mock_client.networking.create_namespaced_network_policy.assert_called_once_with(
        namespace=policy.metadata.namespace, body=policy
    )


def test_ensure_network_policy_patches_on_spec_change(
    mock_network_policy_for_service_instance,
    mock_load_system_paasta_config,
    mock_firewall_config,
):
    policy = _make_policy()
    mock_network_policy_for_service_instance.return_value = policy

    existing = _make_policy()
    existing.spec.policy_types = ["Egress", "Ingress"]

    mock_client = mock.MagicMock()
    mock_client.networking.read_namespaced_network_policy.return_value = existing

    app = _make_app(mock_firewall_config)
    Application.ensure_network_policy(
        self=app, kube_client=mock_client, namespace="paasta"
    )

    mock_client.networking.patch_namespaced_network_policy.assert_called_once_with(
        name=policy.metadata.name, namespace=policy.metadata.namespace, body=policy
    )
    mock_client.networking.create_namespaced_network_policy.assert_not_called()


def test_ensure_network_policy_noop_when_spec_matches(
    mock_network_policy_for_service_instance,
    mock_load_system_paasta_config,
    mock_firewall_config,
):
    policy = _make_policy()
    mock_network_policy_for_service_instance.return_value = policy

    existing = _make_policy()

    mock_client = mock.MagicMock()
    mock_client.networking.read_namespaced_network_policy.return_value = existing

    app = _make_app(mock_firewall_config)
    result = Application.ensure_network_policy(
        self=app, kube_client=mock_client, namespace="paasta"
    )

    assert result is existing
    mock_client.networking.patch_namespaced_network_policy.assert_not_called()
    mock_client.networking.create_namespaced_network_policy.assert_not_called()


def test_ensure_network_policy_noop_without_firewall_block(
    mock_load_system_paasta_config,
):
    mock_client = mock.MagicMock()

    app = _make_app(None)
    result = Application.ensure_network_policy(
        self=app, kube_client=mock_client, namespace="paasta"
    )

    assert result is None
    mock_client.networking.create_namespaced_network_policy.assert_not_called()


def test_ensure_network_policy_deletes_orphaned_policy_without_block(
    mock_load_system_paasta_config,
):
    # Removing the firewall block must remove its old policy, or it keeps
    # enforcing stale rules forever
    mock_client = mock.MagicMock()

    app = _make_app(None)
    Application.ensure_network_policy(
        self=app, kube_client=mock_client, namespace="paasta"
    )

    app.delete_network_policy.assert_called_once_with(mock_client)
    mock_client.networking.create_namespaced_network_policy.assert_not_called()


def test_delete_network_policy(
    mock_load_system_paasta_config,
):
    mock_client = mock.MagicMock()

    app = mock.MagicMock()
    app.item.metadata.name = "fake-service-main"
    app.item.metadata.namespace = "paasta"

    Application.delete_network_policy(self=app, kube_client=mock_client)

    mock_client.networking.delete_namespaced_network_policy.assert_called_once_with(
        name="fake-service-main",
        namespace="paasta",
        body=V1DeleteOptions(),
    )


def test_delete_network_policy_404_is_ok(mock_load_system_paasta_config):
    mock_client = mock.MagicMock()
    mock_client.networking.delete_namespaced_network_policy.side_effect = ApiException(
        status=404
    )

    app = mock.MagicMock()
    app.item.metadata.name = "fake-service-main"
    app.item.metadata.namespace = "paasta"

    Application.delete_network_policy(self=app, kube_client=mock_client)

    mock_client.networking.delete_namespaced_network_policy.assert_called_once()
