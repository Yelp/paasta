# Copyright 2015-2016 Yelp Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import datetime
import os
from typing import List
from unittest import mock
from unittest.mock import patch

import pytest

from paasta_tools.cli.cmds.validate import SCHEMA_INVALID
from paasta_tools.cli.cmds.validate import SCHEMA_VALID
from paasta_tools.cli.cmds.validate import UNKNOWN_SERVICE
from paasta_tools.cli.cmds.validate import _check_advertise_discover
from paasta_tools.cli.cmds.validate import _check_proxy_port_in_use
from paasta_tools.cli.cmds.validate import _check_smartstack_clb_proxy
from paasta_tools.cli.cmds.validate import _check_smartstack_name_length
from paasta_tools.cli.cmds.validate import _check_smartstack_name_length_envoy
from paasta_tools.cli.cmds.validate import _check_smartstack_proxied_through
from paasta_tools.cli.cmds.validate import _check_smartstack_valid_proxy
from paasta_tools.cli.cmds.validate import _get_etc_services
from paasta_tools.cli.cmds.validate import _get_etc_services_entry
from paasta_tools.cli.cmds.validate import _validate_cidrs
from paasta_tools.cli.cmds.validate import check_monitoring_file_exists
from paasta_tools.cli.cmds.validate import check_secrets_for_instance
from paasta_tools.cli.cmds.validate import check_service_path
from paasta_tools.cli.cmds.validate import get_config_file_dict
from paasta_tools.cli.cmds.validate import get_schema_validator
from paasta_tools.cli.cmds.validate import get_service_path
from paasta_tools.cli.cmds.validate import get_upcoming_runs
from paasta_tools.cli.cmds.validate import instance_registration_lookup
from paasta_tools.cli.cmds.validate import is_canary
from paasta_tools.cli.cmds.validate import list_upcoming_runs
from paasta_tools.cli.cmds.validate import paasta_validate
from paasta_tools.cli.cmds.validate import paasta_validate_soa_configs
from paasta_tools.cli.cmds.validate import validate_autoscaling_configs
from paasta_tools.cli.cmds.validate import validate_cpu_burst
from paasta_tools.cli.cmds.validate import validate_firewall_cidrs
from paasta_tools.cli.cmds.validate import validate_instance_names
from paasta_tools.cli.cmds.validate import validate_min_max_instances
from paasta_tools.cli.cmds.validate import validate_paasta_objects
from paasta_tools.cli.cmds.validate import validate_pool_limits
from paasta_tools.cli.cmds.validate import validate_rollback_bounds
from paasta_tools.cli.cmds.validate import validate_schema
from paasta_tools.cli.cmds.validate import validate_secrets
from paasta_tools.cli.cmds.validate import validate_single_replica_instances
from paasta_tools.cli.cmds.validate import validate_smartstack
from paasta_tools.cli.cmds.validate import validate_tron
from paasta_tools.cli.cmds.validate import validate_unique_instance_names
from paasta_tools.eks_tools import EksDeploymentConfig
from paasta_tools.long_running_service_tools import ALL_METRICS_PROVIDERS
from paasta_tools.long_running_service_tools import METRICS_PROVIDER_ACTIVE_REQUESTS
from paasta_tools.long_running_service_tools import METRICS_PROVIDER_CPU
from paasta_tools.long_running_service_tools import METRICS_PROVIDER_MEMORY
from paasta_tools.long_running_service_tools import METRICS_PROVIDER_TEMPORAL
from paasta_tools.long_running_service_tools import METRICS_PROVIDER_WORKER_LOAD
from paasta_tools.long_running_service_tools import LongRunningServiceConfig
from paasta_tools.utils import SystemPaastaConfig


@pytest.fixture(autouse=True)
def clear_get_config_file_dict_cache():
    # this will clear the cache in-between tests, but you'll need to clear in tests
    # if you're calling validate_* functions multiple times and changing the underlying
    # files
    get_config_file_dict.cache_clear()


@patch("paasta_tools.cli.cmds.validate.validate_cpu_burst", autospec=True)
@patch("paasta_tools.cli.cmds.validate.validate_pool_limits", autospec=True)
@patch("paasta_tools.cli.cmds.validate.validate_autoscaling_configs", autospec=True)
@patch("paasta_tools.cli.cmds.validate.validate_unique_instance_names", autospec=True)
@patch("paasta_tools.cli.cmds.validate.validate_min_max_instances", autospec=True)
@patch("paasta_tools.cli.cmds.validate.validate_paasta_objects", autospec=True)
@patch("paasta_tools.cli.cmds.validate.validate_all_schemas", autospec=True)
@patch("paasta_tools.cli.cmds.validate.validate_tron", autospec=True)
@patch("paasta_tools.cli.cmds.validate.get_service_path", autospec=True)
@patch("paasta_tools.cli.cmds.validate.check_service_path", autospec=True)
@patch("paasta_tools.cli.cmds.validate.validate_secrets", autospec=True)
@patch("paasta_tools.cli.cmds.validate.validate_smartstack", autospec=True)
@patch("paasta_tools.cli.cmds.validate.validate_service_name", autospec=True)
@patch("paasta_tools.cli.cmds.validate.check_monitoring_file_exists", autospec=True)
@patch(
    "paasta_tools.cli.cmds.validate.validate_single_replica_instances", autospec=True
)
def test_paasta_validate_calls_everything(
    mock_validate_single_replica_instances,
    mock_validate_monitoring_file,
    mock_validate_service_name,
    mock_validate_smartstack,
    mock_validate_secrets,
    mock_check_service_path,
    mock_get_service_path,
    mock_validate_tron,
    mock_validate_all_schemas,
    mock_validate_paasta_objects,
    mock_validate_min_max_instances,
    mock_validate_unique_instance_names,
    mock_validate_autoscaling_configs,
    mock_validate_pool_limits,
    mock_validate_cpu_burst,
):
    # Ensure each check in 'paasta_validate' is called
    mock_validate_cpu_burst.return_value = True
    mock_validate_pool_limits.return_value = True
    mock_validate_autoscaling_configs.return_value = True
    mock_validate_secrets.return_value = True
    mock_check_service_path.return_value = True
    mock_get_service_path.return_value = "unused_path"
    mock_validate_all_schemas.return_value = True
    mock_validate_tron.return_value = True
    mock_validate_paasta_objects.return_value = True
    mock_validate_unique_instance_names.return_value = True
    mock_validate_min_max_instances.return_value = True
    mock_validate_smartstack.return_value = True
    mock_validate_service_name.return_value = True
    mock_validate_monitoring_file.return_value = True
    mock_validate_single_replica_instances.return_value = True

    args = mock.MagicMock()
    args.service = "test"
    args.soa_dir = None

    paasta_validate(args)

    assert mock_validate_all_schemas.called
    assert mock_validate_tron.called
    assert mock_validate_unique_instance_names.called
    assert mock_validate_paasta_objects.called
    assert mock_validate_secrets.called
    assert mock_validate_autoscaling_configs.called
    assert mock_validate_pool_limits.called
    assert mock_validate_cpu_burst.called
    assert mock_validate_smartstack.called
    assert mock_validate_service_name.called
    assert mock_validate_monitoring_file.called
    assert mock_validate_single_replica_instances.called


@patch(
    "paasta_tools.cli.cmds.validate.load_all_instance_configs_for_service",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.validate.list_clusters", autospec=True)
@patch("paasta_tools.cli.cmds.validate.path_to_soa_dir_service", autospec=True)
def test_validate_paasta_objects(
    mock_path_to_soa_dir_service,
    mock_list_clusters,
    mock_load_all_instance_configs_for_service,
    capsys,
):

    fake_service = "fake-service"
    fake_instance = "fake-instance"
    fake_cluster = "penguin"

    mock_paasta_instance = mock.Mock(autospec=True)
    mock_paasta_instance.validate.return_value = ["Something is wrong!"]

    mock_path_to_soa_dir_service.return_value = ("fake_soa_dir", fake_service)
    mock_list_clusters.return_value = [fake_cluster]
    mock_load_all_instance_configs_for_service.return_value = [
        (fake_instance, mock_paasta_instance)
    ]

    assert validate_paasta_objects("fake-service-path") is False, capsys
    captured = capsys.readouterr()
    assert "Something is wrong!" in captured.out


def test_get_service_path_unknown(capsys):
    service = None
    soa_dir = "unused"

    assert get_service_path(service, soa_dir) is None

    output, _ = capsys.readouterr()
    assert UNKNOWN_SERVICE in output


def test_validate_unknown_service():
    args = mock.MagicMock()
    args.service = None
    args.yelpsoa_config_root = "unused"
    paasta_validate(args) == 1


def test_validate_service_name():
    args = mock.MagicMock()
    args.service = "aa________________________________a"
    args.yelpsoa_config_root = "unused"
    paasta_validate(args) == 1


def test_validate_unknown_service_service_path():
    service_path = "unused/path"
    service = "unused"

    assert not paasta_validate_soa_configs(service, service_path)


@patch(
    "paasta_tools.cli.cmds.validate.load_all_instance_configs_for_service",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.validate.list_clusters", autospec=True)
@patch("paasta_tools.cli.cmds.validate.path_to_soa_dir_service", autospec=True)
def test_validate_min_max_instances_success(
    mock_path_to_soa_dir_service,
    mock_list_clusters,
    mock_load_all_instance_configs_for_service,
    capsys,
):
    mock_path_to_soa_dir_service.return_value = ("fake_soa_dir", "fake_service")
    mock_list_clusters.return_value = ["fake_cluster"]
    mock_load_all_instance_configs_for_service.return_value = [
        (
            "fake_instance1",
            mock.Mock(
                get_instance=mock.Mock(return_value="fake_instance1"),
                get_instance_type=mock.Mock(return_value="fake_type"),
                get_min_instances=mock.Mock(return_value=3),
                get_max_instances=mock.Mock(return_value=1),
            ),
        )
    ]

    assert validate_min_max_instances("fake-service-path") is False
    output, _ = capsys.readouterr()
    assert (
        "Instance fake_instance1 on cluster fake_cluster has a greater number of min_instances than max_instances."
        in output
    )
    assert (
        "The number of min_instances (3) cannot be greater than the max_instances (1)."
        in output
    )


@pytest.mark.parametrize(
    "instances, comment, expected",
    [
        (3, "", True),
        (1, "# override-single-replica (PAASTA-18934)", True),
        (1, "# override-single-replica (DRE-1234#operator pattern)", True),
        (1, "", False),
        (1, "# some random comment", False),
        (1, "# override-single-replicaXXX (PAASTA-18934)", False),
    ],
)
@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
@patch(
    "paasta_tools.cli.cmds.validate.PaastaServiceConfigLoader",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.validate.path_to_soa_dir_service", autospec=True)
@patch("paasta_tools.cli.cmds.validate.load_system_paasta_config", autospec=True)
def test_validate_single_replica(
    mock_load_system_paasta_config,
    mock_path_to_soa_dir_service,
    mock_config_loader_cls,
    mock_get_file_contents,
    instances,
    comment,
    expected,
):
    mock_load_system_paasta_config.return_value.get_ecosystem_for_cluster.return_value = (
        "prod"
    )
    mock_load_system_paasta_config.return_value.get_common_canary_instance_names.return_value = (
        []
    )
    mock_path_to_soa_dir_service.return_value = ("fake_soa_dir", "fake_service")
    mock_instance_config = mock.Mock(
        spec=EksDeploymentConfig,
        is_autoscaling_enabled=mock.Mock(return_value=False),
        get_instances=mock.Mock(return_value=instances),
        get_instance=mock.Mock(return_value="fake_instance1"),
        get_registrations=mock.Mock(return_value=["fake_service.fake_instance1"]),
        get_config_path=mock.Mock(
            return_value="fake_soa_dir/fake_service/eks-fake_cluster.yaml"
        ),
    )
    mock_config_loader = mock_config_loader_cls.return_value
    mock_config_loader.clusters = ["fake_cluster"]
    mock_config_loader.instance_configs.return_value = iter([mock_instance_config])
    mock_get_file_contents.return_value = f"""
---
fake_instance1:
  instances: {instances} {comment}
"""

    assert validate_single_replica_instances("fake-service-path") is expected


@pytest.mark.parametrize(
    "yaml_content, expected",
    [
        # Template has override comment, instance inherits via merge — should pass
        (
            """\
_template: &tmpl
  instances: 1 # override-single-replica (PAASTA-18934)
fake_instance1:
  <<: *tmpl
""",
            True,
        ),
        # Template has no comment, instance inherits via merge — should fail
        (
            """\
_template: &tmpl
  instances: 1
fake_instance1:
  <<: *tmpl
""",
            False,
        ),
        # Multi-hop: instance -> template_a -> template_b (has comment) — should pass
        (
            """\
_template_b: &tmpl_b
  instances: 1 # override-single-replica (PAASTA-18934)
_template_a: &tmpl_a
  <<: *tmpl_b
fake_instance1:
  <<: *tmpl_a
""",
            True,
        ),
        # Instance explicitly sets instances: 1 with comment, even though template has none — should pass
        (
            """\
_template: &tmpl
  instances: 1
fake_instance1:
  <<: *tmpl
  instances: 1 # override-single-replica (PAASTA-18934)
""",
            True,
        ),
        # Instance explicitly sets instances: 1 without comment, chain has comment two hops up — should fail
        (
            """\
worker_a: &cool_template
  instances: 1 # override-single-replica (PAASTA-18934)
worker_b: &other_template
  <<: *cool_template
  instances: 2
  mem: 12345
fake_instance1:
  <<: *other_template
  instances: 1
""",
            False,
        ),
    ],
)
@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
@patch(
    "paasta_tools.cli.cmds.validate.PaastaServiceConfigLoader",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.validate.path_to_soa_dir_service", autospec=True)
@patch("paasta_tools.cli.cmds.validate.load_system_paasta_config", autospec=True)
def test_validate_single_replica_template_inheritance(
    mock_load_system_paasta_config,
    mock_path_to_soa_dir_service,
    mock_config_loader_cls,
    mock_get_file_contents,
    yaml_content,
    expected,
):
    mock_load_system_paasta_config.return_value.get_ecosystem_for_cluster.return_value = (
        "prod"
    )
    mock_load_system_paasta_config.return_value.get_common_canary_instance_names.return_value = (
        []
    )
    mock_path_to_soa_dir_service.return_value = ("fake_soa_dir", "fake_service")
    mock_instance_config = mock.Mock(
        spec=EksDeploymentConfig,
        is_autoscaling_enabled=mock.Mock(return_value=False),
        get_instances=mock.Mock(return_value=1),
        get_instance=mock.Mock(return_value="fake_instance1"),
        get_registrations=mock.Mock(return_value=["fake_service.fake_instance1"]),
        get_config_path=mock.Mock(
            return_value="fake_soa_dir/fake_service/eks-fake_cluster.yaml"
        ),
    )
    mock_config_loader = mock_config_loader_cls.return_value
    mock_config_loader.clusters = ["fake_cluster"]
    mock_config_loader.instance_configs.return_value = iter([mock_instance_config])
    mock_get_file_contents.return_value = yaml_content

    assert validate_single_replica_instances("fake-service-path") is expected


@pytest.mark.parametrize(
    "registrations, other_registrations, other_instances_count, other_autoscaling, expected",
    [
        # Test case 1: No other registrations, should return false - not a canary
        ([], ["fake_service.main"], 5, False, False),
        # Test case 2: shares a registration with a service with more than 1 replica, returns true - is a canary
        (["fake_service.main"], ["fake_service.main"], 5, False, True),
        # Test case 3: shares a registration with a service with 1 replica, returns false - not a canary
        (["fake_service.main"], ["fake_service.main"], 1, False, False),
        # Test case 4: shares a registration with an autoscaled service, returns true - is a canary
        (["fake_service.main"], ["fake_service.main"], 5, True, True),
    ],
)
def test_is_canary(
    registrations,
    other_registrations,
    other_instances_count,
    other_autoscaling,
    expected,
):
    mock_instance_config = mock.Mock(
        spec=LongRunningServiceConfig,
        get_instance=mock.Mock(return_value="fake_instance_canary"),
        get_registrations=mock.Mock(return_value=registrations),
    )
    mock_other_instance_config = mock.Mock(
        spec=LongRunningServiceConfig,
        get_registrations=mock.Mock(return_value=other_registrations),
        get_instance=mock.Mock(return_value="fake_instance_main"),
        get_instances=mock.Mock(return_value=other_instances_count),
        get_max_instances=mock.Mock(return_value=other_instances_count),
        is_autoscaling_enabled=mock.Mock(return_value=other_autoscaling),
    )
    reg_lookup = instance_registration_lookup(
        [mock_instance_config, mock_other_instance_config]
    )
    assert is_canary(mock_instance_config, reg_lookup) is expected


def test_registration_lookup():
    config_a = mock.Mock(
        spec=LongRunningServiceConfig,
        get_registrations=mock.Mock(
            return_value=["fake_service.main", "fake_service.secondary"]
        ),
    )
    config_b = mock.Mock(
        spec=LongRunningServiceConfig,
        get_registrations=mock.Mock(return_value=["fake_service.main"]),
    )
    config_c = mock.Mock(
        spec=LongRunningServiceConfig,
        get_registrations=mock.Mock(return_value=["fake_service.other"]),
    )
    reg_lookup = instance_registration_lookup([config_a, config_b, config_c])
    assert reg_lookup["fake_service.main"] == [config_a, config_b]
    assert reg_lookup["fake_service.secondary"] == [config_a]
    assert reg_lookup["fake_service.other"] == [config_c]


@patch("paasta_tools.cli.cmds.validate.os.path.isdir", autospec=True)
@patch("paasta_tools.cli.cmds.validate.glob", autospec=True)
def test_get_service_path_cwd(mock_glob, mock_isdir):
    mock_isdir.return_value = True
    mock_glob.return_value = ["something.yaml"]

    service = None
    soa_dir = os.getcwd()

    service_path = get_service_path(service, soa_dir)

    assert service_path == os.getcwd()


@patch("paasta_tools.cli.cmds.validate.os.path.isdir", autospec=True)
@patch("paasta_tools.cli.cmds.validate.glob", autospec=True)
def test_get_service_path_soa_dir(mock_glob, mock_isdir):
    mock_isdir.return_value = True
    mock_glob.return_value = ["something.yaml"]

    service = "some_service"
    soa_dir = "some/path"

    service_path = get_service_path(service, soa_dir)

    assert service_path == f"{soa_dir}/{service}"


def test_get_schema_eks_found():
    get_schema_validator("eks")


def test_get_schema_tron_found():
    get_schema_validator("tron")


def test_get_schema_missing():
    with pytest.raises(FileNotFoundError):
        get_schema_validator("fake_schema")


@pytest.mark.parametrize(
    "provider_type,expected",
    [(provider, True) for provider in ALL_METRICS_PROVIDERS]
    + [("not-a-real-provider", False)],
)
@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_autoscaling_metrics_provider_type_schema(
    mock_get_file_contents, provider_type, expected
):
    mock_get_file_contents.return_value = f"""
main:
    autoscaling:
        metrics_providers:
        - type: {provider_type}
"""
    assert validate_schema("unused_service_path.yaml", "eks") is expected


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_k8s_namespace_schema_good(mock_get_file_contents, capsys):
    mock_get_file_contents.return_value = """
main:
    namespace: this-is-good
"""
    for schema_type in ["kubernetes", "eks"]:
        assert validate_schema("unused_service_path.yaml", schema_type)

    output, _ = capsys.readouterr()
    assert SCHEMA_VALID in output


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_k8s_namespace_schema_bad(mock_get_file_contents, capsys):
    mock_get_file_contents.return_value = """
main:
    namspace: bad_namespace
"""
    for schema_type in ["kubernetes", "eks"]:
        assert not validate_schema("unused_service_path.yaml", schema_type)

        output, _ = capsys.readouterr()
        assert SCHEMA_INVALID in output


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_kubernetes_validate_schema_list_hashes_good(mock_get_file_contents, capsys):
    kubernetes_content = """
---
main_worker:
  cpus: 0.1
  instances: 2
  mem: 250
  disk: 512
  cmd: virtualenv_run/bin/python adindexer/adindex_worker.py
  healthcheck_mode: cmd
  healthcheck_cmd: '/bin/true'
_main_http:
  cpus: 0.1
  instances: 2
  mem: 250
  disk: 512
  registrations: ['foo.bar', 'bar.baz']
"""
    mock_get_file_contents.return_value = kubernetes_content
    for schema_type in ["kubernetes", "eks"]:
        assert validate_schema("unused_service_path.yaml", schema_type)
        output, _ = capsys.readouterr()
        assert SCHEMA_VALID in output


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_validate_instance_names(mock_get_file_contents, capsys):
    fake_instances = {
        "a_________________________________________a": {},
        "b_________________________________________b": {},
    }
    assert not validate_instance_names(fake_instances, "fake_path")
    output, _ = capsys.readouterr()
    assert "Length of instance name" in output


def test_validate_firewall_cidrs_valid():
    config = {
        "main": {
            "firewall": {
                "egress": [
                    {"to_cidrs": ["52.94.0.0/16", "10.0.0.0/8"], "ports": []},
                    {"to_services": ["some-service"]},
                ],
                "ingress": [
                    {"from_cidrs": ["10.0.0.0/8"], "ports": []},
                ],
            }
        }
    }
    assert validate_firewall_cidrs(config, "fake_path/eks-fake-cluster.yaml")


@pytest.mark.parametrize(
    "bad_cidr", ["not-a-cidr", "52.94.0.999/16", "10.0.0.0/33", "10.0.0.1/8"]
)
def test_validate_cidrs_invalid(bad_cidr):
    errors: List[str] = []
    _validate_cidrs({"to_cidrs": [bad_cidr]}, "egress", "main", errors)
    assert errors == [f"main.egress.to_cidrs: {bad_cidr}"]


def test_validate_cidrs_valid():
    errors: List[str] = []
    _validate_cidrs(
        {"to_cidrs": ["10.0.0.0/8"], "ports": [{"protocol": "TCP", "port": 443}]},
        "egress",
        "main",
        errors,
    )
    assert errors == []


def test_validate_firewall_cidrs_absent_block():
    assert validate_firewall_cidrs({"main": {"cpus": 0.5}}, "fake_path")
    assert validate_firewall_cidrs({"main": {}}, "fake_path")


@pytest.mark.parametrize(
    "mock_config, expected",
    (
        ({}, False),
        ({"upper_bound": None}, False),
        ({"lower_bound": None}, False),
        ({"lower_bound": None, "upper_bound": None}, False),
        ({"lower_bound": 1, "upper_bound": None}, True),
        ({"lower_bound": None, "upper_bound": 1}, True),
        ({"lower_bound": 1}, True),
        ({"upper_bound": 1}, True),
    ),
)
def test_validate_rollback_bounds(mock_config, expected):
    assert (
        validate_rollback_bounds(
            {
                "prometheus": [
                    {
                        "query": "test",
                        **mock_config,
                    }
                ]
            },
            "fake_path",
        )
        is expected
    )


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_kubernetes_validate_understands_underscores(mock_get_file_contents, capsys):
    kubernetes_content = """
---
_template: &template
  foo: bar

main:
  cpus: 0.1
  instances: 2
  env:
    <<: *template
"""
    mock_get_file_contents.return_value = kubernetes_content
    for schema_type in ["kubernetes", "eks"]:
        assert validate_schema("unused_service_path.yaml", schema_type)
        output, _ = capsys.readouterr()
        assert SCHEMA_VALID in output


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_kubernetes_validate_schema_healthcheck_non_cmd(mock_get_file_contents, capsys):
    kubernetes_content = """
---
main_worker:
  cpus: 0.1
  instances: 2
  mem: 250
  disk: 512
  cmd: virtualenv_run/bin/python adindexer/adindex_worker.py
  healthcheck_mode: tcp
"""
    mock_get_file_contents.return_value = kubernetes_content
    for schema_type in ["kubernetes", "eks"]:
        assert validate_schema("unused_service_path.yaml", schema_type)
        output, _ = capsys.readouterr()
        assert SCHEMA_VALID in output
        kubernetes_content = """
---
main_worker:
  cpus: 0.1
  instances: 2
  mem: 250
  disk: 512
  cmd: virtualenv_run/bin/python adindexer/adindex_worker.py
"""
    mock_get_file_contents.return_value = kubernetes_content
    for schema_type in ["kubernetes", "eks"]:
        assert validate_schema("unused_service_path.yaml", schema_type)
        output, _ = capsys.readouterr()
        assert SCHEMA_VALID in output


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_kubernetes_validate_id(mock_get_file_contents, capsys):
    kubernetes_content = """
---
valid:
  cpus: 0.1
  instances: 2
  mem: 250
  disk: 512
  cmd: virtualenv_run/bin/python adindexer/adindex_worker.py
"""
    mock_get_file_contents.return_value = kubernetes_content
    for schema_type in ["kubernetes", "eks"]:
        assert validate_schema("unused_service_path.yaml", schema_type)
        output, _ = capsys.readouterr()
        assert SCHEMA_VALID in output

    kubernetes_content = """
---
this_is_okay_too_1:
  cpus: 0.1
  instances: 2
  mem: 250
  disk: 512
  cmd: virtualenv_run/bin/python adindexer/adindex_worker.py
"""
    mock_get_file_contents.return_value = kubernetes_content
    for schema_type in ["kubernetes", "eks"]:
        assert validate_schema("unused_service_path.yaml", schema_type)
        output, _ = capsys.readouterr()
        assert SCHEMA_VALID in output

    kubernetes_content = """
---
dashes-are-okay-too:
  cpus: 0.1
  instances: 2
  mem: 250
  disk: 512
  cmd: virtualenv_run/bin/python adindexer/adindex_worker.py
"""
    mock_get_file_contents.return_value = kubernetes_content
    for schema_type in ["kubernetes", "eks"]:
        assert validate_schema("unused_service_path.yaml", schema_type)
        get_config_file_dict.cache_clear()  # HACK: ensure cache is cleared for future calls
        output, _ = capsys.readouterr()
        assert SCHEMA_VALID in output

    kubernetes_content = """
---
main_worker_CAPITALS_INVALID:
  cpus: 0.1
  instances: 2
  mem: 250
  disk: 512
  cmd: virtualenv_run/bin/python adindexer/adindex_worker.py
"""
    mock_get_file_contents.return_value = kubernetes_content
    for schema_type in ["kubernetes", "eks"]:
        assert not validate_schema("unused_service_path.yaml", schema_type)
        get_config_file_dict.cache_clear()  # HACK: ensure cache is cleared for future calls
        output, _ = capsys.readouterr()
        assert SCHEMA_INVALID in output

    kubernetes_content = """
---
$^&*()(&*^%&definitely_not_okay:
  cpus: 0.1
  instances: 2
  mem: 250
  disk: 512
  cmd: virtualenv_run/bin/python adindexer/adindex_worker.py
"""
    mock_get_file_contents.return_value = kubernetes_content
    for schema_type in ["kubernetes", "eks"]:
        assert not validate_schema("unused_service_path.yaml", schema_type)
        output, _ = capsys.readouterr()
        assert SCHEMA_INVALID in output


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_kubernetes_validate_schema_healthcheck_cmd_has_cmd(
    mock_get_file_contents, capsys
):
    kubernetes_content = """
---
main_worker:
  cpus: 0.1
  instances: 2
  mem: 250
  disk: 512
  cmd: virtualenv_run/bin/python adindexer/adindex_worker.py
  healthcheck_mode: cmd
"""
    mock_get_file_contents.return_value = kubernetes_content
    for schema_type in ["kubernetes", "eks"]:
        assert not validate_schema("unused_service_path.yaml", schema_type)
        get_config_file_dict.cache_clear()  # HACK: ensure cache is cleared for future calls
        output, _ = capsys.readouterr()
        assert SCHEMA_INVALID in output
        kubernetes_content = """
---
main_worker:
  cpus: 0.1
  instances: 2
  mem: 250
  disk: 512
  cmd: virtualenv_run/bin/python adindexer/adindex_worker.py
  healthcheck_mode: cmd
  healthcheck_cmd: '/bin/true'
"""
    mock_get_file_contents.return_value = kubernetes_content
    for schema_type in ["kubernetes", "eks"]:
        assert validate_schema("unused_service_path.yaml", schema_type)
        get_config_file_dict.cache_clear()  # HACK: ensure cache is cleared for future calls
        output, _ = capsys.readouterr()
        assert SCHEMA_VALID in output


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_kubernetes_validate_schema_keys_outside_instance_blocks_bad(
    mock_get_file_contents, capsys
):
    mock_get_file_contents.return_value = """
{
    "main": {
        "instances": 5
    },
    "page": false
}
"""
    for schema_type in ["kubernetes", "eks"]:
        assert not validate_schema("unused_service_path.json", schema_type)
        get_config_file_dict.cache_clear()  # HACK: ensure cache is cleared for future calls

        output, _ = capsys.readouterr()
        assert SCHEMA_INVALID in output


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_kubernetes_validate_invalid_key_bad(mock_get_file_contents, capsys):
    mock_get_file_contents.return_value = """
{
    "main": {
        "fake_key": 5
    }
}
"""
    for schema_type in ["kubernetes", "eks"]:
        assert not validate_schema("unused_service_path.json", schema_type)

        output, _ = capsys.readouterr()
        assert SCHEMA_INVALID in output


@pytest.mark.parametrize(
    "iam_role, expected, instance_type",
    [
        ("not_an_arn", False, "kubernetes"),
        ("not_an_arn", False, "eks"),
        ("arn:aws:iam::12345678:role/some_role", True, "kubernetes"),
        ("arn:aws:iam::12345678:role/some_role", True, "eks"),
        ("arn:aws:iam::12345678:role/Some_Capitalized_Role", True, "kubernetes"),
        ("arn:aws:iam::12345678:role/Some_Capitalized_Role", True, "eks"),
        ("arn:aws:iam::12345678::role/malformed_role", False, "kubernetes"),
        ("arn:aws:iam::12345678::role/malformed_role", False, "eks"),
    ],
)
def test_instance_validate_schema_iam_role(
    iam_role,
    expected,
    instance_type,
    capsys,
):
    instance_content = f"""
test_instance:
  iam_role: {iam_role}
"""
    with patch(
        "paasta_tools.cli.cmds.validate.get_file_contents", autospec=True
    ) as mock_get_file_contents:
        mock_get_file_contents.return_value = instance_content
        assert validate_schema("unused_service_path.yaml", instance_type) == expected
        expected_output = SCHEMA_VALID if expected else SCHEMA_INVALID
        output, _ = capsys.readouterr()
        assert expected_output in output


@pytest.mark.parametrize(
    "iam_role, service_account_name, instance_type, expected",
    [
        ("arn:aws:iam::12345678:role/some_role", None, "kubernetes", True),
        ("arn:aws:iam::12345678:role/some_role", None, "eks", True),
        ("arn:aws:iam::12345678:role/some_role", "some_svc_account", "eks", False),
        (None, "some_svc_account", "eks", True),
    ],
)
def test_instance_validate_schema_sa_and_iam_role(
    iam_role,
    service_account_name,
    instance_type,
    expected,
    capsys,
):
    instance_content = f"""
test_instance:
  {"iam_role: "+iam_role if iam_role else ""}
  {"service_account_name: "+service_account_name if service_account_name else ""}
"""
    with patch(
        "paasta_tools.cli.cmds.validate.get_file_contents", autospec=True
    ) as mock_get_file_contents:
        mock_get_file_contents.return_value = instance_content
        assert validate_schema("unused_service_path.yaml", instance_type) == expected
        expected_output = SCHEMA_VALID if expected else SCHEMA_INVALID
        output, _ = capsys.readouterr()
        assert expected_output in output


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_tron_validate_schema_understands_underscores(mock_get_file_contents, capsys):
    tron_content = """
_my_template: &a_template
  actions:
    first:
      command: echo hello world

test_job:
  node: batch_box
  schedule:
    type: cron
    value: "0 7 * * 5"
  <<: *a_template
"""
    mock_get_file_contents.return_value = tron_content
    assert validate_schema("unused_service_path.yaml", "tron")
    output, _ = capsys.readouterr()
    assert SCHEMA_VALID in output


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_tron_validate_schema_job_extra_properties_bad(mock_get_file_contents, capsys):
    tron_content = """
test_job:
  node: batch_box
  schedule: "daily 04:00:00"
  unexpected: 100
  actions:
    first:
      command: echo hello world
"""
    mock_get_file_contents.return_value = tron_content
    assert not validate_schema("unused_service_path.yaml", "tron")
    output, _ = capsys.readouterr()
    assert SCHEMA_INVALID in output


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_tron_validate_schema_actions_extra_properties_bad(
    mock_get_file_contents, capsys
):
    tron_content = """
test_job:
  node: batch_box
  schedule: "daily 04:00:00"
  actions:
    first:
      command: echo hello world
      something_else: true
"""
    mock_get_file_contents.return_value = tron_content
    assert not validate_schema("unused_service_path.yaml", "tron")
    output, _ = capsys.readouterr()
    assert SCHEMA_INVALID in output


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
def test_tron_validate_schema_cleanup_action_extra_properties_bad(
    mock_get_file_contents, capsys
):
    tron_content = """
test_job:
  node: batch_box
  schedule: "daily 04:00:00"
  actions:
    first:
      command: echo hello world
  cleanup_action:
    command: rm output
    other_key: value
"""
    mock_get_file_contents.return_value = tron_content
    assert not validate_schema("unused_service_path.yaml", "tron")
    output, _ = capsys.readouterr()
    assert SCHEMA_INVALID in output


@pytest.mark.parametrize(
    "iam_role, expected",
    [
        ("not_an_arn", False),
        ("arn:aws:iam::12345678:role/some_role", True),
        ("arn:aws:iam::12345678:role/Some_Capitalized_Role", True),
        ("arn:aws:iam::12345678::role/malformed_role", False),
    ],
)
def test_tron_validate_schema_iam_role(iam_role, expected, capsys):
    tron_content = f"""
test_job:
  node: paasta
  schedule: "daily 04:00:00"
  actions:
    first:
      iam_role: {iam_role}
      command: echo hello world
"""
    with patch(
        "paasta_tools.cli.cmds.validate.get_file_contents", autospec=True
    ) as mock_get_file_contents:
        mock_get_file_contents.return_value = tron_content
        assert validate_schema("unused_service_path.yaml", "tron") == expected
        output, _ = capsys.readouterr()
        expected_output = SCHEMA_VALID if expected else SCHEMA_INVALID
        assert expected_output in output


@pytest.mark.parametrize(
    "iam_role, service_account_name, expected",
    [
        ("arn:aws:iam::12345678:role/some_role", None, True),
        ("arn:aws:iam::12345678:role/some_role", "some_svc_account", False),
        (None, "some_svc_account", True),
    ],
)
def test_tron_validate_schema_sa_and_iam_role(
    iam_role,
    service_account_name,
    expected,
    capsys,
):
    tron_content = f"""
test_job:
  node: paasta
  schedule: "daily 04:00:00"
  actions:
    first:
      {"iam_role: "+iam_role if iam_role else ""}
      {"service_account_name: "+service_account_name if service_account_name else ""}
      command: echo hello world
"""
    with patch(
        "paasta_tools.cli.cmds.validate.get_file_contents", autospec=True
    ) as mock_get_file_contents:
        mock_get_file_contents.return_value = tron_content
        assert validate_schema("unused_service_path.yaml", "tron") == expected
        output, _ = capsys.readouterr()
        expected_output = SCHEMA_VALID if expected else SCHEMA_INVALID
        assert expected_output in output


@pytest.mark.parametrize(
    "mock_content",
    (
        """\
    conditions:
        signalfx: []
        prometheus: []
        splunk: []
    """,
        """\
    conditions:
        signalfx: []
        prometheus: []
        splunk: []
    rollback_window_s: 1000
    check_interval_s: 10
    enable_slo_rollback: false
    allowed_failing_queries: 1
    """,
        """\
    conditions:
        signalfx: []
        splunk: []
    """,
        """\
    conditions:
        splunk:
            - query: "some fun splunk query here"
              upper_bound: 100
              lower_bound: null
    """,
        """\
    conditions:
        splunk:
            - query: "some fun splunk query here"
              upper_bound: 100
    """,
        """\
    conditions:
        splunk:
            - query: "some fun splunk query here"
              query_type: results
              upper_bound: 100
              dry_run: true
    """,
    ),
)
def test_rollback_validate_schema(mock_content, capsys):
    # TODO: if we wanted to get fancy, we could use some advanced pytest
    # parametrization to get an exhaustive test of all sources (in this
    # test and in test_rollback_validate_schema_invalid), but that doesn't
    # seem worth it at the moment
    with mock.patch(
        "paasta_tools.cli.cmds.validate.get_file_contents",
        autospec=True,
        return_value=mock_content,
    ):
        assert validate_schema("rollback-not-real.yaml", "rollback")
    output, _ = capsys.readouterr()
    assert SCHEMA_VALID in output


@pytest.mark.parametrize(
    "mock_content",
    (
        "",
        "not_a_property: true",
        "conditions: []",
        """\
        conditions:
            splunk:
                - upper_bound: 100
        """,
        """\
        conditions:
            splunk:
                - query: testing...
                  upper_bound: "100"
        """,
        """\
        conditions:
            splunk:
                - query: testing...
                  query_type: "100"
        """,
        """\
        conditions:
            prometheus:
                - query: testing...
                  query_type: "results"
        """,
        """\
    conditions:
        splarnk:
            - query: "some fun splunk query here"
              query_type: results
              upper_bound: 100
              dry_run: true
    """,
    ),
)
def test_rollback_validate_schema_invalid(mock_content, capsys):
    with mock.patch(
        "paasta_tools.cli.cmds.validate.get_file_contents",
        autospec=True,
        return_value=mock_content,
    ):
        assert not validate_schema("rollback-not-real.yaml", "rollback")
    output, _ = capsys.readouterr()
    assert SCHEMA_INVALID in output


@pytest.mark.parametrize(
    "lb_policy, hash_header, expected",
    (
        ("RING_HASH", "x-user-id", True),
        ("RING_HASH", "':authority'", True),
        ("RING_HASH", "''", False),
        ("RING_HASH", "1", False),
        ("RING_HASH", "x_user.id~", True),
        ("RING_HASH", "':'", False),
        ("RING_HASH", "'::authority'", False),
        ("RING_HASH", "'x-user id'", False),
        ("RING_HASH", "'x-user:id'", False),
        ("RING_HASH", "'x-user/id'", False),
        ("RING_HASH", "{name: x-user-id}", False),
        ("RING_HASH", "[x-user-id]", False),
        ("ROUND_ROBIN", "x-user-id", False),
        (None, "x-user-id", False),
    ),
)
def test_smartstack_validate_schema_hash_header(
    lb_policy, hash_header, expected, capsys
):
    mock_content = (
        "main:\n"
        "  proxy_port: 20000\n"
        + (f"  lb_policy: {lb_policy}\n" if lb_policy else "")
        + f"  hash_header: {hash_header}\n"
    )
    with mock.patch(
        "paasta_tools.cli.cmds.validate.get_file_contents",
        autospec=True,
        return_value=mock_content,
    ):
        assert validate_schema("smartstack.yaml", "smartstack") == expected
    output, _ = capsys.readouterr()
    assert (SCHEMA_VALID if expected else SCHEMA_INVALID) in output


@patch("paasta_tools.cli.cmds.validate.list_tron_clusters", autospec=True)
@patch("paasta_tools.cli.cmds.validate.validate_complete_config", autospec=True)
def test_validate_tron_with_service_invalid(
    mock_validate_tron_config, mock_list_clusters, capsys
):
    mock_list_clusters.return_value = ["dev", "stage", "prod"]
    mock_validate_tron_config.side_effect = [[], ["some error"], []]

    assert not validate_tron("soa/my_service")
    mock_list_clusters.assert_called_once_with("my_service", "soa")
    expected_calls = [
        mock.call("my_service", cluster, "soa")
        for cluster in mock_list_clusters.return_value
    ]
    assert mock_validate_tron_config.call_args_list == expected_calls

    output, _ = capsys.readouterr()
    assert "some error" in output


@patch("paasta_tools.cli.cmds.validate.list_tron_clusters", autospec=True)
@patch("paasta_tools.cli.cmds.validate.validate_complete_config", autospec=True)
def test_validate_tron_with_service_valid(
    mock_validate_tron_config, mock_list_clusters, capsys
):
    mock_list_clusters.return_value = ["dev", "prod"]
    mock_validate_tron_config.side_effect = [[], []]

    assert validate_tron("soa/my_service")
    mock_list_clusters.assert_called_once_with("my_service", "soa")
    expected_calls = [
        mock.call("my_service", cluster, "soa")
        for cluster in mock_list_clusters.return_value
    ]
    assert mock_validate_tron_config.call_args_list == expected_calls

    output, _ = capsys.readouterr()
    assert "tron-dev.yaml is valid" in output


def test_check_service_path_none(capsys):
    service_path = None
    assert not check_service_path(service_path)

    output, _ = capsys.readouterr()
    assert "%s is not a directory" % service_path in output


@patch("paasta_tools.cli.cmds.validate.os.path.isdir", autospec=True)
def test_check_service_path_empty(mock_isdir, capsys):
    mock_isdir.return_value = True
    service_path = "fake/path"
    assert not check_service_path(service_path)

    output, _ = capsys.readouterr()
    assert "%s does not contain any .yaml files" % service_path in output


@patch("paasta_tools.cli.cmds.validate.os.path.isdir", autospec=True)
@patch("paasta_tools.cli.cmds.validate.glob", autospec=True)
def test_check_service_path_good(mock_glob, mock_isdir):
    mock_isdir.return_value = True
    mock_glob.return_value = True
    service_path = "fake/path"
    assert check_service_path(service_path)


@patch("paasta_tools.cli.cmds.validate.load_system_paasta_config", autospec=True)
@patch("paasta_tools.cli.cmds.validate.get_service_instance_list", autospec=True)
@patch("paasta_tools.cli.cmds.validate.list_clusters", autospec=True)
def test_validate_unique_service_name_success(
    mock_list_clusters,
    mock_get_service_instance_list,
    mock_load_system_paasta_config,
):
    mock_load_system_paasta_config.return_value.get_skip_unique_instance_name_validation_services.return_value = (
        []
    )
    service_name = "service_1"
    mock_list_clusters.return_value = ["cluster_1"]
    mock_get_service_instance_list.return_value = [
        (service_name, "instance_1"),
        (service_name, "instance_2"),
        (service_name, "instance_3"),
    ]
    assert validate_unique_instance_names(f"soa/{service_name}")


@patch("paasta_tools.cli.cmds.validate.load_system_paasta_config", autospec=True)
@patch("paasta_tools.cli.cmds.validate.get_service_instance_list", autospec=True)
@patch("paasta_tools.cli.cmds.validate.list_clusters", autospec=True)
def test_validate_unique_service_name_failure(
    mock_list_clusters,
    mock_get_service_instance_list,
    mock_load_system_paasta_config,
    capsys,
):
    mock_load_system_paasta_config.return_value.get_skip_unique_instance_name_validation_services.return_value = (
        []
    )
    service_name = "service_1"
    mock_list_clusters.return_value = ["cluster_1"]
    mock_get_service_instance_list.return_value = [
        (service_name, "instance_1"),
        (service_name, "instance_2"),
        (service_name, "instance_1"),
    ]
    assert not validate_unique_instance_names(f"soa/{service_name}")

    output, _ = capsys.readouterr()
    assert "instance_1" in output


@patch("paasta_tools.cli.cmds.validate.load_system_paasta_config", autospec=True)
@patch("paasta_tools.cli.cmds.validate.get_service_instance_list", autospec=True)
@patch("paasta_tools.cli.cmds.validate.list_clusters", autospec=True)
def test_validate_unique_instance_names_skip(
    mock_list_clusters,
    mock_get_service_instance_list,
    mock_load_system_paasta_config,
):
    service_name = "service_1"
    mock_load_system_paasta_config.return_value.get_skip_unique_instance_name_validation_services.return_value = [
        service_name
    ]
    mock_list_clusters.return_value = ["cluster_1"]
    mock_get_service_instance_list.return_value = [
        (service_name, "instance_1"),
        (service_name, "instance_2"),
        (service_name, "instance_1"),
    ]
    assert validate_unique_instance_names(f"soa/{service_name}")
    # Should not even call list_clusters since we skip early
    mock_list_clusters.assert_not_called()


@patch(
    "paasta_tools.cli.cmds.validate.load_all_instance_configs_for_service",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.validate.list_clusters", autospec=True)
@patch("paasta_tools.cli.cmds.validate.path_to_soa_dir_service", autospec=True)
@patch("paasta_tools.cli.cmds.validate.load_system_paasta_config", autospec=True)
@patch("paasta_tools.cli.cmds.validate.check_secrets_for_instance", autospec=True)
def test_validate_secrets(
    mock_check_secrets_for_instance,
    mock_load_system_paasta_config,
    mock_path_to_soa_dir_service,
    mock_list_clusters,
    mock_load_all_instance_configs_for_service,
    capsys,
):
    mock_path_to_soa_dir_service.return_value = ("fake_soa_dir", "fake_service")
    mock_list_clusters.return_value = ["fake_cluster"]
    mock_load_system_paasta_config.return_value = mock.Mock(
        get_vault_cluster_config=mock.Mock(
            return_value={"fake_cluster": "fake_vault_env"}
        )
    )
    mock_paasta_instance = mock.Mock(
        config_dict={"env": {"SUPER_SECRET1": "SECRET(secret1)"}}
    )
    mock_paasta_instance2 = mock.Mock(
        config_dict={"env": {"SUPER_SECRET1": "SHARED_SECRET(secret1)"}}
    )
    mock_load_all_instance_configs_for_service.return_value = [
        ("fake_instance", mock_paasta_instance),
        ("fake_instance", mock_paasta_instance2),
    ]
    mock_check_secrets_for_instance.return_value = True
    assert validate_secrets("fake-service-path"), capsys
    captured = capsys.readouterr()
    assert "No orphan secrets found" in captured.out
    assert mock_check_secrets_for_instance.call_count == 2


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
@patch("paasta_tools.cli.cmds.validate.os.path.isfile", autospec=True)
def test_check_secrets_for_instance(mock_isfile, mock_get_file_contents):
    instance_config_dict = {"env": {"SUPER_SECRET1": "SECRET(secret1)"}}
    overriding_service = "fake-other-service-name"
    soa_dir = "fake_soa_dir"
    service = "fake-service-name"
    vault_env = "fake_vault_env"
    secret_content = """
{
    "environments": {
        "fake_vault_env": {
            "ciphertext": "bla"
        }
    }
}
"""
    mock_get_file_contents.return_value = secret_content
    mock_isfile.return_value = True
    assert check_secrets_for_instance(instance_config_dict, soa_dir, service, vault_env)
    mock_get_file_contents.assert_called_with(
        "fake_soa_dir/fake-service-name/secrets/secret1.json"
    )
    instance_config_dict = {"env": {"SUPER_SECRET1": "SHARED_SECRET(secret1)"}}
    assert check_secrets_for_instance(instance_config_dict, soa_dir, service, vault_env)
    mock_get_file_contents.assert_called_with(
        "fake_soa_dir/_shared/secrets/secret1.json"
    )

    # validation should also work on instances with service: override.
    instance_config_dict = {
        "env": {"SUPER_SECRET1": "SECRET(secret1)"},
        "service": overriding_service,
    }
    mock_get_file_contents.return_value = secret_content
    mock_isfile.return_value = True
    assert check_secrets_for_instance(instance_config_dict, soa_dir, service, vault_env)
    mock_get_file_contents.assert_called_with(
        f"{soa_dir}/{overriding_service}/secrets/secret1.json"
    )


@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
@patch("paasta_tools.cli.cmds.validate.os.path.isfile", autospec=True)
def test_check_secrets_for_instance_missing_secret(
    mock_isfile, mock_get_file_contents, capsys
):
    instance_config_dict = {"env": {"SUPER_SECRET1": "SECRET(secret1)"}}
    soa_dir = "fake_soa_dir"
    service = "fake-service-name"
    vault_env = "even_more_fake_vault_env"
    secret_content = """
{
    "environments": {
        "fake_vault_env": {
            "ciphertext": "bla"
        }
    }
}
"""
    mock_get_file_contents.return_value = secret_content
    mock_isfile.return_value = True
    assert not check_secrets_for_instance(
        instance_config_dict, soa_dir, service, vault_env
    ), capsys
    captured = capsys.readouterr()
    assert (
        "Secret secret1 not defined for ecosystem even_more_fake_vault_env on secret file fake_soa_dir/fake-service-name/secrets/secret1.json"
        in captured.out
    )


@patch(
    "paasta_tools.cli.cmds.validate.load_all_instance_configs_for_service",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.validate.list_clusters", autospec=True)
@patch("paasta_tools.cli.cmds.validate.path_to_soa_dir_service", autospec=True)
@pytest.mark.parametrize(
    "autoscaling_config,registrations,instance_type,expected",
    [
        (
            {
                "metrics_providers": [
                    {"type": METRICS_PROVIDER_WORKER_LOAD, "setpoint": 0.55}
                ]
            },
            [],
            "kubernetes",
            True,
        ),
        (
            {
                "metrics_providers": [
                    {"type": METRICS_PROVIDER_WORKER_LOAD, "setpoint": 0.55},
                    {"type": METRICS_PROVIDER_CPU, "decision_policy": "bespoke"},
                ]
            },
            [],
            "kubernetes",
            False,
        ),
        (
            {
                "metrics_providers": [
                    {"type": METRICS_PROVIDER_WORKER_LOAD, "setpoint": 0.55},
                    {"type": METRICS_PROVIDER_WORKER_LOAD, "setpoint": 0.35},
                ]
            },
            [],
            "kubernetes",
            False,
        ),
        (
            {"metrics_providers": [{"type": METRICS_PROVIDER_ACTIVE_REQUESTS}]},
            [],
            "kubernetes",
            True,
        ),
        (
            {
                "metrics_providers": [
                    {
                        "type": METRICS_PROVIDER_ACTIVE_REQUESTS,
                        "desired_active_requests_per_replica": 5,
                    }
                ]
            },
            [],
            "kubernetes",
            True,
        ),
        (
            {
                "metrics_providers": [
                    {
                        "type": METRICS_PROVIDER_ACTIVE_REQUESTS,
                        "desired_active_requests_per_replica": 5,
                    }
                ]
            },
            ["fake_service.abc"],
            "kubernetes",
            True,
        ),
        (
            {
                "metrics_providers": [
                    {
                        "type": METRICS_PROVIDER_ACTIVE_REQUESTS,
                        "desired_active_requests_per_replica": 5,
                    }
                ]
            },
            ["fake_service.abc", "fake_service.def"],
            "kubernetes",
            False,
        ),
        (
            {
                "metrics_providers": [
                    {"type": METRICS_PROVIDER_WORKER_LOAD, "setpoint": 0.55}
                ]
            },
            [],
            "eks",
            True,
        ),
        (
            {"metrics_providers": [{"type": METRICS_PROVIDER_MEMORY, "setpoint": 0.8}]},
            [],
            "kubernetes",
            True,
        ),
        (
            {"metrics_providers": [{"type": METRICS_PROVIDER_MEMORY, "setpoint": 0.8}]},
            [],
            "eks",
            True,
        ),
        (
            {
                "metrics_providers": [
                    {"type": METRICS_PROVIDER_MEMORY, "setpoint": 0.8},
                    {"type": METRICS_PROVIDER_WORKER_LOAD, "setpoint": 0.55},
                ]
            },
            [],
            "kubernetes",
            True,
        ),
        (
            {
                "metrics_providers": [
                    {"type": METRICS_PROVIDER_TEMPORAL, "setpoint": 0.8}
                ]
            },
            [],
            "eks",
            True,
        ),
        (
            {
                "metrics_providers": [
                    {
                        "type": METRICS_PROVIDER_TEMPORAL,
                        "desired_active_requests_per_replica": 2,
                    }
                ]
            },
            [],
            "eks",
            False,
        ),
        (
            {
                "metrics_providers": [
                    {"type": METRICS_PROVIDER_TEMPORAL, "metrics_query": "up"}
                ]
            },
            [],
            "eks",
            False,
        ),
    ],
)
def test_validate_autoscaling_configs(
    mock_path_to_soa_dir_service,
    mock_list_clusters,
    mock_load_all_instance_configs_for_service,
    autoscaling_config,
    registrations,
    instance_type,
    expected,
):
    mock_path_to_soa_dir_service.return_value = ("fake_soa_dir", "fake_service")
    mock_list_clusters.return_value = ["fake_cluster"]
    mock_load_all_instance_configs_for_service.return_value = [
        (
            "fake_instance1",
            mock.Mock(
                get_instance=mock.Mock(return_value="fake_instance1"),
                get_instance_type=mock.Mock(return_value="kubernetes"),
                get_config_path=mock.Mock(
                    return_value="fake_soa_dir/fake_service/eks-fake_cluster.yaml"
                ),
                is_autoscaling_enabled=mock.Mock(return_value=True),
                get_autoscaling_params=mock.Mock(return_value=autoscaling_config),
                get_registrations=mock.Mock(return_value=registrations),
            ),
        )
    ]

    with mock.patch(
        "paasta_tools.cli.cmds.validate.load_system_paasta_config",
        autospec=True,
        return_value=SystemPaastaConfig(
            config={"skip_cpu_override_validation": ["not-a-real-service"]},
            directory="/some/test/dir",
        ),
    ):
        assert validate_autoscaling_configs("fake-service-path") is expected


@pytest.mark.parametrize(
    "has_cpu_override,annotation,expected,instance_type",
    [
        (True, "# overridexxx-cpu-setting", False, "kubernetes"),
        (True, "# override-cpu-setting", False, "kubernetes"),
        (True, "", False, "kubernetes"),
        (False, "", False, "kubernetes"),
        (True, "# override-cpu-setting (PAASTA-17522)", True, "kubernetes"),
        (True, "# overridexxx-cpu-setting", False, "eks"),
        (True, "# override-cpu-setting", False, "eks"),
        (True, "", False, "eks"),
        (True, "# override-cpu-setting (PAASTA-17522)", True, "eks"),
    ],
)
@patch("paasta_tools.cli.cmds.validate.get_file_contents", autospec=True)
@patch(
    "paasta_tools.cli.cmds.validate.load_all_instance_configs_for_service",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.validate.list_clusters", autospec=True)
@patch("paasta_tools.cli.cmds.validate.path_to_soa_dir_service", autospec=True)
def test_validate_cpu_autotune_override(
    mock_path_to_soa_dir_service,
    mock_list_clusters,
    mock_load_all_instance_configs_for_service,
    mock_get_file_contents,
    has_cpu_override,
    annotation,
    expected,
    instance_type,
):
    metrics_providers = [
        {"type": METRICS_PROVIDER_CPU, "setpoint": 0.8},
        {"type": METRICS_PROVIDER_WORKER_LOAD, "setpoint": 0.4},
    ]

    mock_path_to_soa_dir_service.return_value = ("fake_soa_dir", "fake_service")
    mock_list_clusters.return_value = ["fake_cluster"]
    mock_load_all_instance_configs_for_service.return_value = [
        (
            "fake_instance1",
            mock.Mock(
                get_instance=mock.Mock(return_value="fake_instance1"),
                get_instance_type=mock.Mock(return_value=instance_type),
                get_config_path=mock.Mock(
                    return_value=f"fake_soa_dir/fake_service/{instance_type}-fake_cluster.yaml"
                ),
                is_autoscaling_enabled=mock.Mock(return_value=True),
                get_autoscaling_params=mock.Mock(
                    return_value={
                        "metrics_providers": metrics_providers,
                    }
                ),
            ),
        )
    ]
    mock_get_file_contents.return_value = """
---
fake_instance1:
  mem: 2
"""
    if has_cpu_override:
        mock_get_file_contents.return_value += f"""
  cpus: 1 {annotation}
"""

    with mock.patch(
        "paasta_tools.cli.cmds.validate.load_system_paasta_config",
        autospec=True,
        return_value=SystemPaastaConfig(
            config={"skip_cpu_override_validation": ["not-a-real-service"]},
            directory="/some/test/dir",
        ),
    ):
        assert validate_autoscaling_configs("fake-service-path") is expected


@pytest.mark.parametrize(
    "schedule, starting_from, num_runs, expected",
    [
        (
            "0 22 * * 1-5",
            datetime.datetime(2022, 4, 12, 0, 0),
            5,
            [
                datetime.datetime(2022, 4, 12, 22, 0),
                datetime.datetime(2022, 4, 13, 22, 0),
                datetime.datetime(2022, 4, 14, 22, 0),
                datetime.datetime(2022, 4, 15, 22, 0),
                datetime.datetime(2022, 4, 18, 22, 0),
            ],
        ),
        (
            "5 4 * * *",
            datetime.datetime(2020, 12, 4, 18, 0),
            2,
            [
                datetime.datetime(2020, 12, 5, 4, 5),
                datetime.datetime(2020, 12, 6, 4, 5),
            ],
        ),
        (
            "0 17 29 2 *",
            datetime.datetime(2022, 4, 12, 0, 0),
            3,
            [
                datetime.datetime(2024, 2, 29, 17, 0),
                datetime.datetime(2028, 2, 29, 17, 0),
                datetime.datetime(2032, 2, 29, 17, 0),
            ],
        ),
    ],
)
def test_list_upcoming_runs(schedule, starting_from, num_runs, expected):
    assert list_upcoming_runs(schedule, starting_from, num_runs) == expected


def test_list_upcoming_runs_with_hashed_schedule():
    assert list_upcoming_runs(
        "H/15 * * * *",
        datetime.datetime(2020, 1, 1),
        num_runs=2,
        hash_id="hello",
    ) == [
        datetime.datetime(2020, 1, 1, 0, 10),
        datetime.datetime(2020, 1, 1, 0, 25),
    ]


@patch("paasta_tools.cli.cmds.validate.list_upcoming_runs", autospec=True)
def test_get_upcoming_runs_uses_fully_qualified_job_name(mock_list_upcoming_runs):
    config = mock.Mock()
    config.get_time_zone.return_value = "UTC"
    config.get_service.return_value = "my_service"
    config.get_name.return_value = "my_job"

    get_upcoming_runs(config, "H H * * *")

    assert mock_list_upcoming_runs.call_args.kwargs["hash_id"] == "my_service.my_job"


@pytest.mark.parametrize(
    "burst, comment, expected, instance_type",
    [
        (3, "# overridexxx-cpu-burst", False, "kubernetes"),
        (4, "# override-cpu-burst", False, "kubernetes"),
        (5, "", False, "kubernetes"),
        (6, "# override-cpu-burst (MAGIC-42)", True, "kubernetes"),
        (7, "# override-cpu-burst (SECURE-1234#some comment)", True, "kubernetes"),
        (1, "# override-cpu-burst (HWAT-789)", True, "kubernetes"),
        (1, "# override-cpu-burst", True, "kubernetes"),
        (3, "# overridexxx-cpu-burst", False, "eks"),
        (4, "# override-cpu-burst", False, "eks"),
        (5, "", False, "eks"),
        (6, "# override-cpu-burst (MAGIC-42)", True, "eks"),
        (7, "# override-cpu-burst (SECURE-1234#some comment)", True, "eks"),
        (1, "# override-cpu-burst (HWAT-789)", True, "eks"),
        (1, "# override-cpu-burst", True, "eks"),
    ],
)
def test_validate_cpu_burst_override(burst, comment, expected, instance_type):
    instance_config = f"""
---
fake_instance1:
  cpu_burst_add: {burst} {comment}
"""

    with mock.patch(
        "paasta_tools.cli.cmds.validate.load_system_paasta_config",
        autospec=True,
        return_value=SystemPaastaConfig(
            config={"skip_cpu_burst_validation": ["not-a-real-service"]},
            directory="/some/test/dir",
        ),
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.get_file_contents",
        autospec=True,
        return_value=instance_config,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.get_instance_config",
        autospec=True,
        return_value=mock.Mock(
            get_instance=mock.Mock(return_value="fake_instance1"),
            get_instance_type=mock.Mock(return_value=instance_type),
            get_config_path=mock.Mock(
                return_value=f"fake_soa_dir/fake_service/{instance_type}-fake_cluster.yaml"
            ),
        ),
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.list_all_instances_for_service",
        autospec=True,
        return_value={"fake_instance1"},
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.list_clusters",
        autospec=True,
        return_value=["fake_cluster"],
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.path_to_soa_dir_service",
        autospec=True,
        return_value=("fake_soa_dir", "fake_service"),
    ):
        assert validate_cpu_burst("fake-service-path") is expected


def test_validate_smartstack_missing_file():
    with mock.patch(
        "paasta_tools.cli.cmds.validate.os.path.exists",
        return_value=False,
        autospec=True,
    ):
        assert validate_smartstack("/fake/service/path") is True


def test_validate_smartstack_empty_config():
    with mock.patch(
        "paasta_tools.cli.cmds.validate.os.path.exists",
        return_value=True,
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.get_config_file_dict",
        return_value={},
        autospec=True,
    ):
        assert validate_smartstack("/fake/service/path") is False


def test_validate_smartstack_success():
    mock_config = {
        "main": {"proxy_port": 20000, "advertise": ["region"], "discover": "region"}
    }

    with mock.patch(
        "paasta_tools.cli.cmds.validate.os.path.exists",
        return_value=True,
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.get_config_file_dict",
        return_value=mock_config,
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.path_to_soa_dir_service",
        return_value=("/soa", "test_service"),
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate._check_smartstack_name_length_envoy",
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate._check_smartstack_name_length", autospec=True
    ), mock.patch(
        "paasta_tools.cli.cmds.validate._check_proxy_port_in_use",
        return_value=False,
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate._check_advertise_discover", autospec=True
    ), mock.patch(
        "paasta_tools.cli.cmds.validate._check_smartstack_proxied_through",
        autospec=True,
    ):
        assert validate_smartstack("/fake/service/path") is True


def test_check_smartstack_name_length_envoy_valid():
    _check_smartstack_name_length_envoy("short_service", "short_namespace")


def test_check_smartstack_name_length_envoy_invalid():
    long_service = "a" * 60
    long_namespace = "b" * 60

    with pytest.raises(ValueError):
        _check_smartstack_name_length_envoy(long_service, long_namespace)


def test_check_smartstack_name_length_valid():
    _check_smartstack_name_length("short_service", "short_ns")


def test_check_smartstack_name_length_invalid():
    long_name = "a" * 30
    long_namespace = "b" * 30

    with pytest.raises(ValueError):
        _check_smartstack_name_length(long_name, long_namespace)


def test_check_proxy_port_in_use_none_port():
    assert _check_proxy_port_in_use("service", "namespace", None) is False


def test_check_proxy_port_in_use_not_found():
    with mock.patch(
        "paasta_tools.cli.cmds.validate._get_etc_services_entry",
        return_value=None,
        autospec=True,
    ):
        assert _check_proxy_port_in_use("service", "namespace", 12345) is False


def test_check_proxy_port_in_use_same_service():
    with mock.patch(
        "paasta_tools.cli.cmds.validate._get_etc_services_entry",
        return_value="service.namespace",
        autospec=True,
    ):
        assert _check_proxy_port_in_use("service", "namespace", 12345) is False


def test_check_proxy_port_in_use_different_service():
    with mock.patch(
        "paasta_tools.cli.cmds.validate._get_etc_services_entry",
        return_value="other.service",
        autospec=True,
    ):
        with pytest.raises(ValueError):
            _check_proxy_port_in_use("service", "namespace", 12345)


def test_check_advertise_discover_valid():
    smartstack_data = {"advertise": ["region", "habitat"], "discover": "region"}

    with mock.patch(
        "paasta_tools.cli.cmds.validate.available_location_types",
        return_value=["region", "habitat", "ecosystem"],
        autospec=True,
    ):
        _check_advertise_discover(smartstack_data)


def test_check_advertise_discover_discover_not_in_advertise():
    smartstack_data = {"advertise": ["habitat"], "discover": "region"}

    with pytest.raises(ValueError):
        _check_advertise_discover(smartstack_data)


def test_check_advertise_discover_invalid_location_type():
    smartstack_data = {"advertise": ["invalid_type"], "discover": "invalid_type"}

    with mock.patch(
        "paasta_tools.cli.cmds.validate.available_location_types",
        return_value=["region", "habitat"],
        autospec=True,
    ):
        with pytest.raises(ValueError):
            _check_advertise_discover(smartstack_data)


def test_check_advertise_discover_extra_advertise_valid():
    smartstack_data = {
        "advertise": ["habitat", "region"],
        "discover": "habitat",
        "extra_advertise": {"region:uswest1-prod": ["region:uswest1-prod"]},
    }

    with mock.patch(
        "paasta_tools.cli.cmds.validate.available_location_types",
        return_value=["region", "habitat"],
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.convert_location_type",
        return_value=["uswest1-prod"],
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.compare_types", return_value=0, autospec=True
    ):
        _check_advertise_discover(smartstack_data)


def test_check_advertise_discover_extra_advertise_invalid_location():
    smartstack_data = {
        "advertise": ["region"],
        "discover": "region",
        "extra_advertise": {"invalid:location": ["region:uswest1-prod"]},
    }

    with mock.patch(
        "paasta_tools.cli.cmds.validate.available_location_types",
        return_value=["region", "habitat"],
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.convert_location_type",
        side_effect=Exception("Invalid location"),
        autospec=True,
    ):
        with pytest.raises(ValueError):
            _check_advertise_discover(smartstack_data)


def test_check_advertise_discover_rhs_less_general():
    smartstack_data = {
        "advertise": ["region"],
        "discover": "region",
        "extra_advertise": {"region:uswest1-prod": ["habitat:uswest1-prod-bar"]},
    }

    with mock.patch(
        "paasta_tools.cli.cmds.validate.available_location_types",
        return_value=["region", "habitat"],
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.convert_location_type",
        return_value=["uswest1-prod"],
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.compare_types", return_value=1, autospec=True
    ):
        with pytest.raises(ValueError):
            _check_advertise_discover(smartstack_data)


def test_check_smartstack_proxied_through_no_proxied_through():
    smartstack_data = {}
    _check_smartstack_proxied_through(smartstack_data, "/fake/soa/dir")


def test_check_smartstack_proxied_through_valid():
    smartstack_data = {"proxied_through": "proxy_service.main"}

    with mock.patch(
        "paasta_tools.cli.cmds.validate.get_config_file_dict",
        return_value={"main": {"proxy_port": 20000}},
        autospec=True,
    ):
        # mock data for proxy_service/smartstack.yaml contains an entry for "main", so validation should pass
        _check_smartstack_proxied_through(smartstack_data, "/fake/soa/dir")


def test_check_smartstack_proxied_through_invalid():
    smartstack_data = {"proxied_through": "proxy_service.main"}

    with mock.patch(
        "paasta_tools.cli.cmds.validate.get_config_file_dict",
        return_value={"other": {"proxy_port": 20000}},
        autospec=True,
    ):
        # mock data for proxy_service/smartstack.yaml doesn't contain an entry for "main", so validation should fail
        with pytest.raises(ValueError):
            _check_smartstack_proxied_through(smartstack_data, "/fake/soa/dir")


def test_check_smartstack_clb_proxy_no_clb_proxy():
    smartstack_data = {}
    _check_smartstack_clb_proxy(smartstack_data, "/fake/soa/dir")


def test_check_smartstack_clb_proxy_valid():
    smartstack_data = {"clb_proxy": "proxy_service.main"}

    with mock.patch(
        "paasta_tools.cli.cmds.validate.get_config_file_dict",
        return_value={"main": {"proxy_port": 20000}},
        autospec=True,
    ):
        # mock data for proxy_service/smartstack.yaml contains an entry for "main", so validation should pass
        _check_smartstack_clb_proxy(smartstack_data, "/fake/soa/dir")


def test_check_smartstack_clb_proxy_invalid():
    smartstack_data = {"clb_proxy": "proxy_service.main"}

    with mock.patch(
        "paasta_tools.cli.cmds.validate.get_config_file_dict",
        return_value={"other": {"proxy_port": 20000}},
        autospec=True,
    ):
        # mock data for proxy_service/smartstack.yaml doesn't contain an entry for "main", so validation should fail
        with pytest.raises(ValueError):
            _check_smartstack_clb_proxy(smartstack_data, "/fake/soa/dir")


def test_check_smartstack_valid_proxy_valid():
    proxy_config = {"main": {"proxy_port": 20000}}

    with mock.patch(
        "paasta_tools.cli.cmds.validate.get_config_file_dict",
        return_value=proxy_config,
        autospec=True,
    ):
        _check_smartstack_valid_proxy("proxy_service.main", "/fake/soa/dir")


def test_check_smartstack_valid_proxy_namespace_not_found():
    proxy_config = {"other": {"proxy_port": 20000}}

    with mock.patch(
        "paasta_tools.cli.cmds.validate.get_config_file_dict",
        return_value=proxy_config,
        autospec=True,
    ):
        with pytest.raises(ValueError):
            _check_smartstack_valid_proxy("proxy_service.main", "/fake/soa/dir")


def test_check_smartstack_valid_proxy_file_not_found():
    with mock.patch(
        "paasta_tools.cli.cmds.validate.get_config_file_dict",
        side_effect=FileNotFoundError(),
        autospec=True,
    ):
        with pytest.raises(ValueError):
            _check_smartstack_valid_proxy("proxy_service.main", "/fake/soa/dir")


def test_get_etc_services():
    mock_services_content = """# Network services
ssh             22/tcp
http            80/tcp
https           443/tcp
my-service.main 20000/tcp"""
    expected_lines = [
        "# Network services",
        "ssh             22/tcp",
        "http            80/tcp",
        "https           443/tcp",
        "my-service.main 20000/tcp",
    ]

    with mock.patch(
        "builtins.open", mock.mock_open(read_data=mock_services_content), autospec=None
    ):
        services = _get_etc_services()
        assert services == expected_lines


def test_get_etc_services_entry_found():
    mock_services = [
        "# Network services",
        "ssh             22/tcp",
        "my-service.main 20000/tcp",
        "https           443/tcp",
    ]

    with mock.patch(
        "paasta_tools.cli.cmds.validate._get_etc_services",
        return_value=mock_services,
        autospec=True,
    ):
        result = _get_etc_services_entry(20000)
        assert result == "my-service.main"


def test_get_etc_services_entry_not_found():
    mock_services = [
        "# Network services",
        "ssh             22/tcp",
        "https           443/tcp",
    ]

    with mock.patch(
        "paasta_tools.cli.cmds.validate._get_etc_services",
        return_value=mock_services,
        autospec=True,
    ):
        result = _get_etc_services_entry(12345)
        assert result is None


def test_get_etc_services_entry_malformed_line():
    mock_services = [
        "# Network services",
        "malformed_line",
        "ssh             22/tcp",
        "incomplete",
        "my-service.main 20000/tcp",
    ]

    with mock.patch(
        "paasta_tools.cli.cmds.validate._get_etc_services",
        return_value=mock_services,
        autospec=True,
    ):
        result = _get_etc_services_entry(20000)
        assert result == "my-service.main"


@pytest.mark.parametrize(
    "cost_owner,expected,instance_type",
    [
        ("data-eng", True, "eks"),
        ("compute-infra-batch", True, "eks"),
        ("a", True, "eks"),
        ("a1b2c3", True, "eks"),
        # invalid: uppercase
        ("Data-Eng", False, "eks"),
        # invalid: starts with hyphen
        ("-data-eng", False, "eks"),
        # invalid: ends with hyphen
        ("data-eng-", False, "eks"),
        # invalid: contains underscore
        ("data_eng", False, "eks"),
        # invalid: exceeds 63 characters
        ("a" * 64, False, "eks"),
        # valid: exactly 63 characters
        ("a" * 63, True, "eks"),
    ],
)
def test_cost_owner_schema_validation_eks(cost_owner, expected, instance_type, capsys):
    instance_content = f"""
test_instance:
  cost_owner: {cost_owner}
"""
    with patch(
        "paasta_tools.cli.cmds.validate.get_file_contents",
        return_value=instance_content,
        autospec=True,
    ):
        assert validate_schema("unused_service_path.yaml", instance_type) == expected
        expected_output = SCHEMA_VALID if expected else SCHEMA_INVALID
        output, _ = capsys.readouterr()
        assert expected_output in output


@pytest.mark.parametrize(
    "cost_owner,expected",
    [
        ("data-eng", True),
        ("compute-infra-batch", True),
        # invalid: uppercase
        ("Data-Eng", False),
        # invalid: starts with hyphen
        ("-data-eng", False),
        # invalid: exceeds 63 characters
        ("a" * 64, False),
    ],
)
def test_cost_owner_schema_validation_tron_job(cost_owner, expected, capsys):
    tron_content = f"""
test_job:
  node: paasta
  schedule: "daily 04:00:00"
  cost_owner: {cost_owner}
  actions:
    first:
      command: echo hello world
"""
    with patch(
        "paasta_tools.cli.cmds.validate.get_file_contents",
        return_value=tron_content,
        autospec=True,
    ):
        assert validate_schema("unused_service_path.yaml", "tron") == expected
        expected_output = SCHEMA_VALID if expected else SCHEMA_INVALID
        output, _ = capsys.readouterr()
        assert expected_output in output


@pytest.mark.parametrize(
    "cost_owner,expected",
    [
        ("ml-team", True),
        # invalid: uppercase
        ("ML-Team", False),
    ],
)
def test_cost_owner_schema_validation_tron_action(cost_owner, expected, capsys):
    tron_content = f"""
test_job:
  node: paasta
  schedule: "daily 04:00:00"
  actions:
    first:
      command: echo hello world
      cost_owner: {cost_owner}
"""
    with patch(
        "paasta_tools.cli.cmds.validate.get_file_contents",
        return_value=tron_content,
        autospec=True,
    ):
        assert validate_schema("unused_service_path.yaml", "tron") == expected
        expected_output = SCHEMA_VALID if expected else SCHEMA_INVALID
        output, _ = capsys.readouterr()
        assert expected_output in output


def test_check_monitoring_file_exists_success(tmp_path):
    (tmp_path / "monitoring.yaml").write_text("team: my-team\n")
    (tmp_path / "service.yaml").write_text("service: my-team\n")
    assert check_monitoring_file_exists(str(tmp_path)) is True


def test_check_monitoring_file_missing(tmp_path):
    (tmp_path / "service.yaml").write_text("service: my-team\n")
    assert check_monitoring_file_exists(str(tmp_path)) is False


def test_check_monitoring_file_exists_non_service(tmp_path):
    assert check_monitoring_file_exists(str(tmp_path)) is True


@pytest.mark.parametrize(
    "cpus, comment, expected",
    [
        (20, "", False),
        (20, "# override-need-large-pod", True),
        (20, "# override-approved-by-compute-infra", True),
        (20, "# not a valid override comment", False),
        (8, "", True),
    ],
)
@patch("paasta_tools.cli.cmds.validate.PaastaServiceConfigLoader", autospec=True)
@patch("paasta_tools.cli.cmds.validate.load_system_paasta_config", autospec=True)
@patch("paasta_tools.cli.cmds.validate.path_to_soa_dir_service", autospec=True)
@patch("paasta_tools.cli.cmds.validate.os.path.exists", autospec=True)
def test_validate_pool_limits(
    mock_os_path_exists,
    mock_path_to_soa_dir_service,
    mock_load_system_paasta_config,
    mock_config_loader_class,
    cpus,
    comment,
    expected,
):
    instance_config = f"""
---
fake_instance:
  cpus: {cpus} {comment}
  pool: stable
"""
    mock_path_to_soa_dir_service.return_value = ("fake_soa_dir", "fake_service")
    mock_os_path_exists.return_value = False
    mock_load_system_paasta_config.return_value = SystemPaastaConfig(
        config={
            "pool_limits": {
                "fake_cluster": {
                    "stable": {"max_cpus": 16},
                }
            }
        },
        directory="/some/test/dir",
    )
    mock_config_loader = mock_config_loader_class.return_value
    mock_config_loader.clusters = ["fake_cluster"]
    mock_config_loader.instance_configs.return_value = [
        mock.Mock(
            get_cpus=mock.Mock(return_value=cpus),
            get_pool=mock.Mock(return_value="stable"),
            get_instance=mock.Mock(return_value="fake_instance"),
            get_config_path=mock.Mock(
                return_value="fake_soa_dir/fake_service/eks-fake_cluster.yaml"
            ),
        )
    ]

    with mock.patch(
        "paasta_tools.cli.cmds.validate.get_file_contents",
        autospec=True,
        return_value=instance_config,
    ):
        assert validate_pool_limits("fake-service-path") is expected


@pytest.mark.parametrize(
    "mem, comment, expected",
    [
        (8192, "", False),
        (4096, "", False),
        (8192, "# override-need-large-pod", True),
        (1024, "", True),
    ],
)
def test_validate_pool_limits_mem(mem, comment, expected):
    instance_config = f"""
---
fake_instance:
  mem: {mem} {comment}
  pool: stable
"""
    with mock.patch(
        "paasta_tools.cli.cmds.validate.PaastaServiceConfigLoader", autospec=True
    ) as mock_config_loader_class, mock.patch(
        "paasta_tools.cli.cmds.validate.load_system_paasta_config",
        autospec=True,
        return_value=SystemPaastaConfig(
            config={"pool_limits": {"fake_cluster": {"stable": {"max_mem": 4096}}}},
            directory="/some/test/dir",
        ),
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.path_to_soa_dir_service",
        autospec=True,
        return_value=("fake_soa_dir", "fake_service"),
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.os.path.exists",
        autospec=True,
        return_value=False,
    ), mock.patch(
        "paasta_tools.cli.cmds.validate.get_file_contents",
        autospec=True,
        return_value=instance_config,
    ):
        mock_config_loader = mock_config_loader_class.return_value
        mock_config_loader.clusters = ["fake_cluster"]
        mock_config_loader.instance_configs.return_value = [
            mock.Mock(
                get_mem=mock.Mock(return_value=mem),
                get_pool=mock.Mock(return_value="stable"),
                get_instance=mock.Mock(return_value="fake_instance"),
                get_config_path=mock.Mock(
                    return_value="fake_soa_dir/fake_service/eks-fake_cluster.yaml"
                ),
            )
        ]
        assert validate_pool_limits("fake-service-path") is expected


@patch("paasta_tools.cli.cmds.validate.PaastaServiceConfigLoader", autospec=True)
@patch("paasta_tools.cli.cmds.validate.load_system_paasta_config", autospec=True)
@patch("paasta_tools.cli.cmds.validate.path_to_soa_dir_service", autospec=True)
def test_validate_pool_limits_passes_for_unconfigured_pool(
    mock_path_to_soa_dir_service,
    mock_load_system_paasta_config,
    mock_config_loader_class,
):
    mock_path_to_soa_dir_service.return_value = ("fake_soa_dir", "fake_service")
    mock_load_system_paasta_config.return_value.get_pool_limits.return_value = {
        "fake_cluster": {
            "stable": {"max_cpus": 16},
        }
    }
    mock_config_loader = mock_config_loader_class.return_value
    mock_config_loader.clusters = ["fake_cluster"]
    mock_config_loader.instance_configs.return_value = [
        mock.Mock(
            get_cpus=mock.Mock(return_value=32),
            get_pool=mock.Mock(return_value="default"),
        )
    ]

    assert validate_pool_limits("fake-service-path") is True


@pytest.mark.parametrize(
    "value,valid",
    [("true", True), ("false", True), ("nope", False)],
)
@pytest.mark.parametrize("file_type", ["eks", "service"])
def test_bounce_on_datastore_credentials_change_schema_validation(
    value, valid, file_type, capsys
):
    if file_type == "eks":
        content = f"""
test_instance:
  bounce_on_datastore_credentials_change: {value}
"""
    else:
        content = f"""
description: test service
external_link: https://example.com
bounce_on_datastore_credentials_change: {value}
"""
    with patch(
        "paasta_tools.cli.cmds.validate.get_file_contents", autospec=True
    ) as mock_get_file_contents:
        mock_get_file_contents.return_value = content
        assert validate_schema("unused_service_path.yaml", file_type) is valid
        output, _ = capsys.readouterr()
        assert (SCHEMA_VALID if valid else SCHEMA_INVALID) in output
