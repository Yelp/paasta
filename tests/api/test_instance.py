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
import asyncio
import datetime
import threading
from unittest import mock
from unittest.mock import AsyncMock

import pytest
import pytz
from kubernetes.client import V1ObjectMeta
from kubernetes.client import V1Pod
from kubernetes.client.rest import ApiException
from pyramid import testing

from paasta_tools import eks_tools
from paasta_tools import kubernetes_tools
from paasta_tools.api import settings
from paasta_tools.api.views import instance
from paasta_tools.api.views.exception import ApiFailure
from paasta_tools.instance.kubernetes import ServiceMesh
from paasta_tools.long_running_service_tools import ServiceNamespaceConfig
from paasta_tools.smartstack_tools import DiscoveredHost
from paasta_tools.smartstack_tools import HaproxyBackend
from paasta_tools.utils import DeploymentVersion
from paasta_tools.utils import NoConfigurationForServiceError
from tests.conftest import wrap_value_in_task


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mock_job_config",
    (
        kubernetes_tools.KubernetesDeploymentConfig(
            service="fake_service",
            cluster="fake_cluster",
            instance="fake_instance",
            config_dict={"bounce_method": "fake_bounce"},
            branch_dict=None,
        ),
        eks_tools.EksDeploymentConfig(
            service="fake_service",
            cluster="fake_cluster",
            instance="fake_instance",
            config_dict={"bounce_method": "fake_bounce"},
            branch_dict=None,
        ),
    ),
)
async def test_kubernetes_smartstack_status(mock_job_config):
    with mock.patch(
        "paasta_tools.api.views.instance.pik.match_backends_and_pods", autospec=True
    ) as mock_match_backends_and_pods, mock.patch(
        "paasta_tools.api.views.instance.pik.smartstack_tools.get_backends",
        autospec=True,
    ), mock.patch(
        "paasta_tools.api.views.instance.pik.KubeSmartstackEnvoyReplicationChecker",
        autospec=True,
    ) as mock_kube_smartstack_replication_checker, mock.patch(
        "paasta_tools.api.views.instance.pik.kubernetes_tools.get_all_nodes",
        autospec=True,
    ) as mock_get_all_nodes, mock.patch(
        "paasta_tools.instance.kubernetes.get_expected_instance_count_for_namespace",
        autospec=True,
    ) as mock_get_expected_instance_count_for_namespace:
        mock_get_all_nodes.return_value = [
            {"hostname": "host1.paasta.party", "attributes": {"region": "us-north-3"}}
        ]

        mock_kube_smartstack_replication_checker.return_value.get_allowed_locations_and_hosts.return_value = {
            "us-north-3": [
                DiscoveredHost(hostname="host1.paasta.party", pool="default")
            ]
        }

        mock_get_expected_instance_count_for_namespace.return_value = 2
        mock_backend = HaproxyBackend(
            status="UP",
            svname="host1_1.2.3.4:123",
            check_status="L7OK",
            check_code="0",
            check_duration="1",
            lastchg="9876",
        )
        mock_pod = mock.create_autospec(V1Pod)
        mock_match_backends_and_pods.return_value = [(mock_backend, mock_pod)]

        mock_service_namespace_config = ServiceNamespaceConfig()
        mock_settings = mock.Mock()

        smartstack_status = await instance.pik.mesh_status(
            service="fake_service",
            service_mesh=ServiceMesh.SMARTSTACK,
            instance="fake_instance",
            job_config=mock_job_config,
            service_namespace_config=mock_service_namespace_config,
            pods_task=wrap_value_in_task([mock_pod]),
            should_return_individual_backends=True,
            settings=mock_settings,
        )
        assert smartstack_status == {
            "registration": "fake_service.fake_instance",
            "expected_backends_per_location": 2,
            "locations": [
                {
                    "name": "us-north-3",
                    "running_backends_count": 1,
                    "backends": [
                        {
                            "hostname": "host1:1.2.3.4",
                            "port": 123,
                            "status": "UP",
                            "check_status": "L7OK",
                            "check_code": "0",
                            "last_change": 9876,
                            "has_associated_task": True,
                            "check_duration": 1,
                        }
                    ],
                }
            ],
        }


@mock.patch("paasta_tools.api.views.instance.adhoc_instance_status", autospec=True)
@mock.patch("paasta_tools.api.views.instance.validate_service_instance", autospec=True)
@mock.patch("paasta_tools.api.views.instance.get_actual_deployments", autospec=True)
def test_instances_status_adhoc(
    mock_get_actual_deployments,
    mock_validate_service_instance,
    mock_adhoc_instance_status,
):
    settings.cluster = "fake_cluster"
    mock_deployment_version = DeploymentVersion("GIT_SHA", "20220101T000000")
    mock_get_actual_deployments.return_value = {
        "fake_cluster.fake_instance": mock_deployment_version,
        "fake_cluster.fake_instance2": mock_deployment_version,
        "fake_cluster2.fake_instance": mock_deployment_version,
        "fake_cluster2.fake_instance2": mock_deployment_version,
    }
    mock_validate_service_instance.return_value = "adhoc"
    mock_adhoc_instance_status.return_value = {}

    request = testing.DummyRequest()
    request.swagger_data = {"service": "fake_service", "instance": "fake_instance"}

    response = instance.instance_status(request)
    assert mock_adhoc_instance_status.called
    assert response == {
        "service": "fake_service",
        "instance": "fake_instance",
        "git_sha": "GIT_SHA",
        "version": mock_deployment_version.short_sha_repr(),
        "adhoc": {},
    }


def test_add_executor_info():
    mock_mesos_task = mock.Mock()
    mock_executor = {
        "tasks": [mock_mesos_task],
        "some": "thing",
        "completed_tasks": [mock_mesos_task],
        "queued_tasks": [mock_mesos_task],
    }
    mock_task = mock.Mock(
        _Task__items={"a": "thing"},
        executor=AsyncMock(return_value=mock_executor),
    )
    ret = instance.add_executor_info(mock_task)
    expected = {"a": "thing", "executor": {"some": "thing"}}
    assert ret._Task__items == expected
    with pytest.raises(KeyError):
        ret._Task__items["executor"]["completed_tasks"]
    with pytest.raises(KeyError):
        ret._Task__items["executor"]["tasks"]
    with pytest.raises(KeyError):
        ret._Task__items["executor"]["queued_tasks"]


def test_add_slave_info():
    mock_slave = AsyncMock(return_value=mock.Mock(_MesosSlave__items={"some": "thing"}))
    mock_task = mock.Mock(_Task__items={"a": "thing"}, slave=mock_slave)
    expected = {"a": "thing", "slave": {"some": "thing"}}
    assert instance.add_slave_info(mock_task)._Task__items == expected


@mock.patch(
    "paasta_tools.api.views.instance.tron_tools.get_tron_dashboard_for_cluster",
    autospec=True,
)
@mock.patch("paasta_tools.api.views.instance.tron_tools.TronClient", autospec=True)
@mock.patch("paasta_tools.api.views.instance.tron_tools.get_tron_client", autospec=True)
@mock.patch("paasta_tools.api.views.instance.validate_service_instance", autospec=True)
def test_tron_instance_status(
    mock_validate_service_instance,
    mock_get_tron_client,
    mock_tron_client,
    mock_get_tron_dashboard_for_cluster,
):
    settings.cluster = "fake_cluster"
    mock_validate_service_instance.return_value = "tron"
    mock_client = mock_tron_client("fake_url")
    mock_get_tron_client.return_value = mock_client
    mock_client.get_job_content.return_value = {
        "status": "fake_status",
        "scheduler": {"type": "daily", "value": "1 2 3"},
    }
    mock_client.get_action_run.return_value = {
        "state": "fake_state",
        "start_time": "fake_start_time",
        "raw_command": "fake_raw_command",
        "command": "fake_command",
        "stdout": ["fake_stdout"],
        "stderr": ["fake_stderr"],
    }
    mock_get_tron_dashboard_for_cluster.return_value = "http://fake_url/"

    request = testing.DummyRequest()
    request.swagger_data = {
        "service": "fake_service",
        "instance": "fake_job.fake_action",
    }
    response = instance.instance_status(request)
    assert response["tron"]["job_name"] == "fake_job"
    assert response["tron"]["job_status"] == "fake_status"
    assert response["tron"]["job_schedule"] == "daily 1 2 3"
    assert response["tron"]["job_url"] == "http://fake_url/#job/fake_service.fake_job"
    assert response["tron"]["action_name"] == "fake_action"
    assert response["tron"]["action_state"] == "fake_state"
    assert response["tron"]["action_raw_command"] == "fake_raw_command"
    assert response["tron"]["action_command"] == "fake_command"
    assert response["tron"]["action_start_time"] == "fake_start_time"
    assert response["tron"]["action_stdout"] == "fake_stdout"
    assert response["tron"]["action_stderr"] == "fake_stderr"


def test_kubernetes_instance_status_bounce_method():
    with mock.patch(
        "paasta_tools.kubernetes_tools.get_kubernetes_app_by_name",
        autospec=True,
    ) as mock_get_kubernetes_app_by_name, mock.patch(
        "paasta_tools.instance.kubernetes.job_status",
        new_callable=AsyncMock,
        autospec=None,
    ), mock.patch(
        "paasta_tools.kubernetes_tools.get_active_versions_for_service",
        autospec=True,
    ), mock.patch(
        "paasta_tools.kubernetes_tools.replicasets_for_service_instance",
        new_callable=AsyncMock,
        autospec=None,
    ), mock.patch(
        "paasta_tools.kubernetes_tools.pods_for_service_instance",
        new_callable=AsyncMock,
        autospec=None,
    ), mock.patch(
        "paasta_tools.instance.kubernetes.LONG_RUNNING_INSTANCE_TYPE_HANDLERS",
        autospec=True,
    ) as mock_long_running_instance_type_handlers:
        settings.kubernetes_client = True
        svc = "fake-svc"
        inst = "fake-inst"

        mock_job_config = mock.Mock()
        mock_long_running_instance_type_handlers.__getitem__ = mock.Mock(
            return_value=mock.Mock(loader=mock.Mock(return_value=mock_job_config))
        )
        mock_get_kubernetes_app_by_name.return_value = mock.Mock()

        actual = instance.pik.kubernetes_status(
            service=svc,
            instance=inst,
            instance_type="kubernetes",
            verbose=0,
            include_envoy=False,
            settings=settings,
        )
        assert actual["bounce_method"] == mock_job_config.get_bounce_method()


def test_kubernetes_instance_status_evicted_nodes():
    with mock.patch(
        "paasta_tools.instance.kubernetes.job_status",
        new_callable=AsyncMock,
        autospec=None,
    ), mock.patch(
        "paasta_tools.kubernetes_tools.get_active_versions_for_service",
        autospec=True,
    ), mock.patch(
        "paasta_tools.kubernetes_tools.replicasets_for_service_instance",
        new_callable=AsyncMock,
        autospec=None,
    ), mock.patch(
        "paasta_tools.kubernetes_tools.pods_for_service_instance",
        new_callable=AsyncMock,
        autospec=None,
    ) as mock_pods_for_service_instance, mock.patch(
        "paasta_tools.instance.kubernetes.LONG_RUNNING_INSTANCE_TYPE_HANDLERS",
        autospec=True,
    ):
        mock_pod_1 = mock.Mock(status=mock.Mock(reason="Evicted"))
        mock_pod_2 = mock.Mock()
        mock_pods_for_service_instance.return_value = [mock_pod_1, mock_pod_2]

        mock_settings = mock.Mock(cluster="kubernetes")

        instance_status = instance.pik.kubernetes_status(
            service="fake-svc",
            instance="fake-inst",
            instance_type="kubernetes",
            verbose=0,
            include_envoy=False,
            settings=mock_settings,
        )
        assert instance_status["evicted_count"] == 1


@mock.patch("paasta_tools.instance.kubernetes.kubernetes_mesh_status", autospec=True)
@mock.patch("paasta_tools.api.views.instance.validate_service_instance", autospec=True)
def test_instance_mesh_status(
    mock_validate_service_instance,
    mock_kubernetes_mesh_status,
):
    mock_validate_service_instance.return_value = "flink"
    mock_kubernetes_mesh_status.return_value = {
        "smartstack": "smtstk status",
        "envoy": "envoy status",
    }

    request = testing.DummyRequest()
    request.swagger_data = {
        "service": "fake_service",
        "instance": "fake_inst",
    }
    instance_mesh = instance.instance_mesh_status(request)

    assert instance_mesh == {
        "service": "fake_service",
        "instance": "fake_inst",
        "smartstack": "smtstk status",
        "envoy": "envoy status",
    }
    assert mock_kubernetes_mesh_status.call_args_list == [
        mock.call(
            service="fake_service",
            instance="fake_inst",
            instance_type="flink",
            settings=settings,
            include_envoy=None,  # default of true in api specs
        ),
    ]


@mock.patch("paasta_tools.instance.kubernetes.kubernetes_mesh_status", autospec=True)
@mock.patch("paasta_tools.api.views.instance.validate_service_instance", autospec=True)
@pytest.mark.parametrize(
    "validate_side_eft,mesh_status_side_eft,expected_msg,expected_code",
    [
        (
            NoConfigurationForServiceError(),
            {"envoy": None},
            "No instance named 'fake_service.fake_inst' has been configured",
            404,
        ),
        (Exception(), {"envoy": None}, "Traceback", 500),
        ("flink", RuntimeError("runtimeerror"), "runtimeerror", 405),
        ("flink", Exception(), "Traceback", 500),
    ],
)
def test_instance_mesh_status_error(
    mock_validate_service_instance,
    mock_kubernetes_mesh_status,
    validate_side_eft,
    mesh_status_side_eft,
    expected_msg,
    expected_code,
):
    mock_validate_service_instance.side_effect = [validate_side_eft]
    mock_kubernetes_mesh_status.side_effect = [mesh_status_side_eft]

    request = testing.DummyRequest()
    request.swagger_data = {
        "service": "fake_service",
        "instance": "fake_inst",
    }

    with pytest.raises(ApiFailure) as excinfo:
        instance.instance_mesh_status(request)

    assert expected_msg in excinfo.value.msg
    assert expected_code == excinfo.value.err


@mock.patch("paasta_tools.api.views.instance.validate_service_instance", autospec=True)
@mock.patch("paasta_tools.api.views.instance.pik.bounce_status", autospec=True)
class TestBounceStatus:
    @pytest.fixture(autouse=True)
    def mock_settings(self):
        with mock.patch(
            "paasta_tools.api.views.instance.settings", autospec=True
        ) as _mock_settings:
            _mock_settings.cluster = "test_cluster"
            yield

    @pytest.fixture
    def mock_request(self):
        request = testing.DummyRequest()
        request.swagger_data = {
            "service": "test_service",
            "instance": "test_instance",
        }
        return request

    @pytest.mark.parametrize(
        "instance_type",
        (
            "kubernetes",
            "eks",
        ),
    )
    def test_success(
        self,
        mock_pik_bounce_status,
        mock_validate_service_instance,
        mock_request,
        instance_type,
    ):
        mock_validate_service_instance.return_value = instance_type
        response = instance.bounce_status(mock_request)
        assert response == mock_pik_bounce_status.return_value

    def test_not_found(
        self,
        mock_pik_bounce_status,
        mock_validate_service_instance,
        mock_request,
    ):
        mock_validate_service_instance.side_effect = NoConfigurationForServiceError
        with pytest.raises(ApiFailure) as excinfo:
            instance.bounce_status(mock_request)
        assert excinfo.value.err == 404

    def test_app_not_found(
        self,
        mock_pik_bounce_status,
        mock_validate_service_instance,
        mock_request,
    ):
        mock_validate_service_instance.return_value = "kubernetes"
        mock_pik_bounce_status.side_effect = [ApiException(status=404)]
        with pytest.raises(ApiFailure) as excinfo:
            instance.bounce_status(mock_request)
        assert excinfo.value.err == 404

    def test_not_kubernetes(
        self,
        mock_pik_bounce_status,
        mock_validate_service_instance,
        mock_request,
    ):
        mock_validate_service_instance.return_value = "not_kubernetes"
        response = instance.bounce_status(mock_request)
        assert response.status_code == 204

    def test_timeout(
        self,
        mock_pik_bounce_status,
        mock_validate_service_instance,
        mock_request,
        mock_settings,
    ):
        mock_pik_bounce_status.side_effect = [asyncio.TimeoutError]
        mock_validate_service_instance.return_value = "kubernetes"
        with pytest.raises(ApiFailure) as excinfo:
            instance.bounce_status(mock_request)
        assert excinfo.value.err == 599
        assert (
            excinfo.value.msg
            == "Temporary issue fetching bounce status. Please try again."
        )


@mock.patch("paasta_tools.api.views.instance.validate_service_instance", autospec=True)
@mock.patch(
    "paasta_tools.api.views.instance.pik.restart_replica_by_name", autospec=True
)
@mock.patch("paasta_tools.api.views.instance.pik.can_restart_replica", autospec=True)
class TestInstanceReplicaRestart:
    @pytest.fixture(autouse=True)
    def mock_settings(self):
        with mock.patch(
            "paasta_tools.api.views.instance.settings", autospec=True
        ) as _mock_settings:
            _mock_settings.cluster = "test_cluster"
            _mock_settings.soa_dir = "/test/soa/dir"
            yield

    @pytest.fixture
    def mock_request(self):
        request = testing.DummyRequest()
        request.swagger_data = {
            "service": "test_service",
            "instance": "test_instance",
            "replica_name": "test-pod-12345",
        }
        return request

    @pytest.mark.parametrize("force_flag", [False, True])
    def test_success(
        self,
        mock_can_restart_replica,
        mock_restart_replica_by_name,
        mock_validate_service_instance,
        force_flag,
    ):
        """Test successful replica restart with and without force flag."""
        mock_validate_service_instance.return_value = "kubernetes"
        mock_can_restart_replica.return_value = True
        mock_restart_replica_by_name.return_value = True

        # Create request with optional force flag
        request = testing.DummyRequest()
        request.swagger_data = {
            "service": "test_service",
            "instance": "test_instance",
            "replica_name": "test-pod-12345",
        }
        if force_flag:
            request.swagger_data["force"] = force_flag

        response = instance.instance_replica_restart(request)

        expected_response = {
            "message": "Initiated replica restart of test-pod-12345 successfully",
            "service": "test_service",
            "instance": "test_instance",
            "replica_name": "test-pod-12345",
        }
        assert response == expected_response

        mock_validate_service_instance.assert_called_once_with(
            "test_service", "test_instance", "test_cluster", "/test/soa/dir"
        )
        mock_can_restart_replica.assert_called_once_with("kubernetes")
        mock_restart_replica_by_name.assert_called_once_with(
            service="test_service",
            instance="test_instance",
            instance_type="kubernetes",
            replica_name="test-pod-12345",
            settings=mock.ANY,
            force=force_flag,
        )

    def test_service_not_found(
        self,
        mock_can_restart_replica,
        mock_restart_replica_by_name,
        mock_validate_service_instance,
        mock_request,
    ):
        """Test replica restart when service/instance doesn't exist."""
        mock_validate_service_instance.side_effect = NoConfigurationForServiceError

        with pytest.raises(ApiFailure) as excinfo:
            instance.instance_replica_restart(mock_request)

        assert excinfo.value.err == 404
        # Functions should not be called when validation fails early

    def test_replica_not_found(
        self,
        mock_can_restart_replica,
        mock_restart_replica_by_name,
        mock_validate_service_instance,
        mock_request,
    ):
        """Test replica restart when replica doesn't exist."""
        mock_validate_service_instance.return_value = "kubernetes"
        mock_can_restart_replica.return_value = True
        mock_restart_replica_by_name.return_value = False

        with pytest.raises(ApiFailure) as excinfo:
            instance.instance_replica_restart(mock_request)

        assert excinfo.value.err == 404
        assert (
            "Replica test-pod-12345 not found in service test_service.test_instance"
            in excinfo.value.msg
        )

    def test_instance_type_not_supported(
        self,
        mock_can_restart_replica,
        mock_restart_replica_by_name,
        mock_validate_service_instance,
        mock_request,
    ):
        """Test replica restart with unsupported instance type."""
        mock_validate_service_instance.return_value = "tron"
        mock_can_restart_replica.return_value = False

        with pytest.raises(ApiFailure) as excinfo:
            instance.instance_replica_restart(mock_request)

        assert excinfo.value.err == 500
        assert (
            "instance_type tron of test_service.test_instance doesn't support replica restart"
            in excinfo.value.msg
        )

    def test_runtime_error(
        self,
        mock_can_restart_replica,
        mock_restart_replica_by_name,
        mock_validate_service_instance,
        mock_request,
    ):
        """Test replica restart when operation fails."""
        mock_validate_service_instance.return_value = "kubernetes"
        mock_can_restart_replica.return_value = True
        mock_restart_replica_by_name.side_effect = RuntimeError(
            "Kubernetes client not available"
        )

        with pytest.raises(ApiFailure) as excinfo:
            instance.instance_replica_restart(mock_request)

        assert excinfo.value.err == 500
        assert "Kubernetes client not available" in excinfo.value.msg

    def test_generic_exception(
        self,
        mock_can_restart_replica,
        mock_restart_replica_by_name,
        mock_validate_service_instance,
        mock_request,
    ):
        """Test replica restart with generic validation exception throws ApiFailure."""
        mock_validate_service_instance.side_effect = Exception("Unexpected error")

        with pytest.raises(ApiFailure) as excinfo:
            instance.instance_replica_restart(mock_request)

        assert excinfo.value.err == 500


def make_test_pod(
    name="test-pod-12345",
    namespace="test_namespace",
    service="test_service",
    instance="test_instance",
    label_instance=None,
    annotated_instance=None,
):
    return V1Pod(
        metadata=V1ObjectMeta(
            name=name,
            namespace=namespace,
            labels={
                "paasta.yelp.com/service": service,
                "paasta.yelp.com/instance": label_instance or instance,
            },
            annotations=(
                {"paasta.yelp.com/instance": annotated_instance}
                if annotated_instance is not None
                else {}
            ),
        )
    )


@mock.patch("paasta_tools.api.views.instance.validate_service_instance", autospec=True)
class TestPodLogs:
    @pytest.fixture(autouse=True)
    def mock_settings(self):
        with mock.patch(
            "paasta_tools.api.views.instance.settings", autospec=True
        ) as _mock_settings:
            _mock_settings.cluster = "test_cluster"
            _mock_settings.soa_dir = "/test/soa/dir"
            self.mock_settings = _mock_settings
            yield

    @pytest.fixture
    def mock_kube_client(self):
        mock_kube_client = mock.Mock()
        self.mock_settings.kubernetes_client = mock_kube_client
        return mock_kube_client

    @pytest.fixture
    def mock_request(self):
        request = testing.DummyRequest()
        request.swagger_data = {
            "service": "test_service",
            "instance": "test_instance",
            "pod_name": "test-pod-12345",
        }
        return request

    @staticmethod
    def make_fake_kube_response(chunks=(b"2023-06-01T21:49:16.045075559Z line one\n",)):
        fake_response = mock.Mock()
        fake_response.stream.return_value = iter(chunks)

        def release_conn():
            fake_response.released = True

        def close():
            fake_response.closed = True

        fake_response.release_conn.side_effect = release_conn
        fake_response.close.side_effect = close
        return fake_response

    def test_success(
        self,
        mock_validate_service_instance,
        mock_kube_client,
        mock_request,
    ):
        mock_validate_service_instance.return_value = "kubernetes"
        mock_kube_client.core.list_pod_for_all_namespaces.return_value = mock.Mock(
            items=[make_test_pod()]
        )
        fake_kube_response = self.make_fake_kube_response()
        mock_kube_client.core.read_namespaced_pod_log.return_value = fake_kube_response

        response = instance.pod_logs(mock_request)

        assert response.content_type == "text/plain"
        assert (
            b"".join(response.app_iter) == b"2023-06-01T21:49:16.045075559Z line one\n"
        )
        mock_kube_client.core.list_pod_for_all_namespaces.assert_called_once_with(
            field_selector="metadata.name=test-pod-12345",
            label_selector="paasta.yelp.com/service",
        )
        mock_kube_client.core.read_namespaced_pod_log.assert_called_once_with(
            name="test-pod-12345",
            namespace="test_namespace",
            container=None,
            follow=False,
            previous=False,
            tail_lines=None,
            since_time=None,
            timestamps=True,
            _preload_content=False,
        )
        assert fake_kube_response.released
        assert fake_kube_response.closed

    def test_follow_passes_query_params(
        self,
        mock_validate_service_instance,
        mock_kube_client,
        mock_request,
    ):
        mock_validate_service_instance.return_value = "kubernetes"
        mock_kube_client.core.list_pod_for_all_namespaces.return_value = mock.Mock(
            items=[make_test_pod()]
        )
        mock_kube_client.core.read_namespaced_pod_log.return_value = (
            self.make_fake_kube_response()
        )
        mock_request.swagger_data.update(
            {
                "follow": True,
                "previous": True,
                "container": "main",
                "tail_lines": 10,
                "since_time": "2023-06-01T21:49:16+00:00",
            }
        )

        instance.pod_logs(mock_request)

        mock_kube_client.core.read_namespaced_pod_log.assert_called_once_with(
            name="test-pod-12345",
            namespace="test_namespace",
            container="main",
            follow=True,
            previous=True,
            tail_lines=10,
            since_time=datetime.datetime(2023, 6, 1, 21, 49, 16, tzinfo=pytz.utc),
            timestamps=True,
            _preload_content=False,
        )

    def test_service_not_found(
        self,
        mock_validate_service_instance,
        mock_kube_client,
        mock_request,
    ):
        mock_kube_client.core.list_pod_for_all_namespaces.return_value = mock.Mock(
            items=[]
        )

        with pytest.raises(ApiFailure) as excinfo:
            instance.pod_logs(mock_request)
        assert excinfo.value.err == 404
        mock_validate_service_instance.assert_not_called()

    def test_pod_not_found(
        self,
        mock_validate_service_instance,
        mock_kube_client,
        mock_request,
    ):
        mock_validate_service_instance.return_value = "kubernetes"
        mock_kube_client.core.list_pod_for_all_namespaces.return_value = mock.Mock(
            items=[]
        )

        with pytest.raises(ApiFailure) as excinfo:
            instance.pod_logs(mock_request)
        assert excinfo.value.err == 404
        assert "No pod named test-pod-12345" in excinfo.value.msg
        mock_kube_client.core.read_namespaced_pod_log.assert_not_called()

    def test_bad_since_time(
        self,
        mock_validate_service_instance,
        mock_kube_client,
        mock_request,
    ):
        mock_validate_service_instance.return_value = "kubernetes"
        mock_kube_client.core.list_pod_for_all_namespaces.return_value = mock.Mock(
            items=[make_test_pod()]
        )
        mock_request.swagger_data["since_time"] = "not a timestamp"

        with pytest.raises(ApiFailure) as excinfo:
            instance.pod_logs(mock_request)
        assert excinfo.value.err == 400

    def test_kubernetes_api_error(
        self,
        mock_validate_service_instance,
        mock_kube_client,
        mock_request,
    ):
        mock_validate_service_instance.return_value = "kubernetes"
        mock_kube_client.core.list_pod_for_all_namespaces.return_value = mock.Mock(
            items=[make_test_pod()]
        )
        mock_kube_client.core.read_namespaced_pod_log.side_effect = ApiException(
            status=400, reason="a container name must be specified"
        )

        with pytest.raises(ApiFailure) as excinfo:
            instance.pod_logs(mock_request)
        assert excinfo.value.err == 400

    def test_no_kubernetes_client(
        self,
        mock_validate_service_instance,
        mock_kube_client,
        mock_request,
    ):
        mock_validate_service_instance.return_value = "kubernetes"
        self.mock_settings.kubernetes_client = None

        with pytest.raises(ApiFailure) as excinfo:
            instance.pod_logs(mock_request)
        assert excinfo.value.err == 500


@mock.patch("paasta_tools.api.views.instance.validate_service_instance", autospec=True)
def test_pod_logs_zero_tail_lines_only_checks_pod_existence(
    mock_validate_service_instance,
):
    mock_validate_service_instance.return_value = "kubernetes"
    request = testing.DummyRequest()
    request.swagger_data = {
        "service": "test_service",
        "instance": "test_instance",
        "pod_name": "test-pod-12345",
        "tail_lines": 0,
    }
    with mock.patch(
        "paasta_tools.api.views.instance.settings", autospec=True
    ) as mock_settings:
        mock_kube_client = mock.Mock()
        mock_settings.kubernetes_client = mock_kube_client
        mock_kube_client.core.list_pod_for_all_namespaces.return_value = mock.Mock(
            items=[make_test_pod()]
        )

        response = instance.pod_logs(request)

    assert response.status_int == 200
    mock_kube_client.core.read_namespaced_pod_log.assert_not_called()


def make_lookup_request(service=None, instance=None):
    request = testing.DummyRequest()
    request.swagger_data = {"pod_name": "test-pod-12345"}
    if service is not None:
        request.swagger_data["service"] = service
    if instance is not None:
        request.swagger_data["instance"] = instance
    return request


def test_lookup_pod_returns_all_matches_and_prefers_annotations():
    pods = [
        make_test_pod(
            label_instance="truncated-hash",
            annotated_instance="test_instance",
        ),
        make_test_pod(namespace="other_namespace"),
    ]
    with mock.patch(
        "paasta_tools.api.views.instance.settings", autospec=True
    ) as mock_settings:
        mock_settings.kubernetes_client = mock.Mock()
        mock_settings.kubernetes_client.core.list_pod_for_all_namespaces.return_value = mock.Mock(
            items=pods
        )

        response = instance.lookup_pod(make_lookup_request())

    assert response == {
        "pods": [
            {
                "name": "test-pod-12345",
                "namespace": "test_namespace",
                "service": "test_service",
                "instance": "test_instance",
            },
            {
                "name": "test-pod-12345",
                "namespace": "other_namespace",
                "service": "test_service",
                "instance": "test_instance",
            },
        ]
    }


def test_lookup_pod_filters_by_full_identity():
    pods = [
        make_test_pod(),
        make_test_pod(service="other_service", instance="other_instance"),
    ]
    with mock.patch(
        "paasta_tools.api.views.instance.settings", autospec=True
    ) as mock_settings:
        mock_settings.kubernetes_client = mock.Mock()
        mock_settings.kubernetes_client.core.list_pod_for_all_namespaces.return_value = mock.Mock(
            items=pods
        )

        response = instance.lookup_pod(
            make_lookup_request(service="test_service", instance="test_instance")
        )

    assert len(response["pods"]) == 1
    assert response["pods"][0]["service"] == "test_service"


def test_lookup_pod_returns_empty_list_when_not_found():
    with mock.patch(
        "paasta_tools.api.views.instance.settings", autospec=True
    ) as mock_settings:
        mock_settings.kubernetes_client = mock.Mock()
        mock_settings.kubernetes_client.core.list_pod_for_all_namespaces.return_value = mock.Mock(
            items=[]
        )
        response = instance.lookup_pod(make_lookup_request())
    assert response == {"pods": []}


@mock.patch("paasta_tools.api.views.instance.validate_service_instance", autospec=True)
def test_pod_logs_rejects_multiple_matching_pods(mock_validate_service_instance):
    request = testing.DummyRequest()
    request.swagger_data = {
        "service": "test_service",
        "instance": "test_instance",
        "pod_name": "test-pod-12345",
    }
    with mock.patch(
        "paasta_tools.api.views.instance.settings", autospec=True
    ) as mock_settings:
        mock_settings.kubernetes_client = mock.Mock()
        mock_settings.kubernetes_client.core.list_pod_for_all_namespaces.return_value = mock.Mock(
            items=[
                make_test_pod(namespace="namespace_a"),
                make_test_pod(namespace="namespace_b"),
            ]
        )
        with pytest.raises(ApiFailure) as excinfo:
            instance.pod_logs(request)
    assert excinfo.value.err == 409
    assert "Multiple pods" in excinfo.value.msg


@mock.patch("paasta_tools.api.views.instance.validate_service_instance", autospec=True)
def test_pod_logs_matches_full_instance_annotation(mock_validate_service_instance):
    request = testing.DummyRequest()
    request.swagger_data = {
        "service": "test_service",
        "instance": "test_instance",
        "pod_name": "test-pod-12345",
    }
    with mock.patch(
        "paasta_tools.api.views.instance.settings", autospec=True
    ) as mock_settings:
        mock_settings.kubernetes_client = mock.Mock()
        mock_settings.kubernetes_client.core.list_pod_for_all_namespaces.return_value = mock.Mock(
            items=[
                make_test_pod(
                    label_instance="truncated-hash",
                    annotated_instance="test_instance",
                )
            ]
        )
        mock_settings.kubernetes_client.core.read_namespaced_pod_log.return_value = (
            mock.Mock()
        )
        response = instance.pod_logs(request)
    assert response.status_int == 200


class TestStreamKubeLogResponse:
    def test_non_follow_forwards_chunks_and_closes(self):
        response = mock.Mock()
        response.stream.return_value = iter((b"one\n", b"two\n"))

        actual = list(instance._stream_kube_log_response(response, follow_timeout=None))

        assert actual == [b"one\n", b"two\n"]
        response.release_conn.assert_called_once()
        response.close.assert_called_once()

    def test_follow_forwards_chunks_and_closes(self):
        response = mock.Mock()
        response.stream.return_value = iter((b"one\n", b"two\n"))

        actual = list(instance._stream_kube_log_response(response, follow_timeout=10))

        assert actual == [b"one\n", b"two\n"]
        response.release_conn.assert_called_once()
        response.close.assert_called_once()

    def test_follow_deadline_ends_idle_stream_cleanly(self):
        response = mock.Mock()
        closed = threading.Event()

        def stream(_amt):
            closed.wait()
            return iter(())

        response.stream.side_effect = stream
        response.close.side_effect = closed.set

        # The reader thread is blocked waiting for upstream data. The total
        # deadline must still end the response promptly and cleanly.
        actual = list(instance._stream_kube_log_response(response, follow_timeout=0.01))

        assert actual == []
        assert closed.is_set()
        response.release_conn.assert_called_once()
        response.close.assert_called_once()

    def test_follow_propagates_upstream_errors(self):
        response = mock.Mock()
        response.stream.side_effect = RuntimeError("upstream broke")

        with pytest.raises(RuntimeError, match="upstream broke"):
            list(instance._stream_kube_log_response(response, follow_timeout=10))

        response.release_conn.assert_called_once()
        response.close.assert_called_once()


@pytest.mark.parametrize(
    "invalid_name",
    [
        "foo,status.phase=Running",
        "foo=bar",
        "foo/bar",
        "Foo",
        "foo_bar",
        "-foo",
        "foo-",
        "",
    ],
)
def test_find_pods_by_name_rejects_field_selector_injection(invalid_name):
    with mock.patch(
        "paasta_tools.api.views.instance.settings", autospec=True
    ) as mock_settings:
        mock_settings.kubernetes_client = mock.Mock()
        with pytest.raises(ApiFailure) as excinfo:
            instance._find_pods_by_name(invalid_name)
    assert excinfo.value.err == 400
    mock_settings.kubernetes_client.core.list_pod_for_all_namespaces.assert_not_called()
