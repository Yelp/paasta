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
from unittest import mock

import pytest

from paasta_tools import deployment_utils
from paasta_tools.kubernetes_tools import KubernetesDeploymentConfig
from paasta_tools.utils import DeploymentsJsonV2
from paasta_tools.utils import DeploymentVersion
from paasta_tools.utils import SystemPaastaConfig


@mock.patch("paasta_tools.deployment_utils.load_v2_deployments_json", autospec=True)
def test_get_currently_deployed_sha(
    mock_load_v2_deployments_json,
):
    mock_load_v2_deployments_json.return_value = DeploymentsJsonV2(
        service="fake-service",
        config_dict={
            "controls": {},
            "deployments": {"everything": {"git_sha": "abc", "docker_image": "foo"}},
        },
    )
    actual = deployment_utils.get_currently_deployed_sha(
        service="service", deploy_group="everything"
    )
    assert actual == "abc"


@mock.patch("paasta_tools.deployment_utils.load_v2_deployments_json", autospec=True)
def test_get_currently_deployed_version_no_image(
    mock_load_v2_deployments_json,
):
    mock_load_v2_deployments_json.return_value = DeploymentsJsonV2(
        service="fake-service",
        config_dict={
            "controls": {},
            "deployments": {"everything": {"git_sha": "abc", "docker_image": "foo"}},
        },
    )
    actual = deployment_utils.get_currently_deployed_version(
        service="service", deploy_group="everything"
    )
    assert actual == DeploymentVersion(sha="abc", image_version=None)


@mock.patch("paasta_tools.deployment_utils.load_v2_deployments_json", autospec=True)
def test_get_currently_deployed_version(
    mock_load_v2_deployments_json,
):
    mock_load_v2_deployments_json.return_value = DeploymentsJsonV2(
        service="fake-service",
        config_dict={
            "controls": {},
            "deployments": {
                "everything": {
                    "git_sha": "abc",
                    "docker_image": "foo",
                    "image_version": "extrastuff",
                }
            },
        },
    )
    actual = deployment_utils.get_currently_deployed_version(
        service="service", deploy_group="everything"
    )
    assert actual == DeploymentVersion(sha="abc", image_version="extrastuff")


@mock.patch("paasta_tools.deployment_utils._log", mock.Mock(), autospec=None)
@mock.patch("paasta_tools.deployment_utils.load_system_paasta_config", autospec=True)
@mock.patch("socket.socket", autospec=True)
def test_trigger_deploys(mock_socket, mock_load_config):
    mock_load_config.return_value = SystemPaastaConfig({}, "/some/fake/dir")
    mock_client = mock_socket.return_value
    deployment_utils.trigger_deploys("a_service")
    assert mock_load_config.call_count == 1
    assert mock_client.connect.call_args_list == [
        mock.call(("sysgit.yelpcorp.com", 5049))
    ]
    assert mock_client.send.call_args_list == [mock.call("a_service\n".encode("utf-8"))]
    assert mock_client.close.call_count == 1


@mock.patch("paasta_tools.deployment_utils._log", autospec=True)
@mock.patch("paasta_tools.deployment_utils._log_audit", autospec=True)
@mock.patch("paasta_tools.remote_git.create_remote_refs", autospec=True)
@mock.patch("paasta_tools.deployment_utils.load_system_paasta_config", autospec=True)
def test_mark_for_deployment_happy(
    mock_load_system_paasta_config, mock_create_remote_refs, mock__log_audit, mock__log
):
    config_mock = mock.Mock()
    config_mock.get_default_push_groups.return_value = None
    mock_load_system_paasta_config.return_value = config_mock
    actual = deployment_utils.mark_for_deployment(
        git_url="fake_git_url",
        deploy_group="fake_deploy_group",
        service="fake_service",
        commit="fake_commit",
        image_version="extrastuff",
    )
    assert actual == 0
    mock_create_remote_refs.assert_called_once_with(
        git_url="fake_git_url", ref_mutator=mock.ANY, force=True
    )
    mock__log_audit.assert_called_once_with(
        action="mark-for-deployment",
        action_details={
            "deploy_group": "fake_deploy_group",
            "commit": "fake_commit",
            "image_version": "extrastuff",
        },
        service="fake_service",
    )


@mock.patch("paasta_tools.deployment_utils._log", autospec=True)
@mock.patch("paasta_tools.deployment_utils._log_audit", autospec=True)
@mock.patch("paasta_tools.remote_git.create_remote_refs", autospec=True)
@mock.patch("paasta_tools.deployment_utils.load_system_paasta_config", autospec=True)
def test_mark_for_deployment_sad(
    mock_load_system_paasta_config, mock_create_remote_refs, mock__log_audit, mock__log
):
    config_mock = mock.Mock()
    config_mock.get_default_push_groups.return_value = None
    mock_load_system_paasta_config.return_value = config_mock
    mock_create_remote_refs.side_effect = Exception("something bad")
    with mock.patch("time.sleep", autospec=True):
        actual = deployment_utils.mark_for_deployment(
            git_url="fake_git_url",
            deploy_group="fake_deploy_group",
            service="fake_service",
            commit="fake_commit",
        )
    assert actual == 1
    assert mock_create_remote_refs.call_count == 3
    assert not mock__log_audit.called


@mock.patch("paasta_tools.deployment_utils._log_audit", autospec=True)
@mock.patch("paasta_tools.deployment_utils._log", autospec=True)
@mock.patch("paasta_tools.remote_git.create_remote_refs", autospec=True)
@mock.patch("paasta_tools.deployment_utils.trigger_deploys", autospec=True)
@mock.patch("paasta_tools.deployment_utils.load_system_paasta_config", autospec=True)
def test_mark_for_deployment_yelpy_repo(
    mock_load_system_paasta_config,
    mock_trigger_deploys,
    mock_create_remote_refs,
    mock__log,
    mock__log_audit,
):
    config_mock = mock.Mock()
    config_mock.get_default_push_groups.return_value = None
    mock_load_system_paasta_config.return_value = config_mock
    deployment_utils.mark_for_deployment(
        git_url="git://false.repo.yelpcorp.com/services/test_services",
        deploy_group="fake_deploy_group",
        service="fake_service",
        commit="fake_commit",
    )
    mock_trigger_deploys.assert_called_once_with(service="fake_service")


@mock.patch("paasta_tools.deployment_utils._log_audit", autospec=True)
@mock.patch("paasta_tools.deployment_utils._log", autospec=True)
@mock.patch("paasta_tools.remote_git.create_remote_refs", autospec=True)
@mock.patch("paasta_tools.deployment_utils.trigger_deploys", autospec=True)
@mock.patch("paasta_tools.deployment_utils.load_system_paasta_config", autospec=True)
def test_mark_for_deployment_nonyelpy_repo(
    mock_load_system_paasta_config,
    mock_trigger_deploys,
    mock_create_remote_refs,
    mock__log,
    mock__log_audit,
):
    config_mock = mock.Mock()
    config_mock.get_default_push_groups.return_value = None
    mock_load_system_paasta_config.return_value = config_mock
    deployment_utils.mark_for_deployment(
        git_url="git://false.repo/services/test_services",
        deploy_group="fake_deploy_group",
        service="fake_service",
        commit="fake_commit",
    )
    assert not mock_trigger_deploys.called


def test_format_tag():
    expected = "refs/tags/paasta-BRANCHNAME-TIMESTAMP-stop"
    actual = deployment_utils._format_tag(
        branch="BRANCHNAME", force_bounce="TIMESTAMP", desired_state="stop"
    )
    assert actual == expected


@mock.patch("paasta_tools.deployment_utils.trigger_deploys", autospec=True)
@mock.patch("paasta_tools.deployment_utils.get_git_url", autospec=True)
@mock.patch("dulwich.client.get_transport_and_path", autospec=True)
@mock.patch("paasta_tools.deployment_utils._log_event", autospec=True)
def test_issue_state_change_for_service(
    mock_log_event,
    get_transport_and_path,
    get_git_url,
    mock_trigger_deploys,
):
    fake_git_url = "BLOORGRGRGRGR.yelpcorp.com"
    fake_path = "somepath"
    get_git_url.return_value = fake_git_url
    mock_git_client = mock.Mock()
    mock_git_client.send_pack.return_value = mock.Mock(ref_status={})
    get_transport_and_path.return_value = (mock_git_client, fake_path)
    deployment_utils.issue_state_change_for_service(
        KubernetesDeploymentConfig(
            cluster="fake_cluster",
            instance="fake_instance",
            service="fake_service",
            config_dict={},
            branch_dict=None,
        ),
        "0",
        "stop",
    )
    get_transport_and_path.assert_called_once_with(fake_git_url)
    mock_git_client.send_pack.assert_called_once_with(
        fake_path.encode(), mock.ANY, mock.ANY
    )
    assert mock_log_event.call_count == 1
    mock_trigger_deploys.assert_called_once_with("fake_service")


def test_make_mutate_refs_func():
    mutate_refs = deployment_utils._make_mutate_refs_func(
        service_config=KubernetesDeploymentConfig(
            cluster="fake_cluster",
            instance="fake_instance",
            service="fake_service",
            config_dict={"deploy_group": "a"},
            branch_dict=None,
        ),
        force_bounce="FORCEBOUNCE",
        desired_state="stop",
    )
    old_refs = {
        b"refs/tags/paasta-a-20160308T053933-deploy": b"hash_for_a",
        b"refs/tags/paasta-b-20160308T053933-deploy": b"hash_for_b",
        b"refs/tags/paasta-c-20160308T053933-deploy": b"hash_for_c",
        b"refs/tags/paasta-d-20160308T053933-deploy": b"hash_for_d",
    }
    expected = dict(old_refs)
    expected.update(
        {b"refs/tags/paasta-fake_cluster.fake_instance-FORCEBOUNCE-stop": b"hash_for_a"}
    )
    actual = mutate_refs(old_refs)
    assert actual == expected


def test_log_event():
    with mock.patch(
        "paasta_tools.deployment_utils.get_username",
        autospec=True,
        return_value="fake_user",
    ), mock.patch(
        "paasta_tools.deployment_utils.socket",
        autospec=True,
    ) as mock_socket, mock.patch(
        "socket.getfqdn", autospec=True, return_value="fake_fqdn"
    ), mock.patch(
        "paasta_tools.deployment_utils._log", autospec=True
    ) as mock_log, mock.patch(
        "paasta_tools.deployment_utils._log_audit", autospec=True
    ) as mock_log_audit:
        mock_socket.getfqdn.return_value = "fake_fqdn"
        service_config = KubernetesDeploymentConfig(
            cluster="fake_cluster",
            instance="fake_instance",
            service="fake_service",
            config_dict={"deploy_group": "fake_deploy_group"},
            branch_dict=None,
        )
        deployment_utils._log_event(service_config, "stop")
        mock_log.assert_called_once_with(
            instance="fake_instance",
            service="fake_service",
            level="event",
            component="deploy",
            cluster="fake_cluster",
            line=(
                "Issued request to change state of fake_instance (an instance of "
                "fake_service) to 'stop' by fake_user@fake_fqdn"
            ),
        )
        mock_log_audit.assert_called_once_with(
            action="stop",
            instance="fake_instance",
            service="fake_service",
            cluster="fake_cluster",
        )


@pytest.mark.parametrize(
    "mark_result,tag_result,expected",
    (
        (0, 0, deployment_utils.RollbackStatus.OK),
        (1, 0, deployment_utils.RollbackStatus.FAILED_MARK),
        (0, 1, deployment_utils.RollbackStatus.FAILED_TAG),
        (1, 1, deployment_utils.RollbackStatus.FAILED_MARK),
        (1337, 0, deployment_utils.RollbackStatus.FAILED_MARK),
        (0, 1337, deployment_utils.RollbackStatus.FAILED_TAG),
    ),
)
def test_rollback_deployment(mark_result, tag_result, expected):
    with mock.patch(
        "paasta_tools.deployment_utils.mark_for_deployment",
        autospec=True,
    ) as mock_mark, mock.patch(
        "paasta_tools.deployment_utils.remote_git",
        autospec=True,
    ) as mock_remote_git:
        mock_mark.return_value = mark_result
        mock_remote_git.create_rollback_tag.return_value = tag_result
        assert (
            deployment_utils.rollback_deployment(
                git_url="foobar",
                service="something",
                deploy_group="this",
                version=DeploymentVersion("aaaa", "2026"),
                from_version=DeploymentVersion("bbbb", "2027"),
            )
            == expected
        )
        mock_mark.assert_called_once_with(
            git_url="foobar",
            service="something",
            deploy_group="this",
            commit="aaaa",
            image_version="2026",
        )
        if mark_result == 0:
            mock_remote_git.create_rollback_tag.assert_called_once_with(
                git_url="foobar",
                deploy_group="this",
                bad_sha="bbbb",
                image_version="2027",
            )
        else:
            mock_remote_git.create_rollback_tag.assert_not_called()
