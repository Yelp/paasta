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
import importlib.metadata
import os
import threading
from unittest import mock
from unittest.mock import ANY
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import call
from unittest.mock import patch

import pytest
from botocore.exceptions import EndpointConnectionError
from pytest import fixture
from pytest import raises
from slackclient import SlackClient
from sticht.rollbacks.base import AWAITING_PREEXISTING_ALERTS_TO_CLEAR_STATE
from sticht.rollbacks.slo import SLOWatcher
from sticht.rollbacks.sources.alertmanager import AlertManagerWatcher

from paasta_tools import utils
from paasta_tools.cli.cmds import mark_for_deployment
from paasta_tools.deployment_utils import RollbackStatus
from paasta_tools.long_running_service_tools import LongRunningServiceConfig
from paasta_tools.paastaapi.models import KubernetesPodV2
from paasta_tools.utils import DeploymentVersion
from paasta_tools.utils import RollbackTypes
from paasta_tools.utils import TimeoutError

MOCK_SYSTEM_PAASTA_CONFIG = utils.SystemPaastaConfig(
    utils.SystemPaastaConfigDict(
        # empty for now since we don't really read anything from here atm
        # ...but this should stop us from writing tests that won't work on
        # GitHub Actions + should make it so that we have one less super-common mock
        # in all our tests :D
        {},
    ),
    "/mock/system/configs",
)


# The slack thread writer tests run under mock.patch.dict(os.environ, ..., clear=True) so
# that the real environment (e.g. Jenkins' BUILD_URL) doesn't change their behavior;
# they set BUILD_URL themselves to simulate running in Jenkins
JENKINS_ENV = {"BUILD_URL": "https://jenkins.example.com/job/1/"}
WRITER_CONFIG: utils.SystemPaastaConfigDict = {
    "slack_thread_writer_config": {
        "table_name": "deploy-slack-threads",
        "region": "us-west-2",
    }
}


@fixture(autouse=True)
def mock_load_system_paasta_config():
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.load_system_paasta_config",
        autospec=True,
        return_value=MOCK_SYSTEM_PAASTA_CONFIG,
    ) as mock_load_system_paasta_config:
        yield mock_load_system_paasta_config


@fixture(autouse=True)
def ensure_default_event_loop():
    # pytest-asyncio clears the default loop; sticht expects one in sync entrypoints.
    # Use a fresh loop without touching asyncio.get_event_loop to avoid warnings.
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            yield
        finally:
            pending = asyncio.all_tasks(loop)
            if pending:
                for task in pending:
                    task.cancel()
                loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
            loop.close()
            asyncio.set_event_loop(None)
    else:
        yield


@fixture(autouse=True)
def mock_alertmanager_watcher_threads():
    with patch(
        "sticht.rollbacks.base.RollbackSlackDeploymentProcess.start_alertmanager_watcher_threads",
        autospec=True,
    ) as mock_start_alertmanager_watcher_threads:
        yield mock_start_alertmanager_watcher_threads


class FakeArgs:
    deploy_group = "test_deploy_group"
    service = "test_service"
    git_url = "git://false.repo/services/test_services"
    commit = "d670460b4b4aece5915caf5c68d12f560a9fe3e4"
    image_version = "extrastuff"
    soa_dir = "fake_soa_dir"
    block = False
    verbose = False
    auto_rollback = False
    verify_image = False
    timeout = 10.0
    auto_certify_delay = 1.0
    auto_abandon_delay = 1.0
    auto_rollback_delay = 1.0
    authors = None
    additional_rollback_groups: list = []
    warn = 17
    polling_interval = None
    diagnosis_interval = None
    time_before_first_diagnosis = None


@fixture
def mock_periodically_update_slack():
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.MarkForDeploymentProcess.periodically_update_slack",
        new_callable=AsyncMock,
        autospec=None,
    ) as periodically_update_slack:
        yield periodically_update_slack


@patch("paasta_tools.cli.cmds.mark_for_deployment.validate_service_name", autospec=True)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.is_docker_image_already_in_registry",
    autospec=True,
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_currently_deployed_sha",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.mark_for_deployment.list_deploy_groups", autospec=True)
def test_paasta_mark_for_deployment_when_verify_image_fails(
    mock_list_deploy_groups,
    mock_get_currently_deployed_sha,
    mock_is_docker_image_already_in_registry,
    mock_validate_service_name,
):
    class FakeArgsRollback(FakeArgs):
        verify_image = True

    mock_list_deploy_groups.return_value = ["test_deploy_groups"]
    mock_is_docker_image_already_in_registry.return_value = False
    with raises(ValueError):
        mark_for_deployment.paasta_mark_for_deployment(FakeArgsRollback)
    mock_is_docker_image_already_in_registry.assert_called_with(
        "test_service",
        "fake_soa_dir",
        "d670460b4b4aece5915caf5c68d12f560a9fe3e4",
        "extrastuff",
    )


@patch("paasta_tools.cli.cmds.mark_for_deployment.validate_service_name", autospec=True)
@patch("paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment", autospec=True)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_currently_deployed_version",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.mark_for_deployment.list_deploy_groups", autospec=True)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.load_system_paasta_config", autospec=True
)
@patch("paasta_tools.remote_git.list_remote_refs", autospec=True)
def test_paasta_mark_for_deployment_returns_0_when_already_deployed_and_no_wait(
    mock_list_remote_refs,
    mock_load_system_paasta_config,
    mock_list_deploy_groups,
    mock_get_currently_deployed_version,
    mock_mark_for_deployment,
    mock_validate_service_name,
):
    """When version already matches and --wait-for-deployment is not set (block=False),
    write the git tag (idempotent) and return 0 without polling."""
    mock_list_deploy_groups.return_value = ["test_deploy_groups"]
    config_mock = mock.Mock()
    config_mock.get_default_push_groups.return_value = None
    mock_load_system_paasta_config.return_value = config_mock
    mock_mark_for_deployment.return_value = 0

    mock_get_currently_deployed_version.return_value = DeploymentVersion(
        FakeArgs.commit, FakeArgs.image_version
    )

    ret = mark_for_deployment.paasta_mark_for_deployment(FakeArgs)
    assert ret == 0
    mock_mark_for_deployment.assert_called_once_with(
        service="test_service",
        deploy_group="test_deploy_group",
        commit=FakeArgs.commit,
        git_url="git://false.repo/services/test_services",
        image_version="extrastuff",
    )


@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.MarkForDeploymentProcess.run_timeout",
    new=1.0,
    autospec=False,
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.mark_for_deployment._log_audit", autospec=True)
@patch("paasta_tools.cli.cmds.mark_for_deployment.get_slack_client", autospec=True)
@patch("paasta_tools.cli.cmds.mark_for_deployment.validate_service_name", autospec=True)
@patch("paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment", autospec=True)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.MarkForDeploymentProcess.do_wait_for_deployment",
    autospec=True,
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_currently_deployed_version",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.mark_for_deployment.list_deploy_groups", autospec=True)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.load_system_paasta_config", autospec=True
)
@patch("paasta_tools.metrics.metrics_lib.get_metrics_interface", autospec=True)
@patch("paasta_tools.remote_git.list_remote_refs", autospec=True)
def test_paasta_mark_for_deployment_enters_polling_when_already_deployed_and_wait(
    mock_list_remote_refs,
    mock_get_metrics,
    mock_load_system_paasta_config,
    mock_list_deploy_groups,
    mock_get_currently_deployed_version,
    mock_do_wait_for_deployment,
    mock_mark_for_deployment,
    mock_validate_service_name,
    mock_get_slack_client,
    mock__log_audit,
    mock_get_instance_configs,
    mock_periodically_update_slack,
):
    """When version already matches and --wait-for-deployment IS set (block=True),
    enter the state machine and poll until healthy."""

    class FakeArgsBlock(FakeArgs):
        block = True
        timeout = 600
        warn = 80
        polling_interval = 15
        diagnosis_interval = 15
        time_before_first_diagnosis = 15
        auto_rollback = False
        auto_certify_delay = None
        auto_abandon_delay = None
        auto_rollback_delay = None

    mock_list_deploy_groups.return_value = ["test_deploy_groups"]
    config_mock = mock.Mock()
    config_mock.get_default_push_groups.return_value = None
    mock_load_system_paasta_config.return_value = config_mock
    mock_get_instance_configs.return_value = {"fake_cluster": []}
    mock_mark_for_deployment.return_value = 0

    mock_get_currently_deployed_version.return_value = DeploymentVersion(
        FakeArgs.commit, FakeArgs.image_version
    )

    def do_wait_side_effect(self, target_commit, target_image_version):
        self.trigger("deploy_finished")

    mock_do_wait_for_deployment.side_effect = do_wait_side_effect

    ret = mark_for_deployment.paasta_mark_for_deployment(FakeArgsBlock)
    assert ret == 0
    mock_mark_for_deployment.assert_called_once_with(
        service="test_service",
        deploy_group="test_deploy_group",
        commit=FakeArgs.commit,
        git_url="git://false.repo/services/test_services",
        image_version="extrastuff",
    )
    mock_do_wait_for_deployment.assert_called_once_with(
        mock.ANY, FakeArgs.commit, FakeArgs.image_version
    )


@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.MarkForDeploymentProcess.run_timeout",
    new=1.0,
    autospec=False,
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.mark_for_deployment._log_audit", autospec=True)
@patch("paasta_tools.cli.cmds.mark_for_deployment.get_slack_client", autospec=True)
@patch("paasta_tools.cli.cmds.mark_for_deployment.validate_service_name", autospec=True)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.rollback_deployment_shim", autospec=True
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim", autospec=True
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.MarkForDeploymentProcess.do_wait_for_deployment",
    autospec=True,
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_currently_deployed_version",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.mark_for_deployment.list_deploy_groups", autospec=True)
@patch("paasta_tools.metrics.metrics_lib.get_metrics_interface", autospec=True)
@patch("paasta_tools.remote_git.list_remote_refs", autospec=True)
@patch("paasta_tools.remote_git.create_rollback_tag", autospec=True)
def test_paasta_mark_for_deployment_with_good_rollback(
    mock_create_rollback_tag,
    mock_list_remote_refs,
    mock_get_metrics,
    mock_list_deploy_groups,
    mock_get_currently_deployed_version,
    mock_do_wait_for_deployment,
    mock_mark_for_deployment,
    mock_rollback_deployment,
    mock_validate_service_name,
    mock_get_slack_client,
    mock__log_audit,
    mock_get_instance_configs,
    mock_periodically_update_slack,
):
    class FakeArgsRollback(FakeArgs):
        auto_rollback = True
        block = True
        timeout = 600
        warn = 80  # % of timeout to warn at
        polling_interval = 15
        diagnosis_interval = 15
        time_before_first_diagnosis = 15

    mock_list_deploy_groups.return_value = ["test_deploy_groups"]
    config_mock = mock.Mock()
    config_mock.get_default_push_groups.return_value = None
    config_mock.get_enable_alertmanager_rollback.return_value = False
    config_mock.get_alertmanager_url.return_value = None
    config_mock.get_alertmanager_poll_interval_s.return_value = 30
    mock_load_system_paasta_config.return_value = config_mock
    mock_get_instance_configs.return_value = {"fake_cluster": [], "fake_cluster2": []}
    mock_mark_for_deployment.return_value = 0
    mock_rollback_deployment.return_value = RollbackStatus.OK

    def do_wait_for_deployment_side_effect(
        self, target_commit, target_image_version, rollback_type=None
    ):
        if (
            target_commit == FakeArgs.commit
            and target_image_version == FakeArgs.image_version
        ):
            self.trigger("rollback_button_clicked")
        else:
            self.trigger("deploy_finished")

    mock_do_wait_for_deployment.side_effect = do_wait_for_deployment_side_effect

    def on_enter_rolled_back_side_effect(self):
        self.trigger("abandon_button_clicked")

    rollback_version = DeploymentVersion("old-sha", None)
    mock_get_currently_deployed_version.return_value = rollback_version
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.MarkForDeploymentProcess.on_enter_rolled_back",
        autospec=True,
        wraps=mark_for_deployment.MarkForDeploymentProcess.on_enter_rolled_back,
        side_effect=on_enter_rolled_back_side_effect,
    ):
        assert mark_for_deployment.paasta_mark_for_deployment(FakeArgsRollback) == 1

    mock_mark_for_deployment.assert_called_once_with(
        service="test_service",
        deploy_group="test_deploy_group",
        commit="d670460b4b4aece5915caf5c68d12f560a9fe3e4",
        git_url="git://false.repo/services/test_services",
        image_version="extrastuff",
    )
    mock_rollback_deployment.assert_called_once_with(
        service="test_service",
        deploy_group="test_deploy_group",
        git_url="git://false.repo/services/test_services",
        version=rollback_version,
        from_version=DeploymentVersion(
            "d670460b4b4aece5915caf5c68d12f560a9fe3e4", "extrastuff"
        ),
    )

    mock_do_wait_for_deployment.assert_any_call(
        mock.ANY, "d670460b4b4aece5915caf5c68d12f560a9fe3e4", "extrastuff"
    )
    mock_do_wait_for_deployment.assert_any_call(
        mock.ANY, "old-sha", None, RollbackTypes.USER_INITIATED_ROLLBACK
    )
    assert mock_do_wait_for_deployment.call_count == 2
    # in normal usage, this would also be called once per m-f-d, but we mock that out above
    # so _log_audit is only called as part of handling the rollback
    assert mock__log_audit.call_count == len(mock_list_deploy_groups.return_value)
    mock__log_audit.assert_called_once_with(
        action="rollback",
        action_details={
            "deploy_group": "test_deploy_group",
            "rolled_back_from": "DeploymentVersion(sha=d670460b4b4aece5915caf5c68d12f560a9fe3e4, image_version=extrastuff)",
            "rolled_back_to": "old-sha",
            "rollback_type": "user_initiated_rollback",
            "dry_run": "False",
        },
        service="test_service",
    )

    mock_get_metrics.assert_called_once_with("paasta.mark_for_deployment")
    mock_get_metrics.return_value.create_timer.assert_called_once_with(
        name="deploy_duration",
        default_dimensions=dict(
            paasta_service="test_service",
            deploy_group="test_deploy_group",
            old_version="old-sha",
            new_version="DeploymentVersion(sha=d670460b4b4aece5915caf5c68d12f560a9fe3e4, image_version=extrastuff)",
            deploy_timeout=600,
            wait_for_deployment=True,
        ),
    )
    mock_timer = mock_get_metrics.return_value.create_timer.return_value
    mock_timer.start.assert_called_once_with()
    mock_timer.stop.assert_called_once_with(
        tmp_dimensions=dict(
            exit_status=1,
        )
    )
    mock_emit_event = mock_get_metrics.return_value.emit_event
    event_dimensions = dict(
        paasta_service="test_service",
        deploy_group="test_deploy_group",
        rolled_back_from="DeploymentVersion(sha=d670460b4b4aece5915caf5c68d12f560a9fe3e4, image_version=extrastuff)",
        rolled_back_to="old-sha",
        rollback_type="user_initiated_rollback",
        dry_run="False",
    )
    expected_calls = []
    for cluster in mock_get_instance_configs.return_value.keys():
        dims = dict(event_dimensions)
        dims["paasta_cluster"] = cluster
        exp_call = call(name="rollback", dimensions=dims)
        expected_calls.append(exp_call)
    mock_emit_event.assert_has_calls(expected_calls, any_order=True)


@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.mark_for_deployment._log_audit", autospec=True)
@patch("paasta_tools.remote_git.get_authors", autospec=True)
@patch("paasta_tools.cli.cmds.mark_for_deployment.get_slack_client", autospec=True)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim", autospec=True
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.wait_for_deployment",
    new_callable=AsyncMock,
)
@patch("sticht.rollbacks.slo.get_slos_for_service", autospec=True)
def test_MarkForDeployProcess_handles_wait_for_deployment_failure(
    mock_get_slos_for_service,
    mock_wait_for_deployment,
    mock_mark_for_deployment,
    mock_get_slack_client,
    mock_get_authors,
    mock__log_audit,
    mock_get_instance_configs,
):
    mock_get_authors.return_value = 0, "fakeuser1 fakeuser2"
    mock_load_system_paasta_config.return_value = MOCK_SYSTEM_PAASTA_CONFIG
    mfdp = mark_for_deployment.MarkForDeploymentProcess(
        service="service",
        block=True,
        auto_rollback=True,
        deploy_info={
            "pipeline": [{"step": "test_deploy_group", "slack_notify": False}],
            "slack_channels": ["#test"],
        },
        deploy_group="test_deploy_group",
        commit="abc123432u49",
        old_git_sha="abc123455",
        git_url="git@git.yelpcorp.com:services/repo",
        soa_dir=None,
        timeout=None,
        warn_pct=None,
        auto_certify_delay=1,
        auto_abandon_delay=1,
        auto_rollback_delay=1,
    )

    mock_mark_for_deployment.return_value = 0
    mock_wait_for_deployment.side_effect = Exception()

    retval = mfdp.run()

    assert mock_mark_for_deployment.call_count == 1
    assert mock_wait_for_deployment.call_count == 1
    assert mfdp.state == "deploy_errored"
    assert retval == 2
    assert not mock__log_audit.called


@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch("paasta_tools.remote_git.get_authors", autospec=True)
@patch("paasta_tools.cli.cmds.mark_for_deployment.get_slack_client", autospec=True)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim", autospec=True
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.wait_for_deployment",
    new_callable=AsyncMock,
)
@patch("sticht.rollbacks.slo.get_slos_for_service", autospec=True)
def test_MarkForDeployProcess_handles_first_time_deploys(
    mock_get_slos_for_service,
    mock_wait_for_deployment,
    mock_mark_for_deployment,
    mock_get_slack_client,
    mock_get_authors,
    mock_get_instance_configs,
    mock_periodically_update_slack,
):
    mock_get_authors.return_value = 0, "fakeuser1 fakeuser2"
    mfdp = mark_for_deployment.MarkForDeploymentProcess(
        service="service",
        block=True,
        auto_rollback=True,
        deploy_info=MagicMock(),
        deploy_group=None,
        commit="abc123432u49",
        old_git_sha=None,
        git_url="git@git.yelpcorp.com:services/repo",
        soa_dir=None,
        timeout=None,
        warn_pct=None,
        auto_certify_delay=1,
        auto_abandon_delay=1,
        auto_rollback_delay=1,
    )

    mock_mark_for_deployment.return_value = 0
    mock_wait_for_deployment.side_effect = Exception()

    retval = mfdp.run()

    assert mock_mark_for_deployment.call_count == 1
    assert mock_wait_for_deployment.call_count == 1
    assert mfdp.state == "deploy_errored"
    assert retval == 2


@patch.object(
    mark_for_deployment,
    "get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch.object(mark_for_deployment, "get_authors_to_be_notified", autospec=True)
@patch.object(mark_for_deployment, "get_currently_deployed_sha", autospec=True)
@patch.object(mark_for_deployment, "get_slack_client", autospec=True)
@patch("sticht.rollbacks.slo.get_slos_for_service", autospec=True)
def test_MarkForDeployProcess_get_authors_diffs_against_prod_deploy_group(
    mock_get_slos_for_service,
    mock_get_slack_client,
    mock_get_currently_deployed_sha,
    mock_get_authors_to_be_notified,
    mock_get_instance_configs,
):
    # get_authors should calculate authors since the production_deploy_group's
    # current SHA, when available.
    mock_get_currently_deployed_sha.return_value = "aaaaaaaa"
    mfdp = mark_for_deployment.MarkForDeploymentProcess(
        service="service",
        block=True,
        auto_rollback=False,
        deploy_info={"production_deploy_group": "prod"},
        deploy_group=None,
        commit="abc123512",
        old_git_sha="asgdser23",
        git_url="git@git.yelpcorp.com:services/repo",
        soa_dir=None,
        timeout=None,
        warn_pct=None,
        auto_certify_delay=1,
        auto_abandon_delay=1,
        auto_rollback_delay=1,
        authors=["fakeuser1"],
    )
    mfdp.get_authors()
    mock_get_authors_to_be_notified.assert_called_once_with(
        git_url="git@git.yelpcorp.com:services/repo",
        from_sha="aaaaaaaa",
        to_sha="abc123512",
        authors=["fakeuser1"],
    )


@patch.object(
    mark_for_deployment,
    "get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch.object(mark_for_deployment, "get_authors_to_be_notified", autospec=True)
@patch.object(mark_for_deployment, "get_currently_deployed_sha", autospec=True)
@patch.object(mark_for_deployment, "get_slack_client", autospec=True)
@patch.object(mark_for_deployment, "load_system_paasta_config", autospec=None)
@patch("sticht.rollbacks.slo.get_slos_for_service", autospec=True)
def test_MarkForDeployProcess_get_authors_falls_back_to_current_deploy_group(
    mock_get_slos_for_service,
    mock_load_system_paasta_config,
    mock_get_slack_client,
    mock_get_currently_deployed_sha,
    mock_get_authors_to_be_notified,
    mock_get_instance_configs,
):
    # When there's no production_deploy_group configured, get_authors should
    # fall back to calculating authors using the previous SHA for this deploy
    # group.
    mfdp = mark_for_deployment.MarkForDeploymentProcess(
        service="service",
        block=True,
        auto_rollback=False,
        # No production_deploy_group!
        deploy_info={},
        deploy_group=None,
        commit="abc123512",
        old_git_sha="asgdser23",
        git_url="git@git.yelpcorp.com:services/repo1",
        soa_dir=None,
        timeout=None,
        warn_pct=None,
        auto_certify_delay=1,
        auto_abandon_delay=1,
        auto_rollback_delay=1,
        authors="fakeuser1",
    )
    mfdp.get_authors()
    mock_get_authors_to_be_notified.assert_called_once_with(
        git_url="git@git.yelpcorp.com:services/repo1",
        from_sha="asgdser23",
        to_sha="abc123512",
        authors="fakeuser1",
    )


@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch("paasta_tools.remote_git.get_authors", autospec=True)
@patch("paasta_tools.cli.cmds.mark_for_deployment.get_slack_client", autospec=True)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim", autospec=True
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.wait_for_deployment",
    new_callable=AsyncMock,
)
@patch("sticht.rollbacks.slo.get_slos_for_service", autospec=True)
def test_MarkForDeployProcess_handles_wait_for_deployment_cancelled(
    mock_get_slos_for_service,
    mock_wait_for_deployment,
    mock_mark_for_deployment,
    mock_get_slack_client,
    mock_get_authors,
    mock_get_instance_configs,
    mock_periodically_update_slack,
):
    mock_get_authors.return_value = 0, "fakeuser1 fakeuser2"
    mfdp = mark_for_deployment.MarkForDeploymentProcess(
        service="service",
        block=True,
        # auto_rollback only controls SLO-based auto-rollbacks: with auto_rollback_on_timeout turned off, a timeout
        # must still cancel the deploy rather than roll it back
        auto_rollback=True,
        deploy_info={"pipeline": [], "auto_rollback_on_timeout": False},
        deploy_group=None,
        commit="abc123512",
        old_git_sha="asgdser23",
        git_url="git@git.yelpcorp.com:services/repo1",
        soa_dir=None,
        timeout=None,
        warn_pct=None,
        auto_certify_delay=1,
        auto_abandon_delay=1,
        auto_rollback_delay=1,
    )

    mock_mark_for_deployment.return_value = 0
    # This should really be a KeyboardInterrupt - but something about the mock -> unittest.mock
    # migration has this test hang if we use KeyboardInterrupt here.
    # XXX: why?!?
    mock_wait_for_deployment.side_effect = TimeoutError()

    retval = mfdp.run()

    assert mock_mark_for_deployment.call_count == 1
    assert retval == 1
    assert mfdp.state == "deploy_cancelled"


@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch("paasta_tools.remote_git.get_authors", autospec=True)
@patch("paasta_tools.cli.cmds.mark_for_deployment.Thread", autospec=True)
@patch("paasta_tools.cli.cmds.mark_for_deployment.get_slack_client", autospec=True)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim", autospec=True
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.wait_for_deployment",
    new_callable=AsyncMock,
)
@patch("sticht.slack.get_slack_events", autospec=True)
@patch("sticht.rollbacks.slo.get_slos_for_service", autospec=True)
def test_MarkForDeployProcess_skips_wait_for_deployment_when_block_is_False(
    mock_get_slos_for_service,
    mock_get_slack_events,
    mock_wait_for_deployment,
    mock_mark_for_deployment,
    mock_get_slack_client,
    mock_Thread,
    mock_get_authors,
    mock_get_instance_configs,
):
    mock_get_authors.return_value = 0, "fakeuser1 fakeuser2"
    mfdp = mark_for_deployment.MarkForDeploymentProcess(
        service="service",
        block=False,
        auto_rollback=False,
        deploy_info=MagicMock(),
        deploy_group=None,
        commit="abc123456789",
        old_git_sha="oldsha1234",
        git_url="git@git.yelpcorp.com:services/repo1",
        soa_dir=None,
        timeout=None,
        warn_pct=None,
        auto_certify_delay=1,
        auto_abandon_delay=1,
        auto_rollback_delay=1,
    )

    mock_mark_for_deployment.return_value = 0
    mock_wait_for_deployment.side_effect = Exception()

    retval = mfdp.run()

    assert mock_mark_for_deployment.call_count == 1
    assert mock_wait_for_deployment.call_count == 0
    assert retval == 0
    assert mfdp.state == "deploying"


@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch("paasta_tools.remote_git.get_authors", autospec=True)
@patch("paasta_tools.cli.cmds.mark_for_deployment.get_slack_client", autospec=True)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim", autospec=True
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.wait_for_deployment",
    new_callable=AsyncMock,
)
@patch("sticht.rollbacks.slo.get_slos_for_service", autospec=True)
def test_MarkForDeployProcess_goes_to_mfd_failed_when_mark_for_deployment_fails(
    mock_get_slos_for_service,
    mock_wait_for_deployment,
    mock_mark_for_deployment,
    mock_get_slack_client,
    mock_get_authors,
    mock_get_instance_configs,
    mock_periodically_update_slack,
):
    mock_get_authors.return_value = 0, "fakeuser1 fakeuser2"
    mfdp = mark_for_deployment.MarkForDeploymentProcess(
        service="service",
        block=False,  # shouldn't matter for this test
        auto_rollback=False,  # shouldn't matter for this test
        deploy_info=MagicMock(),
        deploy_group=None,
        commit="asbjkslerj",
        old_git_sha="abscerwerr",
        git_url="git@git.yelpcorp.com:services/repo1",
        soa_dir=None,
        timeout=None,
        warn_pct=None,
        auto_certify_delay=1,
        auto_abandon_delay=1,
        auto_rollback_delay=1,
    )

    mock_mark_for_deployment.return_value = 1
    mock_wait_for_deployment.side_effect = Exception()

    retval = mfdp.run()

    assert mock_mark_for_deployment.call_count == 1
    assert mock_wait_for_deployment.call_count == 0
    assert retval == 1
    assert mfdp.state == "mfd_failed"


class WrappedMarkForDeploymentProcess(mark_for_deployment.MarkForDeploymentProcess):
    def __init__(self, *args, **kwargs):
        self.trigger_history = []
        self.state_history = []
        super().__init__(*args, **kwargs)
        self.orig_trigger = self.trigger
        self.trigger = self._trigger

    def _trigger(self, trigger_name):
        self.trigger_history.append(trigger_name)
        self.orig_trigger(trigger_name)

    def get_slack_client(self):
        fake_slack_client = mock.MagicMock(spec=SlackClient)
        fake_slack_client.api_call.return_value = {
            "ok": True,
            "message": {"ts": 1234531337},
            "channel": "FAKE CHANNEL ID",
        }
        return fake_slack_client

    def start_timer(self, timeout, trigger, message_verb, **kwargs):
        return super().start_timer(0, trigger, message_verb, **kwargs)

    def after_state_change(self, *args, **kwargs):
        self.state_history.append(self.state)
        super().after_state_change(*args, **kwargs)

    def start_slo_watcher_threads(self, service, soa_dir):
        pass


@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim",
    return_value=0,
    autospec=True,
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.wait_for_deployment",
    new_callable=AsyncMock,
)
@patch("paasta_tools.cli.cmds.mark_for_deployment._log", autospec=True)
def test_MarkForDeployProcess_happy_path(
    mock_log,
    mock_wait_for_deployment,
    mock_mark_for_deployment,
    mock_get_instance_configs,
    mock_periodically_update_slack,
):
    mock_log.return_value = None
    mfdp = WrappedMarkForDeploymentProcess(
        service="service",
        deploy_info=MagicMock(),
        deploy_group="deploy_group",
        commit="commit",
        old_git_sha="old_git_sha",
        git_url="git_url",
        auto_rollback=True,
        block=True,
        soa_dir="soa_dir",
        timeout=3600,
        warn_pct=50,
        auto_certify_delay=None,
        auto_abandon_delay=600,
        auto_rollback_delay=30,
        authors=None,
    )

    mfdp.run_timeout = 1
    assert mfdp.run() == 0
    assert mfdp.trigger_history == [
        "start_deploy",
        "mfd_succeeded",
        "deploy_finished",
        "auto_certify",
    ]
    assert mfdp.state_history == ["start_deploy", "deploying", "deployed", "complete"]


@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim",
    return_value=0,
    autospec=True,
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.wait_for_deployment",
    new_callable=AsyncMock,
)
@patch("paasta_tools.cli.cmds.mark_for_deployment._log", autospec=True)
@patch("paasta_tools.cli.cmds.wait_for_deployment._log", autospec=True)
def test_MarkForDeployProcess_happy_path_skips_complete_if_no_auto_rollback(
    mock__log1,
    mock__log2,
    mock_wait_for_deployment,
    mock_mark_for_deployment,
    mock_get_instance_configs,
    mock_periodically_update_slack,
):
    mock__log1.return_value = None
    mock__log2.return_value = None
    mfdp = WrappedMarkForDeploymentProcess(
        service="service",
        deploy_info=MagicMock(),
        deploy_group="deploy_group",
        commit="commit",
        old_git_sha="old_git_sha",
        git_url="git_url",
        auto_rollback=False,
        block=True,
        soa_dir="soa_dir",
        timeout=3600,
        warn_pct=50,
        auto_certify_delay=None,
        auto_abandon_delay=600,
        auto_rollback_delay=30,
        authors=None,
    )

    mfdp.run_timeout = 1
    assert mfdp.run() == 0
    assert mfdp.trigger_history == ["start_deploy", "mfd_succeeded", "deploy_finished"]
    assert mfdp.state_history == ["start_deploy", "deploying", "deployed"]


@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.MarkForDeploymentProcess.any_slo_failing",
    autospec=True,
)
def test_MarkForDeployProcess_get_available_buttons_failing_slos_show_disable_rollback(
    mock_any_slo_failing,
    mock_get_instance_configs,
):
    mock_any_slo_failing.return_value = True
    mfdp = WrappedMarkForDeploymentProcess(
        service="service",
        deploy_info={"pipeline": []},
        deploy_group="deploy_group",
        commit="commit",
        old_git_sha="old_git_sha",
        git_url="git_url",
        auto_rollback=True,
        block=True,
        soa_dir="soa_dir",
        timeout=3600,
        warn_pct=50,
        auto_certify_delay=None,
        auto_abandon_delay=600,
        auto_rollback_delay=30,
        authors=None,
    )

    # Test only get_available_buttons
    mfdp.run_timeout = 1
    mfdp.state = "deploying"
    assert "disable_auto_rollbacks" in mfdp.get_available_buttons()
    assert "enable_auto_rollbacks" not in mfdp.get_available_buttons()

    mock_any_slo_failing.return_value = True
    mfdp = WrappedMarkForDeploymentProcess(
        service="service",
        # crashloop and timeout auto-rollbacks are on by default: turn them off so that no kind of auto-rollback
        # is enabled
        deploy_info={
            "auto_rollback_on_timeout": False,
            "pipeline": [
                {"step": "deploy_group", "enable_crashloop_auto_rollback": False}
            ],
        },
        deploy_group="deploy_group",
        commit="commit",
        old_git_sha="old_git_sha",
        git_url="git_url",
        auto_rollback=False,
        block=True,
        soa_dir="soa_dir",
        timeout=3600,
        warn_pct=50,
        auto_certify_delay=None,
        auto_abandon_delay=600,
        auto_rollback_delay=30,
        authors=None,
    )

    mfdp.run_timeout = 1
    mfdp.state = "deploying"
    assert "disable_auto_rollbacks" not in mfdp.get_available_buttons()
    assert "enable_auto_rollbacks" in mfdp.get_available_buttons()


def test_MarkForDeployProcess_send_manual_rollback_instructions_with_no_old_git_sha():
    """Test that rollback instructions are not sent when old_git_sha is None (new deploy group)."""
    with mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info=MagicMock(),
            deploy_group="new_deploy_group",
            commit="new_commit_sha",
            old_git_sha=None,
            git_url="git_url",
            auto_rollback=False,
            block=False,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )

        mfdp.update_slack_thread = mock.Mock(autospec=True)

        with mock.patch("builtins.print", autospec=True) as mock_print:
            mfdp.send_manual_rollback_instructions()

        mfdp.update_slack_thread.assert_not_called()
        mock_print.assert_not_called()


def test_MarkForDeployProcess_send_manual_rollback_instructions_with_old_git_sha():
    """Test that rollback instructions are sent when old_git_sha is set."""
    with mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info=MagicMock(),
            deploy_group="deploy_group",
            commit="new_commit_sha",
            old_git_sha="old_commit_sha",
            git_url="git_url",
            auto_rollback=False,
            block=False,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )

        mfdp.update_slack_thread = mock.Mock(autospec=True)

        with mock.patch("builtins.print", autospec=True) as mock_print:
            mfdp.send_manual_rollback_instructions()

        mock_print.assert_called_once()
        assert "--commit old_commit_sha" in mock_print.call_args[0][0]


def test_MarkForDeployProcess_send_manual_rollback_instructions_same_version():
    """Test that rollback instructions are not sent when deployment versions are the same."""
    same_sha = "same_commit_sha"
    with mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info=MagicMock(),
            deploy_group="deploy_group",
            commit=same_sha,
            old_git_sha=same_sha,
            git_url="git_url",
            auto_rollback=False,
            block=False,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )

        mfdp.update_slack_thread = mock.Mock(autospec=True)

        with mock.patch("builtins.print", autospec=True) as mock_print:
            mfdp.send_manual_rollback_instructions()

        mfdp.update_slack_thread.assert_not_called()
        mock_print.assert_not_called()


def _slo_transcoder_installed() -> bool:
    try:
        importlib.metadata.distribution("slo-transcoder")
        return True
    except importlib.metadata.PackageNotFoundError:
        return False


@pytest.mark.skipif(
    not _slo_transcoder_installed(),
    reason="slo-transcoder not installed (not on Yelp infra)",
)
def test_slo_transcoder_is_importable():
    # this test only makes sense on yelpy boxes that have slo_transcoder installed
    # ... and it will catch shenanigans like being unable to load slo_transcoder
    # ... since we otherwise throw any exceptions into the void
    # e.g., at one point this was broken due to a Python upgrade breaking a transitive
    # dependency's importability in a way that we couldn't see without a debugger/LLM
    from sticht.rollbacks.slo import SLO_TRANSCODER_LOADED

    assert SLO_TRANSCODER_LOADED is True


def test_MarkForDeployProcess_crashloop_triggers_rollback(
    mock_periodically_update_slack,
):
    """When crashloops are detected during deploying, the state machine transitions to rollback."""

    def simulate_crashloop(
        self, target_commit, target_image_version, rollback_type=None
    ):
        if target_commit == "commit":
            self.on_crashloop_detected("cluster1", "instance1", True)
        # this case handles the automatic rollback so that we don't loop forever :p
        else:
            self.trigger("deploy_finished")

    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim",
        autospec=True,
        return_value=0,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment.rollback_deployment_shim",
        autospec=True,
        return_value=RollbackStatus.OK,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment.MarkForDeploymentProcess.do_wait_for_deployment",
        autospec=True,
        # this is slighlty funky, but this is a little easier than really going through do_wait_for_deployment()
        side_effect=simulate_crashloop,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment._log",
        autospec=True,
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info={
                "pipeline": [
                    {"step": "deploy_group", "enable_crashloop_auto_rollback": True}
                ]
            },
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=False,
            block=True,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )

        mfdp.run_timeout = 1
        assert mfdp.run() == 1
        assert "crashloops_started_failing" in mfdp.trigger_history
        assert "rollback_crashloop_failure" in mfdp.trigger_history
        assert "start_rollback" in mfdp.state_history


def test_MarkForDeployProcess_crashloop_recovery_does_not_cancel(
    mock_periodically_update_slack,
):
    """Once crashlooping is detected, recovery does not cancel the rollback countdown."""
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info={"pipeline": []},
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=False,
            block=True,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )

    mfdp.state = "deploying"
    mfdp.trigger_history.clear()

    mfdp.on_crashloop_detected("cluster1", "instance1", True)
    assert "crashloops_started_failing" in mfdp.trigger_history

    mfdp.trigger_history.clear()
    # Recovery reported — should NOT cancel
    mfdp.on_crashloop_detected("cluster1", "instance1", False)
    assert "crashloops_stopped_failing" not in mfdp.trigger_history
    assert mfdp.any_crashloop_failing()


def test_on_crashloop_detected_multi_instance_aggregation(
    mock_periodically_update_slack,
):
    """Only fires trigger on first crashlooping instance; recovery never clears."""
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info={"pipeline": []},
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=False,
            block=True,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )

    mfdp.state = "deploying"
    mfdp.trigger_history.clear()

    # inst1: first detection — triggers immediately
    mfdp.on_crashloop_detected("cluster1", "inst1", True)
    assert "crashloops_started_failing" in mfdp.trigger_history

    mfdp.trigger_history.clear()
    # inst2: also crashlooping — already failing so no new trigger
    mfdp.on_crashloop_detected("cluster1", "inst2", True)
    assert "crashloops_started_failing" not in mfdp.trigger_history

    mfdp.trigger_history.clear()
    # inst1 reports recovery — still failing (no recovery logic)
    mfdp.on_crashloop_detected("cluster1", "inst1", False)
    assert "crashloops_stopped_failing" not in mfdp.trigger_history
    assert mfdp.any_crashloop_failing()

    mfdp.trigger_history.clear()
    # inst2 reports recovery — still failing (no recovery logic)
    mfdp.on_crashloop_detected("cluster1", "inst2", False)
    assert "crashloops_stopped_failing" not in mfdp.trigger_history
    assert mfdp.any_crashloop_failing()


def test_crashloop_auto_rollback_disabled_does_not_pass_crashloop_fn(
    mock_periodically_update_slack,
    mock_load_system_paasta_config,
):
    # NOTE: we don't have this as the default 'cause we're going to remove this toggle
    # (and this test) entirely once we're fully rolled out :p
    mock_config = utils.SystemPaastaConfig(
        utils.SystemPaastaConfigDict({"enable_crashloop_auto_rollback": False}),
        "/mock/system/configs",
    )
    mock_load_system_paasta_config.return_value = mock_config

    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info={"pipeline": []},
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=False,
            block=True,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )

    assert mfdp.crashloop_auto_rollback_enabled is False


def test_pods_above_crashloop_threshold_all_crashing():
    current_counts = {"pod1": 3, "pod2": 4}
    baseline_counts = {"pod1": 1, "pod2": 1}
    assert (
        mark_for_deployment.pods_above_crashloop_threshold(
            current_counts, baseline_counts, min_restarts=2
        )
        is True
    )


def test_pods_above_crashloop_threshold_no_increase():
    current_counts = {"pod1": 2, "pod2": 2}
    baseline_counts = {"pod1": 2, "pod2": 2}
    assert (
        mark_for_deployment.pods_above_crashloop_threshold(
            current_counts, baseline_counts, min_restarts=2
        )
        is False
    )


def test_pods_above_crashloop_threshold_below_min_restarts():
    current_counts = {"pod1": 1, "pod2": 1}
    baseline_counts = {"pod1": 0, "pod2": 0}
    assert (
        mark_for_deployment.pods_above_crashloop_threshold(
            current_counts, baseline_counts, min_restarts=2
        )
        is False
    )


def test_pods_above_crashloop_threshold_percentage():
    current_counts = {"pod1": 3, "pod2": 3, "pod3": 0}
    baseline_counts = {"pod1": 1, "pod2": 1, "pod3": 0}
    assert (
        mark_for_deployment.pods_above_crashloop_threshold(
            current_counts, baseline_counts, min_restarts=2, percentage_threshold=0.5
        )
        is True
    )
    assert (
        mark_for_deployment.pods_above_crashloop_threshold(
            current_counts, baseline_counts, min_restarts=2, percentage_threshold=1.0
        )
        is False
    )


def test_pods_above_crashloop_threshold_new_pods():
    current_counts = {"pod1": 3, "pod_new": 3}
    baseline_counts = {"pod1": 1}
    assert (
        mark_for_deployment.pods_above_crashloop_threshold(
            current_counts, baseline_counts, min_restarts=2
        )
        is True
    )


def test_get_pod_restart_counts_ignores_old_version():
    version = DeploymentVersion(sha="abc123", image_version=None)

    old_version_status = MagicMock()
    old_version_status.git_sha = "old_sha"
    old_version_status.image_version = None
    old_version_status.pods = [MagicMock(spec=KubernetesPodV2)]

    status = MagicMock()
    status.kubernetes_v2.versions = [old_version_status]

    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_main_container",
        autospec=True,
    ):
        assert mark_for_deployment.get_pod_restart_counts(version, status) == {}


def test_diagnose_why_instance_is_stuck_returns_restart_counts():
    mock_api = MagicMock()
    mock_status = MagicMock()
    mock_status.kubernetes_v2.versions = []
    mock_api.service.status_instance.return_value = mock_status

    version = DeploymentVersion(sha="abc123", image_version=None)
    instance_config = MagicMock(spec=LongRunningServiceConfig)
    instance_config.get_instance_type.return_value = "kubernetes"

    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.client.get_paasta_oapi_client",
        autospec=True,
        return_value=mock_api,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_pod_restart_counts",
        autospec=True,
        return_value={"pod1": 3, "pod2": 4},
    ):
        result = mark_for_deployment.diagnose_why_instance_is_stuck(
            service="service",
            instance="instance",
            cluster="cluster1",
            version=version,
            instance_config=instance_config,
            should_ping_for_unhealthy_pods=False,
            notify_fn=None,
        )

    assert result == {"pod1": 3, "pod2": 4}


def test_log_crashloop_rollback():
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
        return_value={"cluster1": []},
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info={"pipeline": []},
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=False,
            block=False,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )

    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment._log_audit",
        autospec=True,
    ) as mock_log_audit:
        mfdp.log_crashloop_rollback()

    mock_log_audit.assert_called_once()
    call_kwargs = mock_log_audit.call_args[1]
    assert call_kwargs["action"] == "rollback"
    assert (
        call_kwargs["action_details"]["rollback_type"]
        == RollbackTypes.AUTOMATIC_CRASHLOOP_ROLLBACK.value
    )


def _make_timeout_mfdp(deploy_config=None, old_git_sha="old_git_sha"):
    """A MarkForDeploymentProcess for the timeout auto-rollback tests, where only the top-level deploy.yaml config
    and whether there's a previous version to roll back to vary."""
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ):
        return WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info={
                "pipeline": [{"step": "deploy_group"}],
                **(deploy_config or {}),
            },
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha=old_git_sha,
            git_url="git_url",
            auto_rollback=False,
            block=True,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )


@pytest.mark.parametrize(
    "deploy_config,system_config,old_git_sha,expected",
    [
        # on unless something turns it off
        ({}, {}, "old_git_sha", True),
        # turned off for this service
        ({"auto_rollback_on_timeout": False}, {}, "old_git_sha", False),
        # turned off for the whole cluster
        ({}, {"auto_rollback_on_timeout": False}, "old_git_sha", False),
        # turned off for the whole cluster, but turned on for this service
        (
            {"auto_rollback_on_timeout": True},
            {"auto_rollback_on_timeout": False},
            "old_git_sha",
            True,
        ),
        # on by default, but this is a first deploy so there's nothing to roll back to
        ({}, {}, None, False),
    ],
)
def test_timeout_auto_rollback_config(
    deploy_config,
    system_config,
    old_git_sha,
    expected,
    mock_periodically_update_slack,
    mock_load_system_paasta_config,
):
    mock_load_system_paasta_config.return_value = utils.SystemPaastaConfig(
        utils.SystemPaastaConfigDict(system_config),
        "/mock/system/configs",
    )

    mfdp = _make_timeout_mfdp(deploy_config, old_git_sha=old_git_sha)

    assert mfdp.timeout_auto_rollback_available is expected
    assert mfdp.timeout_rollbacks_enabled() is expected


def test_MarkForDeployProcess_timeout_triggers_rollback(
    mock_periodically_update_slack,
):
    """When waiting for the new version times out, the state machine transitions to rollback."""

    def simulate_timeout(*args, git_sha, **kwargs):
        # only the new version times out: waiting for the automatic rollback finishes right away so that we don't
        # loop forever :p
        if git_sha == "commit":
            raise TimeoutError

    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim",
        autospec=True,
        return_value=0,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment.rollback_deployment_shim",
        autospec=True,
        return_value=RollbackStatus.OK,
    ), patch(
        # unlike the crashloop version of this test, we go through the real do_wait_for_deployment() since that's
        # where timeouts are told apart from someone cancelling the deploy
        "paasta_tools.cli.cmds.mark_for_deployment.wait_for_deployment",
        autospec=True,
        side_effect=simulate_timeout,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment._log",
        autospec=True,
    ):
        mfdp = _make_timeout_mfdp({"auto_rollback_on_timeout": True})

        mfdp.run_timeout = 1
        assert mfdp.run() == 1
        assert "deploy_timed_out" in mfdp.trigger_history
        assert "rollback_timeout_failure" in mfdp.trigger_history
        assert "start_rollback" in mfdp.state_history
        assert mfdp.rollback_type == RollbackTypes.AUTOMATIC_TIMEOUT_ROLLBACK


@pytest.mark.parametrize(
    "deploy_config,state",
    [
        # timeout-based auto-rollbacks are turned off, and waiting for the new version times out
        ({"auto_rollback_on_timeout": False}, "deploying"),
        # timeout-based auto-rollbacks are enabled, but it's waiting for a rollback that times out: we must not
        # roll back again
        ({"auto_rollback_on_timeout": True}, "rolling_back"),
    ],
)
def test_MarkForDeployProcess_timeout_cancels_deploy_when_not_rolling_back(
    deploy_config,
    state,
    mock_periodically_update_slack,
):
    mfdp = _make_timeout_mfdp(deploy_config)
    mfdp.state = state

    mfdp.trigger("deploy_timed_out")
    assert not mfdp.is_timer_running()
    assert mfdp.state == "deploy_cancelled"


@pytest.mark.parametrize(
    "button_trigger",
    [
        # the only button shown during the countdown
        "skip_auto_rollback_button_clicked",
        # hidden during the countdown, but a click can still land just as the deploy times out
        "disable_auto_rollbacks_button_clicked",
        # same as above
        "forward_button_clicked",
    ],
)
def test_MarkForDeployProcess_cancelling_timeout_rollback_cancels_deploy(
    button_trigger,
    mock_periodically_update_slack,
):
    """Nothing is waiting for the deploy after a timeout, so cancelling the rollback countdown must end the deploy."""
    mfdp = _make_timeout_mfdp({"auto_rollback_on_timeout": True})
    mfdp.state = "deploying"

    mfdp.trigger("deploy_timed_out")
    assert mfdp.is_timer_running("rollback_timeout_failure")
    assert mfdp.state == "deploying"

    mfdp.trigger(button_trigger)
    assert not mfdp.is_timer_running()
    assert mfdp.state == "deploy_cancelled"
    # let the event loop run any timers that are still (incorrectly) scheduled: the cancelled countdown must not
    # fire and roll us back
    mfdp.event_loop.run_until_complete(asyncio.sleep(0.01))
    assert "rollback_timeout_failure" not in mfdp.trigger_history
    assert mfdp.state == "deploy_cancelled"


def test_MarkForDeployProcess_timeout_rollback_countdown_only_shows_skip_button(
    mock_periodically_update_slack,
):
    mfdp = _make_timeout_mfdp({"auto_rollback_on_timeout": True})
    mfdp.state = "deploying"
    assert "skip_auto_rollback" not in mfdp.get_available_buttons()

    mfdp.trigger("deploy_timed_out")
    assert mfdp.get_available_buttons() == ["skip_auto_rollback"]


def test_MarkForDeployProcess_cancel_timed_out_deploy_only_cancels_timed_out_deploys(
    mock_periodically_update_slack,
):
    mfdp = _make_timeout_mfdp({"auto_rollback_on_timeout": True})
    mfdp.state = "deploying"

    # we're still waiting for the new version: there's nothing to cancel
    mfdp.cancel_timed_out_deploy()
    assert mfdp.state == "deploying"

    # we're counting down to roll back for another reason: the deploy hasn't timed out, so it must carry on
    mfdp.start_auto_rollback_countdown("rollback_slo_failure")
    mfdp.cancel_timed_out_deploy()
    assert mfdp.is_timer_running("rollback_slo_failure")
    assert mfdp.state == "deploying"

    # the deploy timed out and we're counting down to roll it back: calling that off ends the deploy
    mfdp.trigger("deploy_timed_out")
    mfdp.cancel_timed_out_deploy()
    assert not mfdp.is_timer_running("rollback_timeout_failure")
    assert mfdp.state == "deploy_cancelled"


def test_log_timeout_rollback():
    mfdp = _make_timeout_mfdp()

    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment._log_audit",
        autospec=True,
    ) as mock_log_audit:
        mfdp.log_timeout_rollback()

    mock_log_audit.assert_called_once()
    call_kwargs = mock_log_audit.call_args[1]
    assert call_kwargs["action"] == "rollback"
    assert (
        call_kwargs["action_details"]["rollback_type"]
        == RollbackTypes.AUTOMATIC_TIMEOUT_ROLLBACK.value
    )


def test_alertmanager_rollback_config_defaults(
    mock_periodically_update_slack,
):
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info={"pipeline": []},
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=False,
            block=False,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )

    assert mfdp.alertmanager_rollback_enabled is False


def test_alertmanager_rollback_config_from_system_config(
    mock_periodically_update_slack,
    mock_load_system_paasta_config,
):
    mock_config = utils.SystemPaastaConfig(
        utils.SystemPaastaConfigDict(
            {
                "enable_alertmanager_rollback": True,
                "alertmanager_poll_interval_s": 60,
            }
        ),
        "/mock/system/configs",
    )
    mock_load_system_paasta_config.return_value = mock_config

    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info={"pipeline": []},
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=False,
            block=False,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )

    assert mfdp.alertmanager_rollback_enabled is True
    assert mfdp.alertmanager_poll_interval_s == 60


def test_MarkForDeployProcess_alertmanager_alert_triggers_rollback(
    mock_periodically_update_slack,
):
    """When an alertmanager alert fires during deploying and alertmanager_rollback is enabled, the state
    machine transitions to rollback - even if (SLO-based) auto_rollback is disabled.

    NOTE: the test fires the trigger directly via simulate_alert (bypassing the real AlertManager watcher).
    """

    def simulate_alert(self, target_commit, target_image_version, rollback_type=None):
        if target_commit == "commit":
            self.trigger("alertmanager_started_failing")
        else:
            self.trigger("deploy_finished")

    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim",
        autospec=True,
        return_value=0,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment.rollback_deployment_shim",
        autospec=True,
        return_value=RollbackStatus.OK,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment.MarkForDeploymentProcess.do_wait_for_deployment",
        autospec=True,
        side_effect=simulate_alert,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment._log",
        autospec=True,
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info={
                "pipeline": [{"step": "deploy_group", "alertmanager_rollback": True}]
            },
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=False,
            block=True,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )

        # AlertManager-only deploys still wait before certifying so that alerts can be caught
        assert mfdp.get_auto_certify_delay() > 0
        mfdp.run_timeout = (
            1  # fail fast if the state machine gets stuck instead of hanging
        )
        assert mfdp.run() == 1
        assert mfdp.trigger_history == [
            "start_deploy",
            "mfd_succeeded",
            "alertmanager_started_failing",
            "rollback_alertmanager_failure",
            "mfd_succeeded",
            "deploy_finished",
            "auto_abandon",
        ]
        assert mfdp.rollback_type == RollbackTypes.AUTOMATIC_ALERTMANAGER_ROLLBACK


@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
def test_MarkForDeployProcess_auto_rollback_buttons_toggle_every_kind_of_rollback(
    mock_get_instance_configs,
    mock_alertmanager_watcher_threads,
):
    mfdp = WrappedMarkForDeploymentProcess(
        service="service",
        deploy_info={
            "auto_rollback_on_timeout": True,
            "pipeline": [
                {
                    "step": "deploy_group",
                    "enable_crashloop_auto_rollback": True,
                }
            ],
        },
        deploy_group="deploy_group",
        commit="commit",
        old_git_sha="old_git_sha",
        git_url="git_url",
        auto_rollback=True,
        block=True,
        soa_dir="soa_dir",
        timeout=3600,
        warn_pct=50,
        auto_certify_delay=None,
        auto_abandon_delay=600,
        auto_rollback_delay=30,
        authors=None,
    )
    mfdp.state = "deploying"
    mfdp.slo_watchers = [
        MagicMock(
            spec=SLOWatcher,
            failing=True,
            label="some_slo",
            bad_before_mark=False,
            bad_after_mark=True,
        )
    ]
    mfdp.alertmanager_url = "http://alertmanager"
    assert not mock_alertmanager_watcher_threads.called

    mfdp.trigger("slos_started_failing")
    assert mfdp.is_timer_running("rollback_slo_failure")

    mfdp.trigger("disable_auto_rollbacks_button_clicked")
    assert not mfdp.is_timer_running()
    assert not mfdp.any_auto_rollback_kind_enabled()
    # let the event loop run any timers that are still (incorrectly) scheduled: the cancelled countdown must not
    # fire and roll us back
    mfdp.event_loop.run_until_complete(asyncio.sleep(0.01))
    assert "rollback_slo_failure" not in mfdp.trigger_history
    assert mfdp.state == "deploying"
    # ...and even if something does trigger a rollback, we must not roll back once a human has disabled them
    mfdp.trigger("rollback_slo_failure")
    assert mfdp.state == "deploying"

    # enabling turns on both SLO-based and AlertManager-based rollbacks, even though
    # AlertManager-based rollbacks weren't configured - so the watcher is started on click
    # (crashloop-based and timeout-based rollbacks are configured, so they're turned back on too)
    mfdp.trigger("enable_auto_rollbacks_button_clicked")
    assert mfdp.auto_rollbacks_enabled()
    assert mfdp.alertmanager_rollbacks_enabled()
    assert mfdp.crashloop_rollbacks_enabled()
    assert mfdp.timeout_rollbacks_enabled()
    mock_alertmanager_watcher_threads.assert_called_once()

    # crashloop countdowns can be disabled too - even when nothing else is failing
    mfdp.slo_watchers[0].failing = False
    mfdp.on_crashloop_detected("cluster", "instance", True)
    assert mfdp.is_timer_running("rollback_crashloop_failure")
    assert "disable_auto_rollbacks" in mfdp.get_available_buttons()
    mfdp.trigger("disable_auto_rollbacks_button_clicked")
    assert not mfdp.is_timer_running()

    # the AlertManager watcher keeps running after disabling, so new alerts must not start a countdown
    mfdp.trigger("alertmanager_started_failing")
    assert not mfdp.is_timer_running()


@patch(
    "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
    autospec=True,
)
@patch("paasta_tools.cli.cmds.mark_for_deployment._log", autospec=True)
def test_MarkForDeployProcess_rollback_countdowns_and_auto_certify(
    mock_log,
    mock_get_instance_configs,
):
    mfdp = WrappedMarkForDeploymentProcess(
        service="service",
        deploy_info={"pipeline": []},
        deploy_group="deploy_group",
        commit="commit",
        old_git_sha="old_git_sha",
        git_url="git_url",
        auto_rollback=True,
        block=True,
        soa_dir="soa_dir",
        timeout=3600,
        warn_pct=50,
        auto_certify_delay=None,
        auto_abandon_delay=600,
        auto_rollback_delay=30,
        authors=None,
    )
    slo_watcher = MagicMock(
        spec=SLOWatcher,
        failing=False,
        label="some_slo",
        bad_before_mark=False,
        bad_after_mark=False,
    )
    mfdp.slo_watchers = [slo_watcher]
    mfdp.state = "deploying"
    mfdp.trigger("deploy_finished")
    assert mfdp.is_timer_running("auto_certify")

    # an SLO failing after we've started counting down to certify must stop us from certifying
    slo_watcher.failing = True
    mfdp.trigger("slos_started_failing")
    assert mfdp.is_timer_running("rollback_slo_failure")
    assert not mfdp.is_timer_running("auto_certify")
    mfdp.trigger("auto_certify")
    assert mfdp.state == "deployed"

    # a human telling us to go forward overrides the pending rollback - but the SLO is still failing, so we still
    # shouldn't certify
    mfdp.trigger("forward_button_clicked")
    assert not mfdp.is_auto_rollback_countdown_running()
    assert not mfdp.is_timer_running("auto_certify")

    # once the SLO recovers, there's nothing stopping us from certifying anymore
    slo_watcher.failing = False
    mfdp.trigger("slos_stopped_failing")
    assert mfdp.is_timer_running("auto_certify")
    mfdp.event_loop.run_until_complete(asyncio.sleep(0.01))
    assert mfdp.state == "complete"


def test_MarkForDeployProcess_alertmanager_dry_run_does_not_rollback(
    mock_periodically_update_slack,
):
    """When alertmanager_rollback_dry_run is enabled, alerts fire but don't trigger rollback."""

    def simulate_alert(self, target_commit, target_image_version, rollback_type=None):
        self.trigger("alertmanager_started_failing")
        self.trigger("deploy_finished")

    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim",
        autospec=True,
        return_value=0,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment.MarkForDeploymentProcess.do_wait_for_deployment",
        autospec=True,
        side_effect=simulate_alert,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment._log",
        autospec=True,
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info={
                "pipeline": [
                    {"step": "deploy_group", "alertmanager_rollback_dry_run": True}
                ]
            },
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=True,
            block=True,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=None,
        )

        mfdp.run_timeout = 1
        assert mfdp.run() == 0
        assert mfdp.trigger_history == [
            "start_deploy",
            "mfd_succeeded",
            "alertmanager_started_failing",
            "deploy_finished",
            "auto_certify",
        ]


def _make_instance_config(instance: str, registrations=None) -> MagicMock:
    cfg = MagicMock(spec=LongRunningServiceConfig)
    cfg.instance = instance
    cfg.get_registrations.return_value = registrations or [f"service.{instance}"]
    return cfg


def test_build_alertmanager_rollback_filters_empty():
    assert mark_for_deployment.build_alertmanager_rollback_filters(
        service="my_service",
        instance_configs_per_cluster={},
    ) == [
        [
            'paasta_rollback_metric="true"',
            'paasta_service="my_service"',
        ],
    ]


def test_build_alertmanager_rollback_filters_single_cluster_single_instance():
    assert mark_for_deployment.build_alertmanager_rollback_filters(
        service="my_service",
        instance_configs_per_cluster={
            "cluster-a": [_make_instance_config("web")],
        },
    ) == [
        [
            'paasta_rollback_metric="true"',
            'paasta_service="my_service"',
            'paasta_cluster=~"^(cluster-a)$"',
            'paasta_instance=~"^(web)$"',
        ],
    ]


def test_build_alertmanager_rollback_filters_multi_cluster_multi_instance(
    mock_load_system_paasta_config,
):
    mock_config = utils.SystemPaastaConfig(
        utils.SystemPaastaConfigDict(
            {
                "kube_clusters": {
                    "cluster-a": {"yelp_region": "uswest2-prod"},
                    "cluster-b": {"yelp_region": "useast1-prod"},
                },
            }
        ),
        "/mock/system/configs",
    )

    mock_load_system_paasta_config.return_value = mock_config

    assert mark_for_deployment.build_alertmanager_rollback_filters(
        service="my_service",
        instance_configs_per_cluster={
            "cluster-a": [_make_instance_config("web")],
            "cluster-b": [_make_instance_config("worker")],
        },
    ) == [
        [
            'paasta_rollback_metric="true"',
            'paasta_service="my_service"',
            'paasta_cluster=~"^(cluster-a|cluster-b)$"',
            'paasta_instance=~"^(web|worker)$"',
        ],
        [
            'paasta_rollback_metric="true"',
            'instance=~"^(useast1-prod.my_service.worker|uswest2-prod.my_service.web)($|[.].*)"',
        ],
    ]


def test_build_alertmanager_rollback_filters_empty_cluster_excluded():
    assert mark_for_deployment.build_alertmanager_rollback_filters(
        service="my_service",
        instance_configs_per_cluster={
            "cluster-a": [_make_instance_config("web")],
            "cluster-b": [],
        },
    ) == [
        [
            'paasta_rollback_metric="true"',
            'paasta_service="my_service"',
            'paasta_cluster=~"^(cluster-a)$"',
            'paasta_instance=~"^(web)$"',
        ],
    ]


def test_build_alertmanager_rollback_filters_duplicate_instances_deduplicated():
    assert mark_for_deployment.build_alertmanager_rollback_filters(
        service="my_service",
        instance_configs_per_cluster={
            "cluster-a": [_make_instance_config("web")],
            "cluster-b": [_make_instance_config("web")],
        },
    ) == [
        [
            'paasta_rollback_metric="true"',
            'paasta_service="my_service"',
            'paasta_cluster=~"^(cluster-a|cluster-b)$"',
            'paasta_instance=~"^(web)$"',
        ],
    ]


def test_default_error_alert_filter_skips_unknown_cluster(
    mock_load_system_paasta_config,
):
    mock_config = utils.SystemPaastaConfig(
        utils.SystemPaastaConfigDict(
            {
                "kube_clusters": {
                    "cluster-a": {"yelp_region": "uswest2-prod"},
                },
            }
        ),
        "/mock/system/configs",
    )
    mock_load_system_paasta_config.return_value = mock_config
    mock_load_system_paasta_config.return_value = mock_config

    result = mark_for_deployment._build_default_error_alert_filter(
        service="my_service",
        instance_configs_per_cluster={
            "cluster-a": [_make_instance_config("main")],
            "cluster-unknown": [_make_instance_config("canary")],
        },
    )
    assert result == [
        'paasta_rollback_metric="true"',
        'instance=~"^(uswest2-prod.my_service.main)($|[.].*)"',
    ]


def test_default_error_alert_filter_returns_empty_when_no_instances():
    assert (
        mark_for_deployment._build_default_error_alert_filter(
            service="my_service",
            instance_configs_per_cluster={},
        )
        == []
    )


def test_default_error_alert_filter_multiple_registrations(
    mock_load_system_paasta_config,
):
    mock_config = utils.SystemPaastaConfig(
        utils.SystemPaastaConfigDict(
            {
                "kube_clusters": {
                    "cluster-a": {"yelp_region": "uswest2-prod"},
                },
            }
        ),
        "/mock/system/configs",
    )

    mock_load_system_paasta_config.return_value = mock_config

    result = mark_for_deployment._build_default_error_alert_filter(
        service="my_service",
        instance_configs_per_cluster={
            "cluster-a": [
                _make_instance_config(
                    "main",
                    registrations=["my_service.main", "my_service.main_alt"],
                )
            ],
        },
    )
    assert result == [
        'paasta_rollback_metric="true"',
        'instance=~"^(uswest2-prod.my_service.main|uswest2-prod.my_service.main_alt)($|[.].*)"',
    ]


def test_build_deploy_slack_thread_record():
    record = mark_for_deployment.build_deploy_slack_thread_record(
        service="fake_service",
        deploy_group="prod.everything",
        commit="abc123",
        channel_id="C0123",
        channel_name="#fake-channel",
        thread_ts="1791500000.123456",
        authors=["alice", "bob"],
        jenkins_build_url="https://jenkins.example.com/job/1/",
        ttl_days=30,
        now_ms=1791500000123,
    )
    assert record == {
        "service_deploy_group": "fake_service#prod.everything",
        "created_at_ms": 1791500000123,
        "service": "fake_service",
        "deploy_group": "prod.everything",
        "channel": "C0123",
        "channel_name": "#fake-channel",
        "thread_ts": "1791500000.123456",
        "sha": "abc123",
        "initiator": "jenkins",
        "initiated_by": "https://jenkins.example.com/job/1/",
        "authors": ["alice", "bob"],
        "created_at": 1791500000,
        "expires_at": 1791500000 + 30 * 86400,
    }


def test_build_deploy_slack_thread_record_without_optional_fields():
    record = mark_for_deployment.build_deploy_slack_thread_record(
        service="fake_service",
        deploy_group="dev.everything",
        commit="abc123",
        channel_id="C0123",
        channel_name=None,
        thread_ts="1791500000.123456",
        authors=None,
        jenkins_build_url="https://jenkins.example.com/job/1/",
        ttl_days=7,
        now_ms=1791500000123,
    )
    assert record["expires_at"] == 1791500000 + 7 * 86400
    assert "channel_name" not in record
    assert "authors" not in record


def record_fake_deploy_slack_thread(config_dict: utils.SystemPaastaConfigDict) -> None:
    mark_for_deployment.record_deploy_slack_thread(
        system_paasta_config=utils.SystemPaastaConfig(config_dict, "/fake/dir"),
        service="fake_service",
        deploy_group="prod.everything",
        commit="abc123",
        channel_id="C0123",
        channel_name="#fake-channel",
        thread_ts="1791500000.123456",
        authors=["alice"],
    )


def test_record_deploy_slack_thread_writes_to_configured_table():
    with mock.patch.dict(os.environ, JENKINS_ENV, clear=True), mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.boto3.resource", autospec=True
    ) as mock_resource:
        record_fake_deploy_slack_thread(WRITER_CONFIG)

    assert mock_resource.call_args[0] == ("dynamodb",)
    assert mock_resource.call_args[1]["region_name"] == "us-west-2"
    mock_resource.return_value.Table.assert_called_once_with("deploy-slack-threads")
    mock_resource.return_value.Table.return_value.put_item.assert_called_once_with(
        Item=ANY,
        ConditionExpression="attribute_not_exists(service_deploy_group)",
    )


def test_record_deploy_slack_thread_env_var_overrides_table():
    with mock.patch.dict(
        os.environ,
        {
            **JENKINS_ENV,
            mark_for_deployment.SLACK_THREAD_TABLE_ENV_VAR: "deploy-slack-threads-test",
        },
        clear=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.boto3.resource", autospec=True
    ) as mock_resource:
        record_fake_deploy_slack_thread(WRITER_CONFIG)

    mock_resource.return_value.Table.assert_called_once_with(
        "deploy-slack-threads-test"
    )


def test_record_deploy_slack_thread_does_nothing_when_not_configured():
    with mock.patch.dict(os.environ, JENKINS_ENV, clear=True), mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.boto3.resource", autospec=True
    ) as mock_resource:
        record_fake_deploy_slack_thread({})

    mock_resource.assert_not_called()


def test_record_deploy_slack_thread_does_nothing_outside_jenkins():
    with mock.patch.dict(os.environ, {}, clear=True), mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.boto3.resource", autospec=True
    ) as mock_resource:
        record_fake_deploy_slack_thread(WRITER_CONFIG)

    mock_resource.assert_not_called()


@pytest.mark.parametrize(
    "error",
    [
        EndpointConnectionError(
            endpoint_url="https://dynamodb.us-west-2.amazonaws.com"
        ),
        Exception("boom"),
    ],
)
def test_record_deploy_slack_thread_swallows_errors(error):
    with mock.patch.dict(os.environ, JENKINS_ENV, clear=True), mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.boto3.resource", autospec=True
    ) as mock_resource, mock.patch.object(
        mark_for_deployment.log, "warning", autospec=True
    ) as mock_warning:
        mock_resource.return_value.Table.return_value.put_item.side_effect = error
        record_fake_deploy_slack_thread(WRITER_CONFIG)

    mock_warning.assert_called_once()


@pytest.mark.parametrize(
    "auto_rollback, alertmanager_auto_rollback_enabled, auto_rollback_delay, expected_result",
    [
        (True, False, None, 30),
        (False, True, None, 120),
        (True, False, 100, 100),
        (False, True, 100, 100),
    ],
)
def test_auto_rollback_delay_defaults(
    mock_load_system_paasta_config,
    auto_rollback,
    alertmanager_auto_rollback_enabled,
    auto_rollback_delay,
    expected_result,
):
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ):
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info={
                "pipeline": [
                    {
                        "step": "deploy_group",
                        "alertmanager_rollback": alertmanager_auto_rollback_enabled,
                    }
                ]
            },
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=auto_rollback,
            block=True,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=auto_rollback_delay,
            authors=None,
        )
    assert mfdp.alertmanager_rollback_enabled == alertmanager_auto_rollback_enabled
    assert mfdp.auto_rollback_delay == expected_result


def test_MarkForDeployProcess_records_slack_thread_once():
    with mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.record_deploy_slack_thread",
        autospec=True,
    ) as mock_record_deploy_slack_thread:
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            deploy_info=MagicMock(),
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=False,
            block=False,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=["fakeuser1"],
        )

    mock_record_deploy_slack_thread.assert_called_once_with(
        system_paasta_config=mark_for_deployment.load_system_paasta_config(),
        service="service",
        deploy_group="deploy_group",
        commit="commit",
        channel_id="FAKE CHANNEL ID",
        channel_name=mfdp.slack_channel,
        thread_ts=1234531337,
        authors=["fakeuser1"],
    )


class NoSlackMarkForDeploymentProcess(WrappedMarkForDeploymentProcess):
    def get_slack_client(self):
        return None


def test_MarkForDeployProcess_skips_recording_without_slack():
    with mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ), mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.record_deploy_slack_thread",
        autospec=True,
    ) as mock_record_deploy_slack_thread:
        NoSlackMarkForDeploymentProcess(
            service="service",
            deploy_info=MagicMock(),
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=False,
            block=False,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=["fakeuser1"],
        )

    mock_record_deploy_slack_thread.assert_not_called()


def test_MarkForDeployProcess_deploys_when_recording_fails():
    with mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ), mock.patch.dict(
        os.environ,
        {
            **JENKINS_ENV,
            mark_for_deployment.SLACK_THREAD_TABLE_ENV_VAR: "deploy-slack-threads",
        },
    ), mock.patch(
        "paasta_tools.cli.cmds.mark_for_deployment.boto3.resource", autospec=True
    ) as mock_resource:
        mock_put_item = mock_resource.return_value.Table.return_value.put_item
        mock_put_item.side_effect = Exception("boom")
        mfdp = WrappedMarkForDeploymentProcess(
            service="service",
            # a real channel name, so the record serializes and reaches put_item
            deploy_info={"slack_channels": ["#fake-channel"]},
            deploy_group="deploy_group",
            commit="commit",
            old_git_sha="old_git_sha",
            git_url="git_url",
            auto_rollback=False,
            block=False,
            soa_dir="soa_dir",
            timeout=3600,
            warn_pct=50,
            auto_certify_delay=None,
            auto_abandon_delay=600,
            auto_rollback_delay=30,
            authors=["fakeuser1"],
        )

    mock_put_item.assert_called_once()
    assert mfdp.state == "_begin"


@pytest.mark.parametrize(
    "value,expected",
    [
        ("prod.canary", ["prod.canary"]),
        ("prod.canary,prod.other", ["prod.canary", "prod.other"]),
        ("prod.canary, prod.other", ["prod.canary", "prod.other"]),
        ("prod.canary,,", ["prod.canary"]),
        (" , ", []),
        ("", []),
    ],
)
def test_parse_comma_separated_deploy_groups(value, expected):
    assert mark_for_deployment.parse_comma_separated_deploy_groups(value) == expected


def _deploy_refs(shas_by_group, image_versions_by_group=None):
    """git refs as list_remote_refs would return them, with one deploy tag per group (and the group's image version
    in the tag name, if it has one)."""
    image_versions_by_group = image_versions_by_group or {}
    return {
        f"refs/tags/paasta-{group}"
        + (
            f"+{image_versions_by_group[group]}"
            if group in image_versions_by_group
            else ""
        )
        + "-20240101T000000-deploy": sha
        for group, sha in shas_by_group.items()
    }


# every group the rollback tests mention, all still on the commit being rolled back
ALL_GROUPS_ON_BAD_COMMIT = _deploy_refs(
    {
        group: "bad_commit"
        for group in ("prod.canary", "prod.broken", "prod.other", "prod.non_canary")
    }
)


def _make_rollback_process(
    additional_rollback_groups, image_version=None, old_image_version=None
):
    return WrappedMarkForDeploymentProcess(
        service="service",
        deploy_info={"pipeline": [{"step": "prod.non_canary"}]},
        deploy_group="prod.non_canary",
        commit="bad_commit",
        old_git_sha="old_git_sha",
        git_url="git_url",
        auto_rollback=False,
        block=True,
        soa_dir="soa_dir",
        timeout=3600,
        warn_pct=50,
        auto_certify_delay=None,
        auto_abandon_delay=600,
        auto_rollback_delay=30,
        authors=None,
        additional_rollback_groups=additional_rollback_groups,
        image_version=image_version,
        old_image_version=old_image_version,
    )


def _run_start_rollback(
    additional_rollback_groups,
    refs=ALL_GROUPS_ON_BAD_COMMIT,
    refs_error=None,
    rollback_statuses=None,
    image_version=None,
):
    """Runs on_enter_start_rollback with git returning refs (or raising refs_error) and rollback_deployment
    returning each of rollback_statuses in turn (default: OK); returns what happened."""
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment.rollback_deployment_shim",
        autospec=True,
        return_value=RollbackStatus.OK,
        side_effect=rollback_statuses,
    ) as mock_rollback, patch(
        "paasta_tools.remote_git.list_remote_refs",
        autospec=True,
        return_value=refs,
        side_effect=refs_error,
    ) as mock_list_remote_refs, patch(
        "paasta_tools.cli.cmds.mark_for_deployment._log", autospec=True
    ):
        mfdp = _make_rollback_process(
            additional_rollback_groups, image_version=image_version
        )
        with patch.object(mfdp, "trigger", autospec=True) as mock_trigger, patch.object(
            mfdp, "update_slack_status", autospec=True
        ), patch.object(
            mfdp, "update_slack_thread", autospec=True
        ) as mock_thread, patch.object(
            mfdp, "cancel_auto_rollback_countdown", autospec=True
        ), patch.object(
            mfdp, "deploy_group_is_set_to_notify", autospec=True, return_value=False
        ):
            mfdp.on_enter_start_rollback()
    return mfdp, mock_rollback, mock_trigger, mock_thread, mock_list_remote_refs


@pytest.mark.parametrize(
    "additional_rollback_groups,expected_groups",
    [
        (None, ["prod.non_canary"]),
        ([], ["prod.non_canary"]),
        (["prod.canary"], ["prod.non_canary", "prod.canary"]),
        # the group being rolled back is never rolled back twice
        (["prod.canary", "prod.non_canary"], ["prod.non_canary", "prod.canary"]),
    ],
)
def test_MarkForDeployProcess_start_rollback_additional_rollback_groups(
    mock_periodically_update_slack, additional_rollback_groups, expected_groups
):
    _, mock_rollback, mock_trigger, _, _ = _run_start_rollback(
        additional_rollback_groups
    )

    assert [c.kwargs["deploy_group"] for c in mock_rollback.call_args_list] == (
        expected_groups
    )
    # every group is rolled back to the old version, from the bad one
    assert all(
        c.kwargs["version"].sha == "old_git_sha" for c in mock_rollback.call_args_list
    )
    assert all(
        c.kwargs["from_version"].sha == "bad_commit"
        for c in mock_rollback.call_args_list
    )
    mock_trigger.assert_called_once_with("mfd_succeeded")


def test_MarkForDeployProcess_start_rollback_previous_group_failure_only_warns(
    mock_periodically_update_slack,
):
    _, mock_rollback, mock_trigger, mock_thread, _ = _run_start_rollback(
        ["prod.canary"],
        rollback_statuses=[RollbackStatus.OK, RollbackStatus.FAILED_MARK],
    )

    assert mock_rollback.call_count == 2
    assert any(
        "Failed to roll back deploy group `prod.canary`" in c.args[0]
        for c in mock_thread.call_args_list
    )
    # the main group's rollback still succeeded
    mock_trigger.assert_called_once_with("mfd_succeeded")


def test_MarkForDeployProcess_start_rollback_main_group_tag_failure_still_rolls_back_prior_groups(
    mock_periodically_update_slack,
):
    _, mock_rollback, mock_trigger, mock_thread, _ = _run_start_rollback(
        ["prod.canary"],
        rollback_statuses=[RollbackStatus.FAILED_TAG, RollbackStatus.OK],
    )

    # the main group was marked back (only its tag failed), so the prior group is rolled back too
    assert [c.kwargs["deploy_group"] for c in mock_rollback.call_args_list] == [
        "prod.non_canary",
        "prod.canary",
    ]
    assert any(
        "Failed to create rollback tag for `bad_comm` on `prod.non_canary`" in c.args[0]
        for c in mock_thread.call_args_list
    )
    mock_trigger.assert_called_once_with("mfd_succeeded")


def test_MarkForDeployProcess_start_rollback_main_group_mark_failure_skips_prior_groups(
    mock_periodically_update_slack,
):
    _, mock_rollback, mock_trigger, _, _ = _run_start_rollback(
        ["prod.canary"],
        rollback_statuses=[RollbackStatus.FAILED_MARK],
    )

    # the main group is not rolled back, so we don't touch the prior groups
    assert mock_rollback.call_count == 1
    mock_trigger.assert_called_once_with("mfd_failed")


def test_MarkForDeployProcess_start_rollback_prior_group_tag_failure_only_warns(
    mock_periodically_update_slack,
):
    _, _, mock_trigger, mock_thread, _ = _run_start_rollback(
        ["prod.canary"],
        rollback_statuses=[RollbackStatus.OK, RollbackStatus.FAILED_TAG],
    )

    # the group was marked, so it still counts as rolled back
    assert any(
        "Additional deploy groups (`prod.canary`) were also rolled back" in c.args[0]
        for c in mock_thread.call_args_list
    )
    assert any(
        "Failed to create rollback tag for `bad_comm` on `prod.canary`" in c.args[0]
        for c in mock_thread.call_args_list
    )
    mock_trigger.assert_called_once_with("mfd_succeeded")


def test_MarkForDeployProcess_start_rollback_remembers_only_marked_prior_groups(
    mock_periodically_update_slack,
):
    _, _, _, mock_thread, _ = _run_start_rollback(
        ["prod.canary", "prod.broken", "prod.other"],
        rollback_statuses=[
            RollbackStatus.OK,
            RollbackStatus.OK,
            RollbackStatus.FAILED_MARK,
            RollbackStatus.OK,
        ],
    )

    # prod.broken failed to roll back, so it isn't reported as rolled back
    assert any(
        "Additional deploy groups (`prod.canary`, `prod.other`) "
        "were also rolled back - not waiting for them to deploy." in c.args[0]
        for c in mock_thread.call_args_list
    )


def test_MarkForDeployProcess_start_rollback_skips_prior_group_on_another_sha(
    mock_periodically_update_slack,
):
    refs = _deploy_refs({"prod.canary": "new_commit", "prod.other": "bad_commit"})

    mfdp, mock_rollback, mock_trigger, mock_thread, _ = _run_start_rollback(
        ["prod.canary", "prod.other"], refs=refs
    )

    assert [c.kwargs["deploy_group"] for c in mock_rollback.call_args_list] == [
        "prod.non_canary",
        "prod.other",
    ]
    assert any(
        "Additional deploy groups (`prod.other`) were also rolled back" in c.args[0]
        for c in mock_thread.call_args_list
    )
    assert any(
        "Not rolling back prior deploy group `prod.canary`: it is on new_comm, not `bad_comm`"
        in c.args[0]
        for c in mock_thread.call_args_list
    )
    mock_trigger.assert_called_once_with("mfd_succeeded")


def test_MarkForDeployProcess_start_rollback_skips_prior_group_without_deploy_tag(
    mock_periodically_update_slack,
):
    mfdp, mock_rollback, mock_trigger, mock_thread, _ = _run_start_rollback(
        ["prod.canary"], refs={}
    )

    assert [c.kwargs["deploy_group"] for c in mock_rollback.call_args_list] == [
        "prod.non_canary"
    ]
    assert not any(
        c.args[0].startswith("Rolled back") for c in mock_thread.call_args_list
    )
    assert any(
        "it is on no deployment" in c.args[0] for c in mock_thread.call_args_list
    )
    mock_trigger.assert_called_once_with("mfd_succeeded")


def test_MarkForDeployProcess_start_rollback_without_git_tags_only_rolls_back_main_group(
    mock_periodically_update_slack,
):
    mfdp, mock_rollback, mock_trigger, mock_thread, _ = _run_start_rollback(
        ["prod.canary", "prod.other"], refs_error=Exception("boom")
    )

    assert [c.kwargs["deploy_group"] for c in mock_rollback.call_args_list] == [
        "prod.non_canary"
    ]
    assert not any(
        c.args[0].startswith("Rolled back") for c in mock_thread.call_args_list
    )
    assert any(
        "Could not read the deploy tags (boom)" in c.args[0]
        for c in mock_thread.call_args_list
    )
    mock_trigger.assert_called_once_with("mfd_succeeded")


@pytest.mark.parametrize("additional_rollback_groups", [[], ["prod.non_canary"]])
def test_MarkForDeployProcess_start_rollback_does_not_read_git_tags_without_prior_groups(
    mock_periodically_update_slack, additional_rollback_groups
):
    _, mock_rollback, _, _, mock_list_remote_refs = _run_start_rollback(
        additional_rollback_groups, refs={}
    )

    mock_list_remote_refs.assert_not_called()
    assert [c.kwargs["deploy_group"] for c in mock_rollback.call_args_list] == [
        "prod.non_canary"
    ]


@fixture
def mock_get_instance_configs():
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ) as get_instance_configs:
        yield get_instance_configs


@fixture
def mock_mark_for_deployment():
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim",
        autospec=True,
        return_value=0,
    ) as mark_for_deployment:
        yield mark_for_deployment


@fixture
def mock_do_wait_for_deployment():
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.MarkForDeploymentProcess.do_wait_for_deployment",
        autospec=True,
    ) as do_wait_for_deployment:
        yield do_wait_for_deployment


def make_mfdp_for_alert_gate(
    block=True, alertmanager_rollback=True, preexisting_alerts=True
):
    mfdp = WrappedMarkForDeploymentProcess(
        service="service",
        deploy_info={
            "pipeline": [
                {"step": "deploy_group", "alertmanager_rollback": alertmanager_rollback}
            ]
        },
        deploy_group="deploy_group",
        commit="commit",
        old_git_sha="old_git_sha",
        git_url="git_url",
        auto_rollback=False,
        block=block,
        soa_dir="soa_dir",
        timeout=3600,
        warn_pct=50,
        auto_certify_delay=None,
        auto_abandon_delay=600,
        auto_rollback_delay=30,
        authors=None,
    )
    preexisting_alerts_checked = mock.create_autospec(threading.Event, instance=True)
    preexisting_alerts_checked.wait.return_value = True
    mfdp.alertmanager_watcher = mock.Mock(
        spec=AlertManagerWatcher,
        preexisting_alerts_checked=preexisting_alerts_checked,
        has_preexisting_alerts=preexisting_alerts,
        active_alerts=set(),
        preexisting_alert_names={"OldAlert"} if preexisting_alerts else set(),
    )
    return mfdp


@pytest.mark.parametrize(
    "block,alertmanager_rollback,expected",
    [
        # --wait-for-deployment and alertmanager rollbacks are both on
        (True, True, True),
        # Nobody is watching to click proceed without --wait-for-deployment
        (False, True, False),
        # Alertmanager rollbacks are off
        (True, False, False),
        # Neither is on
        (False, False, False),
    ],
)
def test_alert_gate_enabled(
    block,
    alertmanager_rollback,
    expected,
    mock_periodically_update_slack,
    mock_get_instance_configs,
):
    mfdp = make_mfdp_for_alert_gate(
        block=block, alertmanager_rollback=alertmanager_rollback
    )

    assert mfdp.preexisting_alert_gate_enabled() is expected
    assert (
        AWAITING_PREEXISTING_ALERTS_TO_CLEAR_STATE in mfdp.machine.states
    ) is expected


def test_alert_gate_holds_deploy_until_proceed_is_clicked(
    mock_periodically_update_slack,
    mock_get_instance_configs,
    mock_mark_for_deployment,
    mock_do_wait_for_deployment,
):
    mfdp = make_mfdp_for_alert_gate()

    mfdp.event_loop.run_until_complete(mfdp.preflight_checks())

    assert mfdp.state == AWAITING_PREEXISTING_ALERTS_TO_CLEAR_STATE
    assert "proceed" in mfdp.get_available_buttons()

    mfdp.trigger("proceed_button_clicked")

    assert mfdp.state_history == [
        AWAITING_PREEXISTING_ALERTS_TO_CLEAR_STATE,
        "start_deploy",
        "deploying",
    ]


def test_alert_gate_releases_when_alerts_clear(
    mock_periodically_update_slack,
    mock_get_instance_configs,
    mock_mark_for_deployment,
    mock_do_wait_for_deployment,
):
    mfdp = make_mfdp_for_alert_gate()
    mfdp.event_loop.run_until_complete(mfdp.preflight_checks())

    mfdp.preexisting_alerts_cleared_callback()

    assert mfdp.state == "deploying"


def test_alert_gate_does_not_hold_deploy_without_preexisting_alerts(
    mock_periodically_update_slack, mock_get_instance_configs
):
    mfdp = make_mfdp_for_alert_gate(preexisting_alerts=False)

    mfdp.event_loop.run_until_complete(mfdp.preflight_checks())

    assert mfdp.state == "_begin"


@fixture
def mock_start_slo_watcher_threads():
    with patch.object(
        WrappedMarkForDeploymentProcess, "start_slo_watcher_threads"
    ) as start_slo_watcher_threads:
        yield start_slo_watcher_threads


def test_slo_watchers_start_at_init_without_the_alert_gate(
    mock_periodically_update_slack,
    mock_get_instance_configs,
    mock_start_slo_watcher_threads,
):
    make_mfdp_for_alert_gate(block=False)

    mock_start_slo_watcher_threads.assert_called_once_with("service", "soa_dir")


def test_slo_watchers_do_not_start_while_held_at_the_alert_gate(
    mock_periodically_update_slack,
    mock_get_instance_configs,
    mock_start_slo_watcher_threads,
):
    mfdp = make_mfdp_for_alert_gate()

    mfdp.event_loop.run_until_complete(mfdp.preflight_checks())

    assert mfdp.state == AWAITING_PREEXISTING_ALERTS_TO_CLEAR_STATE
    mock_start_slo_watcher_threads.assert_not_called()


@pytest.mark.parametrize(
    "release", ["proceed_button_clicked", "preexisting_alerts_cleared"]
)
def test_slo_watchers_start_once_the_alert_gate_is_released(
    release,
    mock_periodically_update_slack,
    mock_get_instance_configs,
    mock_mark_for_deployment,
    mock_do_wait_for_deployment,
    mock_start_slo_watcher_threads,
):
    mfdp = make_mfdp_for_alert_gate()
    mfdp.event_loop.run_until_complete(mfdp.preflight_checks())

    mfdp.trigger(release)

    mock_start_slo_watcher_threads.assert_called_once_with("service", "soa_dir")


def test_slo_watchers_start_when_there_are_no_preexisting_alerts(
    mock_periodically_update_slack,
    mock_get_instance_configs,
    mock_mark_for_deployment,
    mock_do_wait_for_deployment,
    mock_start_slo_watcher_threads,
):
    mfdp = make_mfdp_for_alert_gate(preexisting_alerts=False)
    mfdp.event_loop.run_until_complete(mfdp.preflight_checks())
    mock_start_slo_watcher_threads.assert_not_called()

    mfdp.trigger("start_deploy")

    mock_start_slo_watcher_threads.assert_called_once_with("service", "soa_dir")


def test_slo_watchers_never_start_if_the_alert_gate_times_out(
    mock_periodically_update_slack,
    mock_get_instance_configs,
    mock_start_slo_watcher_threads,
):
    mfdp = make_mfdp_for_alert_gate()
    mfdp.event_loop.run_until_complete(mfdp.preflight_checks())

    mfdp.trigger("preexisting_alert_gate_timed_out")

    assert mfdp.state == "deploy_cancelled"
    mock_start_slo_watcher_threads.assert_not_called()


def test_new_alert_at_alert_gate_does_not_start_a_rollback_countdown(
    mock_periodically_update_slack, mock_get_instance_configs
):
    mfdp = make_mfdp_for_alert_gate()
    mfdp.event_loop.run_until_complete(mfdp.preflight_checks())

    # Nothing has been deployed yet, so there's nothing to roll back
    mfdp.trigger("alertmanager_started_failing")

    assert mfdp.state == AWAITING_PREEXISTING_ALERTS_TO_CLEAR_STATE
    assert not mfdp.is_auto_rollback_countdown_running()


def test_get_button_text_proceed(
    mock_periodically_update_slack, mock_get_instance_configs
):
    mfdp = make_mfdp_for_alert_gate()

    assert mfdp.get_button_text("proceed", is_active=False).endswith("anyway :warning:")


def make_dm_process(authors):
    """A stand-in for MarkForDeploymentProcess; the DM text is a mock."""
    fake = MagicMock()
    fake.authors = authors
    return fake


def test_dm_authors_about_rollback_dms_each_author():
    fake = make_dm_process(authors=["bravo", "alpha"])

    mark_for_deployment.MarkForDeploymentProcess.alert_authors_about_rollback(fake)

    text = fake.get_rollback_dm_text.return_value
    assert fake.send_dm.call_args_list == [call("alpha", text), call("bravo", text)]


def test_dm_authors_about_rollback_dms_duplicate_authors_once():
    fake = make_dm_process(authors=["alpha", "alpha"])

    mark_for_deployment.MarkForDeploymentProcess.alert_authors_about_rollback(fake)

    fake.send_dm.assert_called_once_with(
        "alpha", fake.get_rollback_dm_text.return_value
    )


@pytest.mark.parametrize("authors", [None, []])
def test_dm_authors_about_rollback_without_authors_dms_nobody(authors):
    fake = make_dm_process(authors=authors)

    mark_for_deployment.MarkForDeploymentProcess.alert_authors_about_rollback(fake)

    fake.send_dm.assert_not_called()


def test_dm_authors_about_rollback_never_raises():
    fake = make_dm_process(authors=["alpha"])
    fake.send_dm.side_effect = Exception("boom")

    mark_for_deployment.MarkForDeploymentProcess.alert_authors_about_rollback(fake)


def make_rollback_text_process(link):
    fake = MagicMock()
    fake.service = "service"
    fake.deploy_group = "prod.non_canary"
    fake.deployment_version = DeploymentVersion(sha="a" * 40, image_version=None)
    fake.old_deployment_version = DeploymentVersion(sha="b" * 40, image_version=None)
    fake.get_thread_link.return_value = link
    return fake


def test_get_rollback_dm_text():
    fake = make_rollback_text_process(link="https://slack/thread")

    text = mark_for_deployment.MarkForDeploymentProcess.get_rollback_dm_text(fake)

    assert "bbbbbbbb" in text
    assert "aaaaaaaa" in text
    assert "https://slack/thread" in text


def test_get_rollback_dm_text_omits_thread_link_when_there_is_none():
    fake = make_rollback_text_process(link=None)

    text = mark_for_deployment.MarkForDeploymentProcess.get_rollback_dm_text(fake)

    assert "http" not in text


def test_on_enter_rolled_back_does_not_dm_authors():
    fake = MagicMock()
    fake.service = "service"
    fake.deploy_group = "prod.non_canary"
    fake.old_deployment_version = DeploymentVersion(sha="b" * 40, image_version=None)
    fake.auto_abandon_delay = 600

    with patch("paasta_tools.cli.cmds.mark_for_deployment._log", autospec=True):
        mark_for_deployment.MarkForDeploymentProcess.on_enter_rolled_back(fake)

    fake.alert_authors_about_rollback.assert_not_called()
    # the rollback's later steps still happen
    fake.start_timer.assert_called_once_with(600, "auto_abandon", "abandon")


def _run_start_deploy_after_rollback(
    rolled_back_groups,
    refs=None,
    refs_error=None,
    mark_return_codes=None,
    old_image_version=None,
):
    """Runs on_enter_start_deploy (what Roll Forward does) on a process that had rolled back rolled_back_groups;
    returns what happened."""
    with patch(
        "paasta_tools.cli.cmds.mark_for_deployment.get_instance_configs_for_service_in_deploy_group_all_clusters",
        autospec=True,
    ), patch(
        "paasta_tools.cli.cmds.mark_for_deployment.mark_for_deployment_shim",
        autospec=True,
        return_value=0,
        side_effect=mark_return_codes,
    ) as mock_mark, patch(
        "paasta_tools.remote_git.list_remote_refs",
        autospec=True,
        return_value=refs or {},
        side_effect=refs_error,
    ) as mock_list_remote_refs, patch(
        "paasta_tools.cli.cmds.mark_for_deployment._log", autospec=True
    ):
        mfdp = _make_rollback_process(None, old_image_version=old_image_version)
        mfdp.rolled_back_groups = list(rolled_back_groups)
        with patch.object(mfdp, "trigger", autospec=True) as mock_trigger, patch.object(
            mfdp, "update_slack_status", autospec=True
        ), patch.object(
            mfdp, "update_slack_thread", autospec=True
        ) as mock_thread, patch.object(
            mfdp, "deploy_group_is_set_to_notify", autospec=True, return_value=False
        ):
            mfdp.on_enter_start_deploy()
    return mfdp, mock_mark, mock_trigger, mock_thread, mock_list_remote_refs


def test_MarkForDeployProcess_start_rollback_remembers_rolled_back_groups(
    mock_periodically_update_slack,
):
    mfdp, _, _, _, _ = _run_start_rollback(["prod.canary"])

    assert mfdp.rolled_back_groups == ["prod.canary"]


def test_MarkForDeployProcess_roll_forward_marks_rolled_back_groups(
    mock_periodically_update_slack,
):
    mfdp, mock_mark, mock_trigger, _, _ = _run_start_deploy_after_rollback(
        ["prod.canary", "prod.other"],
        refs=_deploy_refs({"prod.canary": "old_git_sha", "prod.other": "old_git_sha"}),
    )

    # the group rolling forward first, then each prior group, all for the new commit
    assert [c.kwargs["deploy_group"] for c in mock_mark.call_args_list] == [
        "prod.non_canary",
        "prod.canary",
        "prod.other",
    ]
    assert all(c.kwargs["commit"] == "bad_commit" for c in mock_mark.call_args_list)
    assert mfdp.rolled_back_groups == []
    mock_trigger.assert_called_once_with("mfd_succeeded")


def test_MarkForDeployProcess_roll_forward_skips_group_moved_since_rollback(
    mock_periodically_update_slack,
):
    _, mock_mark, mock_trigger, mock_thread, _ = _run_start_deploy_after_rollback(
        ["prod.canary"],
        refs=_deploy_refs({"prod.canary": "some_other_sha"}),
    )

    # only the group rolling forward was marked
    assert [c.kwargs["deploy_group"] for c in mock_mark.call_args_list] == [
        "prod.non_canary"
    ]
    assert any(
        "Not rolling forward prior deploy group `prod.canary`: it is on some_oth, "
        "not `old_git_`" in c.args[0]
        for c in mock_thread.call_args_list
    )
    mock_trigger.assert_called_once_with("mfd_succeeded")


def test_MarkForDeployProcess_roll_forward_unreadable_tags_skips_prior_groups(
    mock_periodically_update_slack,
):
    mfdp, mock_mark, mock_trigger, mock_thread, _ = _run_start_deploy_after_rollback(
        ["prod.canary"], refs_error=Exception("boom")
    )

    assert [c.kwargs["deploy_group"] for c in mock_mark.call_args_list] == [
        "prod.non_canary"
    ]
    assert any(
        "Could not read the deploy tags (boom)" in c.args[0]
        for c in mock_thread.call_args_list
    )
    assert mfdp.rolled_back_groups == []
    mock_trigger.assert_called_once_with("mfd_succeeded")


def test_MarkForDeployProcess_roll_forward_prior_group_failure_only_warns(
    mock_periodically_update_slack,
):
    _, _, mock_trigger, mock_thread, _ = _run_start_deploy_after_rollback(
        ["prod.canary"],
        refs=_deploy_refs({"prod.canary": "old_git_sha"}),
        mark_return_codes=[0, 1],
    )

    assert any(
        "Failed to roll forward prior deploy group `prod.canary`" in c.args[0]
        for c in mock_thread.call_args_list
    )
    # the main group's deploy still went ahead
    mock_trigger.assert_called_once_with("mfd_succeeded")


def test_MarkForDeployProcess_deploy_without_rollback_does_not_read_git_tags(
    mock_periodically_update_slack,
):
    _, mock_mark, _, _, mock_list_remote_refs = _run_start_deploy_after_rollback([])

    assert mock_mark.call_count == 1
    mock_list_remote_refs.assert_not_called()


def test_MarkForDeployProcess_start_rollback_skips_prior_group_on_another_image(
    mock_periodically_update_slack,
):
    # same sha as the one we're rolling back, but a different image than ours
    _, mock_rollback, mock_trigger, mock_thread, _ = _run_start_rollback(
        ["prod.canary"],
        refs=_deploy_refs(
            {"prod.canary": "bad_commit", "prod.non_canary": "bad_commit"},
            {"prod.canary": "other_image"},
        ),
        image_version="our_image",
    )

    assert [c.kwargs["deploy_group"] for c in mock_rollback.call_args_list] == [
        "prod.non_canary"
    ]
    assert any(
        "Not rolling back prior deploy group `prod.canary`: it is on "
        "DeploymentVersion(sha=bad_comm, image_version=other_image), not "
        "`DeploymentVersion(sha=bad_comm, image_version=our_image)`" in c.args[0]
        for c in mock_thread.call_args_list
    )
    mock_trigger.assert_called_once_with("mfd_succeeded")


def test_MarkForDeployProcess_start_rollback_rolls_back_prior_group_on_our_image(
    mock_periodically_update_slack,
):
    mfdp, mock_rollback, _, _, _ = _run_start_rollback(
        ["prod.canary"],
        refs=_deploy_refs(
            {"prod.canary": "bad_commit", "prod.non_canary": "bad_commit"},
            {"prod.canary": "our_image"},
        ),
        image_version="our_image",
    )

    assert [c.kwargs["deploy_group"] for c in mock_rollback.call_args_list] == [
        "prod.non_canary",
        "prod.canary",
    ]
    assert mfdp.rolled_back_groups == ["prod.canary"]


def test_MarkForDeployProcess_roll_forward_skips_group_on_another_image(
    mock_periodically_update_slack,
):
    # same sha as the one we rolled the group back to, but a different image than the one we rolled back to
    _, mock_mark, mock_trigger, mock_thread, _ = _run_start_deploy_after_rollback(
        ["prod.canary"],
        refs=_deploy_refs({"prod.canary": "old_git_sha"}, {"prod.canary": "new_image"}),
        old_image_version="old_image",
    )

    assert [c.kwargs["deploy_group"] for c in mock_mark.call_args_list] == [
        "prod.non_canary"
    ]
    assert any(
        "Not rolling forward prior deploy group `prod.canary`: it is on "
        "DeploymentVersion(sha=old_git_, image_version=new_image), not "
        "`DeploymentVersion(sha=old_git_, image_version=old_image)`" in c.args[0]
        for c in mock_thread.call_args_list
    )
    mock_trigger.assert_called_once_with("mfd_succeeded")


def test_MarkForDeployProcess_roll_forward_marks_group_on_the_image_we_rolled_back_to(
    mock_periodically_update_slack,
):
    _, mock_mark, _, _, _ = _run_start_deploy_after_rollback(
        ["prod.canary"],
        refs=_deploy_refs({"prod.canary": "old_git_sha"}, {"prod.canary": "old_image"}),
        old_image_version="old_image",
    )

    assert [c.kwargs["deploy_group"] for c in mock_mark.call_args_list] == [
        "prod.non_canary",
        "prod.canary",
    ]
