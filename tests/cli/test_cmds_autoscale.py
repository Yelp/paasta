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

from paasta_tools.cli.cli import parse_args
from paasta_tools.cli.cmds.autoscale import paasta_autoscale
from paasta_tools.eks_tools import EksDeploymentConfig
from paasta_tools.kubernetes_tools import KubernetesDeploymentConfig


@mock.patch("paasta_tools.cli.cmds.autoscale.figure_out_service_name", autospec=True)
@mock.patch(
    "paasta_tools.cli.cmds.autoscale.client.get_paasta_oapi_client", autospec=True
)
@mock.patch("paasta_tools.cli.cmds.autoscale._log_audit", autospec=True)
@pytest.mark.parametrize(
    "instance_type_class",
    (
        EksDeploymentConfig,
        KubernetesDeploymentConfig,
    ),
)
@pytest.mark.parametrize(
    "options,should_warn",
    [
        (["--set", "14"], True),
        ([], False),
        (["--set-min", "2", "--for", "1h"], False),
        (["--set-max", "8", "--for", "1h"], False),
    ],
)
def test_paasta_autoscale(
    mock__log_audit,
    mock_get_paasta_oapi_client,
    mock_figure_out_service_name,
    instance_type_class,
    options,
    should_warn,
    capsys,
):
    service = "fake_service"
    instance = "fake_instance"
    cluster = "fake_cluster"

    mock_figure_out_service_name.return_value = service
    mock_api = mock.Mock()
    mock_get_paasta_oapi_client.return_value = mock.Mock(autoscaler=mock_api)

    args, _ = parse_args(
        ["autoscale", "-s", service, "-i", instance, "-c", cluster, *options]
    )

    count = mock.Mock(desired_instances=14)
    mock_api.get_autoscaler_count.return_value = (count, 200, None)
    mock_api.update_autoscaler_count.return_value = (count, 202, None)
    mock_api.set_autoscaling_override.return_value = (
        mock.Mock(expire_after=1800000000),
        200,
        None,
    )
    mock__log_audit.return_value = None

    with mock.patch(
        "paasta_tools.cli.cmds.autoscale.get_instance_configs_for_service",
        return_value=iter([mock.Mock(__class__=instance_type_class)]),
        autospec=True,
    ):
        assert paasta_autoscale(args) == 0
    captured = capsys.readouterr()
    if should_warn:
        mock_api.update_autoscaler_count.assert_called_once()
        assert captured.out == "Desired instances: 14\n"
        assert "The HPA may override" in captured.err
        assert "--set-min or --set-max with --for" in captured.err
    else:
        mock_api.update_autoscaler_count.assert_not_called()
        assert "The HPA may override" not in captured.err


@mock.patch("paasta_tools.cli.cmds.autoscale.figure_out_service_name", autospec=True)
@mock.patch(
    "paasta_tools.cli.cmds.autoscale.client.get_paasta_oapi_client", autospec=True
)
@mock.patch("paasta_tools.cli.cmds.autoscale._log_audit", autospec=True)
def test_paasta_autoscale_no_config(
    mock__log_audit,
    mock_get_paasta_oapi_client,
    mock_figure_out_service_name,
):
    service = "fake_service"
    instance = "fake_instance"
    cluster = "fake_cluster"

    mock_figure_out_service_name.return_value = service
    mock_api = mock.Mock()
    mock_get_paasta_oapi_client.return_value = mock.Mock(autoscaler=mock_api)

    args = mock.MagicMock()
    args.service = service
    args.clusters = cluster
    args.instances = instance
    args.set = 14

    with mock.patch(
        "paasta_tools.cli.cmds.autoscale.get_instance_configs_for_service",
        return_value=iter(()),
        autospec=True,
    ):
        assert paasta_autoscale(args) == 1
