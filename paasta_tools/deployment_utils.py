#!/usr/bin/env python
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
import enum
import os
import socket
import time
from typing import Any
from typing import Dict

from service_configuration_lib import read_deploy

from paasta_tools import remote_git
from paasta_tools.utils import DEFAULT_SOA_CONFIGS_GIT_URL
from paasta_tools.utils import DEFAULT_SOA_DIR
from paasta_tools.utils import DeploymentVersion
from paasta_tools.utils import InstanceConfig
from paasta_tools.utils import NoDeploymentsAvailable
from paasta_tools.utils import SystemPaastaConfig
from paasta_tools.utils import _log
from paasta_tools.utils import _log_audit
from paasta_tools.utils import format_tag
from paasta_tools.utils import get_git_url
from paasta_tools.utils import get_latest_deployment_tag
from paasta_tools.utils import get_paasta_tag_from_deploy_group
from paasta_tools.utils import get_username
from paasta_tools.utils import load_system_paasta_config
from paasta_tools.utils import load_v2_deployments_json


class RollbackStatus(enum.IntFlag):
    """Return code for composite rollback operation. Treat as bitwise flags."""

    OK = 0
    FAILED_MARK = enum.auto()
    FAILED_TAG = enum.auto()


def get_currently_deployed_sha(
    service: str,
    deploy_group: str,
    soa_dir: str = DEFAULT_SOA_DIR,
) -> str | None:
    """Tries to determine the currently deployed sha for a service and deploy_group,
    returns None if there isn't one ready yet"""
    try:
        deployments = load_v2_deployments_json(service=service, soa_dir=soa_dir)
        return deployments.get_git_sha_for_deploy_group(deploy_group=deploy_group)
    except NoDeploymentsAvailable:
        return None


def get_currently_deployed_version(
    service: str,
    deploy_group: str,
    soa_dir: str = DEFAULT_SOA_DIR,
) -> DeploymentVersion | None:
    """Tries to determine the currently deployed version for a service and deploy_group,
    returns None if there isn't one ready yet"""
    try:
        deployments = load_v2_deployments_json(service=service, soa_dir=soa_dir)
        return deployments.get_deployment_version_for_deploy_group(
            deploy_group=deploy_group
        )
    except NoDeploymentsAvailable:
        return None


def get_deploy_info(service: str, soa_dir: str) -> Dict[str, Any]:
    file_path = os.path.join(soa_dir, service, "deploy.yaml")
    return read_deploy(file_path)


def trigger_deploys(
    service: str,
    system_config: SystemPaastaConfig | None = None,
) -> None:
    """Connects to the deploymentsd watcher on sysgit, which is an extremely simple
    service that listens for a service string and then generates a service deployment"""
    logline = f"Notifying soa-configs primary to generate a deployment for {service}"
    _log(service=service, line=logline, component="deploy", level="event")
    if not system_config:
        system_config = load_system_paasta_config()
    server = system_config.get_git_repo_config("yelpsoa-configs").get(
        "deploy_server",
        DEFAULT_SOA_CONFIGS_GIT_URL,
    )
    client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        client.connect((server, 5049))
        client.send(f"{service}\n".encode("utf-8"))
    finally:
        client.close()


def mark_for_deployment(
    git_url: str,
    deploy_group: str,
    service: str,
    commit: str,
    image_version: str | None = None,
) -> int:
    """Mark a docker image for deployment"""
    tag = get_paasta_tag_from_deploy_group(
        identifier=deploy_group, desired_state="deploy", image_version=image_version
    )
    remote_tag = format_tag(tag)
    ref_mutator = remote_git.make_force_push_mutate_refs_func(
        targets=[remote_tag], sha=commit
    )

    deployment_version = DeploymentVersion(commit, image_version)
    max_attempts = 3
    for attempt in range(1, max_attempts + 1):
        try:
            remote_git.create_remote_refs(
                git_url=git_url, ref_mutator=ref_mutator, force=True
            )
            if "yelpcorp.com" in git_url:
                trigger_deploys(service)
        except Exception as e:
            logline = f"Failed to mark {deployment_version} for deployment in deploy group {deploy_group}! (attempt \
                        {attempt}/{max_attempts}, error: {e}) \n Have you pushed your commit?"
            _log(service=service, line=logline, component="deploy", level="event")
            time.sleep(5 * attempt)
        else:
            logline = f"Marked {deployment_version} for deployment in deploy group {deploy_group}"
            _log(service=service, line=logline, component="deploy", level="event")
            audit_action_details = {
                "deploy_group": deploy_group,
                "commit": commit,
                "image_version": image_version,
            }
            _log_audit(
                action="mark-for-deployment",
                action_details=audit_action_details,
                service=service,
            )
            return 0
    return 1


def rollback_deployment(
    git_url: str,
    deploy_group: str,
    service: str,
    version: DeploymentVersion,
    from_version: DeploymentVersion,
) -> RollbackStatus:
    returncode = mark_for_deployment(
        git_url=git_url,
        service=service,
        deploy_group=deploy_group,
        commit=version.sha,
        image_version=version.image_version,
    )
    returncode = min(1, returncode)
    if version != from_version and returncode == 0:
        tag_returncode = remote_git.create_rollback_tag(
            git_url=git_url,
            deploy_group=deploy_group,
            bad_sha=from_version.sha,
            image_version=from_version.image_version,
        )
        returncode = min(1, tag_returncode) << 1
    return RollbackStatus(returncode)


def _format_tag(branch: str, force_bounce: str, desired_state: str) -> str:
    return format_tag(f"paasta-{branch}-{force_bounce}-{desired_state}")


def _make_mutate_refs_func(
    service_config: InstanceConfig,
    force_bounce: str,
    desired_state: str,
) -> remote_git.RefMutator:
    """Create a function that will inform send_pack that we want to create tags
    corresponding to the set of branches passed, with the given force_bounce
    and desired_state parameters. These tags will point at the current tip of
    the branch they associate with.

    dulwich's send_pack wants a function that takes a dictionary of ref name
    to sha and returns a modified version of that dictionary. send_pack will
    then diff what is returned versus what was passed in, and inform the remote
    git repo of our desires."""

    def mutate_refs(refs: remote_git.RefCollection) -> remote_git.RefCollection:
        deploy_group = service_config.get_deploy_group()
        (_, head_sha, _) = get_latest_deployment_tag(
            {k.decode(): v.decode() for k, v in refs.items()}, deploy_group
        )
        refs[
            _format_tag(
                service_config.get_branch(), force_bounce, desired_state
            ).encode()
        ] = head_sha.encode()
        return refs

    return mutate_refs


def _log_event(
    service_config: InstanceConfig,
    desired_state: str,
    user: str | None = None,
) -> None:
    user = user or get_username()
    host = socket.getfqdn()
    line = "Issued request to change state of {} (an instance of {}) to '{}' by {}@{}".format(
        service_config.get_instance(),
        service_config.get_service(),
        desired_state,
        user,
        host,
    )
    _log(
        service=service_config.get_service(),
        level="event",
        cluster=service_config.get_cluster(),
        instance=service_config.get_instance(),
        component="deploy",
        line=line,
    )
    _log_audit(
        action=desired_state,
        service=service_config.get_service(),
        cluster=service_config.get_cluster(),
        instance=service_config.get_instance(),
    )


def issue_state_change_for_service(
    service_config: InstanceConfig,
    force_bounce: str,
    desired_state: str,
) -> None:
    ref_mutator = _make_mutate_refs_func(
        service_config=service_config,
        force_bounce=force_bounce,
        desired_state=desired_state,
    )
    git_url = get_git_url(service_config.get_service())
    remote_git.create_remote_refs(git_url, ref_mutator)
    if "yelpcorp.com" in git_url:
        trigger_deploys(service_config.get_service())
    _log_event(service_config=service_config, desired_state=desired_state)
