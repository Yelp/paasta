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
"""Contains methods used by the paasta client to mark a docker image for
deployment to a cluster.instance.
"""

import argparse
import asyncio
import concurrent
import datetime
import functools
import getpass
import logging
import math
import os
import socket
import sys
import time
import traceback
from enum import Enum
from threading import Thread
from typing import Any
from typing import Callable
from typing import Collection
from typing import Dict
from typing import Iterator
from typing import List
from typing import Mapping
from typing import NamedTuple
from typing import Optional
from typing import Set
from typing import Tuple
from typing import TypedDict

import boto3
import humanize
import progressbar
from botocore.config import Config
from slackclient import SlackClient
from sticht import state_machine
from sticht.rollbacks.base import AWAITING_PREEXISTING_ALERTS_TO_CLEAR_STATE
from sticht.rollbacks.base import RollbackSlackDeploymentProcess

from paasta_tools import remote_git
from paasta_tools.api import client
from paasta_tools.async_utils import to_blocking
from paasta_tools.cassandracluster_tools import CassandraClusterDeploymentConfig
from paasta_tools.cassandraclustereks_tools import CassandraClusterEksDeploymentConfig
from paasta_tools.cli.cmds.push_to_registry import is_docker_image_already_in_registry
from paasta_tools.cli.cmds.status import get_main_container
from paasta_tools.cli.cmds.status import get_version_table_entry
from paasta_tools.cli.cmds.status import recent_container_restart
from paasta_tools.cli.utils import get_jenkins_build_output_url
from paasta_tools.cli.utils import lazy_choices_completer
from paasta_tools.cli.utils import list_deploy_groups
from paasta_tools.cli.utils import mark_for_deployment_shim
from paasta_tools.cli.utils import rollback_deployment_shim
from paasta_tools.cli.utils import validate_git_sha
from paasta_tools.cli.utils import validate_given_deploy_groups
from paasta_tools.cli.utils import validate_service_name
from paasta_tools.cli.utils import validate_short_git_sha
from paasta_tools.deployment_utils import RollbackStatus
from paasta_tools.deployment_utils import get_currently_deployed_sha
from paasta_tools.deployment_utils import get_currently_deployed_version
from paasta_tools.deployment_utils import get_deploy_info
from paasta_tools.eks_tools import EksDeploymentConfig
from paasta_tools.kubernetes_tools import KubernetesDeploymentConfig
from paasta_tools.long_running_service_tools import LongRunningServiceConfig
from paasta_tools.metrics import metrics_lib
from paasta_tools.paasta_service_config_loader import PaastaServiceConfigLoader
from paasta_tools.paastaapi.models import InstanceStatusKubernetesV2
from paasta_tools.paastaapi.models import KubernetesPodV2
from paasta_tools.slack import get_slack_client
from paasta_tools.utils import DEFAULT_SOA_DIR
from paasta_tools.utils import DeploymentVersion
from paasta_tools.utils import PaastaColors
from paasta_tools.utils import RollbackTypes
from paasta_tools.utils import SystemPaastaConfig
from paasta_tools.utils import TimeoutError
from paasta_tools.utils import _log
from paasta_tools.utils import _log_audit
from paasta_tools.utils import get_git_url
from paasta_tools.utils import get_latest_deployment_tag
from paasta_tools.utils import get_rollback_tags_for_sha
from paasta_tools.utils import get_username
from paasta_tools.utils import ldap_user_search
from paasta_tools.utils import list_services
from paasta_tools.utils import load_system_paasta_config


class DeployOutcome(Enum):
    SUCCESS = "success"
    TIMEOUT = "timeout"
    CANCELLED = "cancelled"


DEFAULT_DEPLOYMENT_TIMEOUT = 3 * 3600  # seconds
DEFAULT_WARN_PERCENT = 17  # ~30min for default timeout
DEFAULT_AUTO_CERTIFY_DELAY = 600  # seconds
MIN_AUTO_ROLLBACK_DELAY = 30  # seconds
DEFAULT_SLO_AUTO_ROLLBACK_DELAY = 30  # seconds
DEFAULT_ALERTMANAGER_AUTO_ROLLBACK_DELAY = 120  # seconds
DEFAULT_SLACK_CHANNEL = "#deploy"


class RollbackCountdownReason(NamedTuple):
    """Why a rollback countdown was started, shown in its messages so that overlapping countdowns can be told apart."""

    # used as "will automatically roll back in N seconds ... because <reason>"
    reason: str
    # used as "countdown to automatically roll back cancelled (<cancelled_reason>)"
    cancelled_reason: str


SLO_ROLLBACK_COUNTDOWN_REASON = RollbackCountdownReason(
    reason="an SLO is failing",
    cancelled_reason="an SLO was failing",
)
ALERTMANAGER_ROLLBACK_COUNTDOWN_REASON = RollbackCountdownReason(
    reason="an AlertManager alert is firing",
    cancelled_reason="an AlertManager alert was firing",
)
CRASHLOOP_ROLLBACK_COUNTDOWN_REASON = RollbackCountdownReason(
    reason="replicas are crashlooping",
    cancelled_reason="replicas were crashlooping",
)
TIMEOUT_ROLLBACK_COUNTDOWN_REASON = RollbackCountdownReason(
    reason="the deploy timed out",
    cancelled_reason="the deploy had timed out",
)
DEFAULT_STUCK_BOUNCE_RUNBOOK = "y/stuckbounce"
# Lets a manual run target another table (e.g. a test table) without changing system config
SLACK_THREAD_TABLE_ENV_VAR = "PAASTA_DEPLOY_SLACK_THREADS_TABLE"
DEFAULT_SLACK_THREAD_TTL_DAYS = 30


log = logging.getLogger(__name__)


def parse_comma_separated_deploy_groups(value: str) -> List[str]:
    return [
        deploy_group.strip()
        for deploy_group in value.split(",")
        if deploy_group.strip()
    ]


def add_subparser(subparsers: argparse._SubParsersAction) -> None:
    list_parser = subparsers.add_parser(
        "mark-for-deployment",
        help="Mark a docker image for deployment in git",
        description=(
            "'paasta mark-for-deployment' uses Git as the control-plane, to "
            "signal to other PaaSTA components that a particular docker image "
            "is ready to be deployed."
        ),
        epilog=(
            "Note: Access and credentials to the Git repo of a service are required "
            "for this command to work."
        ),
    )
    list_parser.add_argument(
        "-u",
        "--git-url",
        help=(
            "Git url for service -- where magic mark-for-deployment tags are pushed. "
            "Defaults to the normal git URL for the service."
        ),
        default=None,
    )
    list_parser.add_argument(
        "-c",
        "-k",
        "--commit",
        help="Git sha to mark for deployment",
        required=True,
        type=validate_short_git_sha,
    )
    list_parser.add_argument(
        "-i",
        "--image-version",
        help="Extra version metadata to mark for deployment",
        required=False,
        default=None,
    )
    arg_deploy_group = list_parser.add_argument(
        "-l",
        "--deploy-group",
        "--clusterinstance",
        help="Mark the service ready for deployment in this deploy group (e.g. "
        "cluster1.canary, cluster2.main). --clusterinstance is deprecated and "
        "should be replaced with --deploy-group",
        required=True,
    )
    arg_deploy_group.completer = lazy_choices_completer(list_deploy_groups)  # type: ignore
    arg_service = list_parser.add_argument(
        "-s",
        "--service",
        help="Name of the service which you wish to mark for deployment. Leading "
        '"services-" will be stripped.',
        required=True,
        # strip any potential trailing / for folks tab-completing directories
        type=lambda x: x.rstrip("/"),
    )
    arg_service.completer = lazy_choices_completer(list_services)  # type: ignore
    list_parser.add_argument(
        "--verify-image-exists",
        help="Check the docker registry and verify the image has been pushed",
        dest="verify_image",
        action="store_true",
        default=False,
    )
    list_parser.add_argument(
        "--wait-for-deployment",
        help="Set to poll paasta and wait for the deployment to finish, "
        "the default strategy is to mark for deployment and exit straightaway",
        dest="block",
        action="store_true",
        default=False,
    )
    list_parser.add_argument(
        "-t",
        "--timeout",
        dest="timeout",
        type=int,
        default=DEFAULT_DEPLOYMENT_TIMEOUT,
        help=(
            "Time in seconds to wait for paasta to deploy the service. "
            "If the timeout is exceeded we return 1. "
            "Default is %(default)s seconds."
        ),
    )
    list_parser.add_argument(
        "-w",
        "--warn",
        dest="warn",
        type=int,
        default=DEFAULT_WARN_PERCENT,
        help=(
            "Percent of timeout to warn at if the deployment hasn't finished. "
            "For example, --warn=75 will warn at 75%% of the timeout. "
            "Defaults to %(default)s."
        ),
    )
    list_parser.add_argument(
        "--auto-rollback",
        help="Automatically roll back to the previously deployed sha if the deployment "
        "times out or is canceled (ctrl-c). Only applicable with --wait-for-deployment. "
        "Defaults to false.",
        dest="auto_rollback",
        action="store_true",
        default=False,
    )
    list_parser.add_argument(
        "--additional-rollback-groups",
        help="Comma-separated list of deploy groups to also roll back, to the same previous "
        "version, if an auto-rollback happens for --deploy-group (e.g., the groups that were "
        "already deployed earlier in this pipeline). Only list the groups you want rolled back "
        "together with --deploy-group. Defaults to none.",
        dest="additional_rollback_groups",
        type=parse_comma_separated_deploy_groups,
        default=[],
    )
    list_parser.add_argument(
        "-d",
        "--soa-dir",
        dest="soa_dir",
        metavar="SOA_DIR",
        default=DEFAULT_SOA_DIR,
        help="define a different soa config directory",
    )
    list_parser.add_argument(
        "-v",
        "--verbose",
        action="count",
        dest="verbose",
        default=0,
        help="Print out more output.",
    )
    list_parser.add_argument(
        "--auto-certify-delay",
        dest="auto_certify_delay",
        type=int,
        default=None,  # the logic for this is complicated. See MarkForDeploymentProcess.get_auto_certify_delay.
        help="After a deploy finishes, wait this many seconds before automatically certifying."
        f"Default {DEFAULT_AUTO_CERTIFY_DELAY} when --auto-rollback is enabled",
    )
    list_parser.add_argument(
        "--auto-abandon-delay",
        dest="auto_abandon_delay",
        type=int,
        default=600,
        help="After a rollback finishes, wait this many seconds before automatically abandoning.",
    )

    def _min_auto_rollback_delay(value: str) -> int:
        int_value = int(value)
        if int_value < MIN_AUTO_ROLLBACK_DELAY:
            raise argparse.ArgumentTypeError(
                f"auto-rollback-delay must be at least {MIN_AUTO_ROLLBACK_DELAY} seconds"
            )
        return int_value

    list_parser.add_argument(
        "--auto-rollback-delay",
        dest="auto_rollback_delay",
        type=_min_auto_rollback_delay,
        default=None,  # this default is set later depending on which type of rollback is enabled. See MarkForDeploymentProcess.__init__.
        help="After noticing an SLO failure, wait this many seconds before automatically rolling back.",
    )
    list_parser.add_argument(
        "--author",
        dest="authors",
        default=None,
        action="append",
        help="Additional author(s) of the deploy, who will be pinged in Slack",
    )
    list_parser.add_argument(
        "--polling-interval",
        dest="polling_interval",
        type=float,
        default=None,
        help="How long to wait between each time we check to see if an instance is done deploying.",
    )
    list_parser.add_argument(
        "--diagnosis-interval",
        dest="diagnosis_interval",
        type=float,
        default=None,
        help="How long to wait between diagnoses of why the bounce isn't done.",
    )
    list_parser.add_argument(
        "--time-before-first-diagnosis",
        dest="time_before_first_diagnosis",
        type=float,
        default=None,
        help="Wait this long before trying to diagnose why the bounce isn't done.",
    )

    list_parser.set_defaults(command=paasta_mark_for_deployment)


def can_user_deploy_service(deploy_info: Dict[str, Any], service: str) -> bool:
    deploy_username = get_username()

    # Tronjobs can run paasta stop/start/restart
    ssh_client_env = os.environ.get("SSH_CLIENT")
    if ssh_client_env and deploy_username == "batch":
        ssh_client = ssh_client_env.split()[0]
        hostname = socket.gethostbyaddr(ssh_client)[0]

        if "tron" in hostname:
            return True

    system_paasta_config = load_system_paasta_config()
    allowed_groups = (
        deploy_info["allowed_push_groups"]
        if deploy_info.get("allowed_push_groups") is not None
        else system_paasta_config.get_default_push_groups()
    )
    if allowed_groups is not None:
        search_base = system_paasta_config.get_ldap_search_base()
        search_ou = system_paasta_config.get_ldap_search_ou()
        host = system_paasta_config.get_ldap_host()
        ldap_username = system_paasta_config.get_ldap_reader_username()
        ldap_password = system_paasta_config.get_ldap_reader_password()
        if not any(
            [
                deploy_username
                in ldap_user_search(
                    group, search_base, search_ou, host, ldap_username, ldap_password
                )
                for group in allowed_groups
            ]
        ):
            logline = f"current user is not authorized to perform this action (should be in one of {allowed_groups})"
            _log(service=service, line=logline, component="deploy", level="event")
            print(logline, file=sys.stderr)
            return False
    return True


def _build_default_error_alert_filter(
    service: str,
    instance_configs_per_cluster: Dict[str, List[LongRunningServiceConfig]],
) -> List[str]:
    """Build a filter for Default PaaSTA Error Alerts.

    These alerts use a composite `instance` label: {region}.{service}.{server_namespace}
    (with an optional .{endpoint} suffix for per-endpoint alerts).
    NOTE: server_namespace above is the same as the PaaSTA mesh registration
    """
    system_paasta_config = load_system_paasta_config()
    kube_clusters = system_paasta_config.get_kube_clusters()
    autorollback_prometheus_shard_region_overrides = (
        system_paasta_config.get_autorollback_prometheus_shard_region_overrides()
    )

    alertmanager_instances: Set[str] = set()
    for cluster, configs in instance_configs_per_cluster.items():
        cluster_info = kube_clusters.get(cluster)
        if not cluster_info:
            log.warning(
                f"Cluster {cluster} not found in kube_clusters config; "
                "skipping default error alert filter for this cluster"
            )
            continue
        region = cluster_info.get("yelp_region")
        if not region:
            log.warning(
                f"Cluster {cluster} has no yelp_region in kube_clusters config; "
                "skipping default error alert filter for this cluster"
            )
            continue
        region = autorollback_prometheus_shard_region_overrides.get(region, region)
        for config in configs:
            # we could also use get_nerve_namespace(), but that doesn't support
            # instances with multiple registrations
            # ...which are a lot more common than you'd think :p
            for registration in config.get_registrations():
                namespace = registration.split(".")[1]
                alertmanager_instances.add(f"{region}.{service}.{namespace}")

    if not alertmanager_instances:
        return []

    instance_regex = "|".join(sorted(alertmanager_instances))
    return [
        'paasta_rollback_metric="true"',
        # NOTE: the group after instance_regex is for capturing per-endpoint alerts
        f'instance=~"^({instance_regex})($|[.].*)"',
    ]


def build_alertmanager_rollback_filters(
    service: str,
    instance_configs_per_cluster: Dict[str, List[LongRunningServiceConfig]],
) -> List[List[str]]:
    custom_alert_filter: List[str] = [
        'paasta_rollback_metric="true"',
        f'paasta_service="{service}"',
    ]

    # alertmanager doesn't care about the ordering, but it does make tests slightly easier to write :p
    clusters = sorted(
        cluster
        for cluster, instances in instance_configs_per_cluster.items()
        if instances
    )
    instances = set()
    for configs in instance_configs_per_cluster.values():
        for config in configs:
            instances.add(config.instance)

    if clusters:
        custom_alert_filter.append(f'paasta_cluster=~"^({"|".join(clusters)})$"')

    if instances:
        custom_alert_filter.append(
            f'paasta_instance=~"^({"|".join(sorted(instances))})$"'
        )

    default_error_alert_filter = _build_default_error_alert_filter(
        service=service,
        instance_configs_per_cluster=instance_configs_per_cluster,
    )

    filters = [custom_alert_filter]
    if default_error_alert_filter:
        filters.append(default_error_alert_filter)

    return filters


def report_waiting_aborted(service: str, deploy_group: str) -> None:
    print(
        PaastaColors.red(
            "Waiting for deployment aborted."
            " PaaSTA will continue trying to deploy this code."
        )
    )
    print("If you wish to see the status, run:")
    print()
    print(f"    paasta status -s {service} -l {deploy_group} -v")
    print()


def get_authors_to_be_notified(
    git_url: str, from_sha: str, to_sha: str, authors: Optional[Collection[str]]
) -> str:
    if from_sha is None:
        return ""

    if authors:
        authors_to_notify = authors
    elif "git.yelpcorp.com" in git_url:
        ret, git_authors = remote_git.get_authors(
            git_url=git_url, from_sha=from_sha, to_sha=to_sha
        )
        if ret == 0:
            authors_to_notify = git_authors.split()
        else:
            return f"(Could not get authors: {git_authors})"
    else:
        # We have no way of getting authors on the fly if the repository is not on gitolite
        return ""

    slacky_authors = ", ".join({f"<@{a}>" for a in authors_to_notify})
    log.debug(f"Authors: {slacky_authors}")
    return f"^ {slacky_authors}"


def deploy_group_is_set_to_notify(
    deploy_info: Dict[str, Any], deploy_group: str, notify_type: str
) -> bool:
    for step in deploy_info.get("pipeline", []):
        if step.get("step", "") == deploy_group:
            # Use the specific notify_type if available else use slack_notify
            return step.get(notify_type, step.get("slack_notify", False))
    return False


class DeploySlackThreadRecord(TypedDict, total=False):
    """A record of a deploy's Slack thread, so other tools can reply in it."""

    # hash key: "<service>#<deploy_group>"; all records for a service and deploy group
    service_deploy_group: str
    # range key: epoch milliseconds when the record was written, so newest sorts last
    created_at_ms: int
    service: str
    deploy_group: str
    # Slack channel ID (e.g. C0123), which Slack API calls need along with thread_ts
    channel: str
    # the configured channel name (e.g. #my-service-deploys), for readability
    channel_name: str
    # ts of the deploy's top-level Slack message, i.e. the thread to reply in
    thread_ts: str
    # the commit being deployed, so readers can match a record to a deploy
    sha: str
    # what ran mark-for-deployment; always "jenkins" for now, as only Jenkins runs are recorded
    initiator: str
    # the Jenkins build URL
    initiated_by: str
    # the --author values: authors of the commits being deployed
    authors: List[str]
    # epoch seconds when the record was written
    created_at: int
    # epoch seconds after which DynamoDB deletes the record (the table's TTL attribute)
    expires_at: int


def build_deploy_slack_thread_record(
    service: str,
    deploy_group: str,
    commit: str,
    channel_id: str,
    channel_name: Optional[str],
    thread_ts: str,
    authors: Optional[Collection[str]],
    jenkins_build_url: str,
    ttl_days: int,
    now_ms: int,
) -> DeploySlackThreadRecord:
    created_at = now_ms // 1000
    record: DeploySlackThreadRecord = {
        "service_deploy_group": f"{service}#{deploy_group}",
        "created_at_ms": now_ms,
        "service": service,
        "deploy_group": deploy_group,
        "channel": channel_id,
        "thread_ts": str(thread_ts),
        "sha": commit,
        "initiator": "jenkins",
        "initiated_by": jenkins_build_url,
        "created_at": created_at,
        "expires_at": created_at + ttl_days * 24 * 60 * 60,
    }
    if channel_name:
        record["channel_name"] = channel_name
    if authors:
        record["authors"] = list(authors)
    return record


def record_deploy_slack_thread(
    system_paasta_config: SystemPaastaConfig,
    service: str,
    deploy_group: str,
    commit: str,
    channel_id: str,
    channel_name: Optional[str],
    thread_ts: str,
    authors: Optional[Collection[str]] = None,
) -> None:
    """Best-effort write of a record of the deploy's Slack thread to DynamoDB.

    Never raises: any failure is logged and swallowed, so it can't affect a deploy.
    """
    try:
        config = system_paasta_config.get_slack_thread_writer_config()
        table_name = os.environ.get(SLACK_THREAD_TABLE_ENV_VAR) or config.get(
            "table_name"
        )
        if not table_name:
            return
        # Only Jenkins runs are recorded: only Jenkins roles can write to the table, so
        # a devbox run would just log an access error. Readers want the latest
        # Jenkins-initiated thread anyway.
        jenkins_build_url = os.environ.get("BUILD_URL")
        if not jenkins_build_url:
            return

        record = build_deploy_slack_thread_record(
            service=service,
            deploy_group=deploy_group,
            commit=commit,
            channel_id=channel_id,
            channel_name=channel_name,
            thread_ts=thread_ts,
            authors=authors,
            jenkins_build_url=jenkins_build_url,
            ttl_days=config.get("ttl_days", DEFAULT_SLACK_THREAD_TTL_DAYS),
            now_ms=int(time.time() * 1000),
        )
        table = boto3.resource(
            "dynamodb",
            region_name=config.get("region"),
            # keep this fast: a slow or unreachable DynamoDB must not hold up a deploy
            config=Config(
                connect_timeout=2,
                read_timeout=2,
                retries={"max_attempts": 2, "mode": "standard"},
            ),
        ).Table(table_name)
        table.put_item(
            Item=record,
            ConditionExpression="attribute_not_exists(service_deploy_group)",
        )
    except Exception:
        log.warning(
            "Failed to record the deploy Slack thread; continuing with the deploy",
            exc_info=True,
        )


def paasta_mark_for_deployment(args: argparse.Namespace) -> int:
    """Wrapping mark_for_deployment"""
    if args.verbose:
        log.setLevel(level=logging.DEBUG)
    else:
        log.setLevel(level=logging.INFO)

    service = args.service
    if service and service.startswith("services-"):
        service = service.split("services-", 1)[1]
    validate_service_name(service, soa_dir=args.soa_dir)

    deploy_group = args.deploy_group
    in_use_deploy_groups = list_deploy_groups(service=service, soa_dir=args.soa_dir)
    _, invalid_deploy_groups = validate_given_deploy_groups(
        in_use_deploy_groups, [deploy_group]
    )

    if len(invalid_deploy_groups) == 1:
        print(
            PaastaColors.red(
                "ERROR: These deploy groups are not currently used anywhere: %s.\n"
                % (",").join(invalid_deploy_groups)
            )
        )
        print(
            PaastaColors.red(
                "This isn't technically wrong because you can mark-for-deployment before deploying there"
            )
        )
        print(
            PaastaColors.red(
                "but this is probably a typo. Did you mean one of these in-use deploy groups?:"
            )
        )
        print(PaastaColors.red("   %s" % (",").join(in_use_deploy_groups)))
        print()
        print(PaastaColors.red("Continuing regardless..."))

    if args.git_url is None:
        args.git_url = get_git_url(service=service, soa_dir=args.soa_dir)

    # NOTE: this should happen before any calls to functions that write git tags
    deploy_info = get_deploy_info(service=service, soa_dir=args.soa_dir)
    if not can_user_deploy_service(deploy_info, service):
        sys.exit(1)

    commit = validate_git_sha(sha=args.commit, git_url=args.git_url)
    deployment_version = DeploymentVersion(commit, args.image_version)

    old_deployment_version = get_currently_deployed_version(
        service=service, deploy_group=deploy_group, soa_dir=args.soa_dir
    )
    if deployment_version == old_deployment_version:
        print(f"Warning: {deploy_group} already set to {deployment_version}")
        if not args.block:
            ret = mark_for_deployment(
                service=service,
                deploy_group=deploy_group,
                commit=commit,
                git_url=args.git_url,
                image_version=args.image_version,
            )
            if ret != 0:
                print("Failed to write deploy tag", file=sys.stderr)
                return ret
            return 0
        print(
            "Waiting for instances to be healthy (--wait-for-deployment/wait_for_deployment: true is set)."
        )

    if args.verify_image:
        if not is_docker_image_already_in_registry(
            service, args.soa_dir, commit, deployment_version.image_version
        ):
            raise ValueError(
                f"Failed to find image in the registry for the following version {deployment_version}"
            )

    try:
        # XXX: manual m-f-d is pretty rare so this should be fine
        # ...but we might need to detect manual m-f-d in the future
        # and ask for explicit confirmation (note: "manual" is important
        # here - we don't want to break the Jenkins case :p)
        refs = remote_git.list_remote_refs(args.git_url)
        rollback_tags = get_rollback_tags_for_sha(refs, deploy_group, commit)
        if rollback_tags:
            print(
                PaastaColors.yellow(
                    f"WARNING: Commit {commit} was previously rolled back for {deploy_group}."
                )
            )
            for _, tstamp in rollback_tags:
                print(PaastaColors.yellow(f"  Rolled back at: {tstamp}"))
            print(
                PaastaColors.red(
                    "This commit may cause the same issues that triggered the original rollback. "
                    "Proceed with caution!"
                )
            )
    except remote_git.LSRemoteException:
        log.debug("Could not check for rollback tags; skipping warning", exc_info=True)

    metrics_factory: Callable[[str], metrics_lib.BaseMetrics] = metrics_lib.NoMetrics
    # only time if wait for deployment and we are actually deploying a new image
    if args.block and deployment_version != old_deployment_version:
        metrics_factory = metrics_lib.get_metrics_interface
    metrics = metrics_factory("paasta.mark_for_deployment")
    deploy_timer = metrics.create_timer(
        name="deploy_duration",
        default_dimensions=dict(
            paasta_service=service,
            deploy_group=deploy_group,
            old_version=str(old_deployment_version),
            new_version=str(deployment_version),
            deploy_timeout=args.timeout,
            # atm, we'll only ever actually emit this with a
            # value of True, but this might change in the
            # future as we update how paasta handles
            # "redeploying" to an unhealthy deploy group
            # with --wait-for-deployment
            # (or even just to start getting metrics for the
            # non-wait-for-deployment case :p)
            wait_for_deployment=args.block,
        ),
    )

    # meteorite deploy timers can be used as context managers; however, they
    # won't emit if the context is exited with an exception, so we need to use
    # a try/finally.
    deploy_timer.start()
    ret = 1  # assume exc, since if success will be set to 0 anyway
    try:
        deploy_process = MarkForDeploymentProcess(
            service=service,
            deploy_info=deploy_info,
            deploy_group=deploy_group,
            commit=commit,
            old_git_sha=old_deployment_version.sha if old_deployment_version else None,
            git_url=args.git_url,
            auto_rollback=args.auto_rollback,
            additional_rollback_groups=args.additional_rollback_groups,
            block=args.block,
            soa_dir=args.soa_dir,
            timeout=args.timeout,
            warn_pct=args.warn,
            auto_certify_delay=args.auto_certify_delay,
            auto_abandon_delay=args.auto_abandon_delay,
            auto_rollback_delay=args.auto_rollback_delay,
            image_version=deployment_version.image_version,
            old_image_version=old_deployment_version.image_version
            if old_deployment_version
            else None,
            authors=args.authors,
            polling_interval=args.polling_interval,
            diagnosis_interval=args.diagnosis_interval,
            time_before_first_diagnosis=args.time_before_first_diagnosis,
            metrics_interface=metrics,
        )
        ret = deploy_process.run()
        return ret
    finally:
        deploy_timer.stop(
            tmp_dimensions={
                "exit_status": ret,
            }
        )


class Progress:
    waiting_on: Mapping[str, Collection[str]]
    percent: float

    def __init__(
        self, percent: float = 0, waiting_on: Mapping[str, Collection[str]] = None
    ) -> None:
        self.percent = percent
        self.waiting_on = waiting_on

    def human_readable(self, summary: bool) -> str:
        if self.percent != 0 and self.percent != 100 and not summary:
            s = f"{round(self.percent)}% (Waiting on {self.human_waiting_on()})"
        else:
            s = f"{round(self.percent)}%"
        return s

    def human_waiting_on(self) -> str:
        if self.waiting_on is None:
            return "N/A"
        things = []
        for cluster, instances in self.waiting_on.items():
            num_instances = len(instances)
            if num_instances == 0:
                continue
            elif num_instances == 1:
                (one_instance,) = instances
                things.append(f"`{cluster}`: `{one_instance}`")
            else:
                things.append(f"`{cluster}`: {len(instances)} instances")
        return ", ".join(things)


class MarkForDeploymentProcess(RollbackSlackDeploymentProcess):
    rollback_states = ["start_rollback", "rolling_back", "rolled_back"]
    rollforward_states = ["start_deploy", "deploying", "deployed"]
    default_slack_channel = DEFAULT_SLACK_CHANNEL

    paasta_status_reminder_handle: asyncio.TimerHandle

    def __init__(
        self,
        service: str,
        deploy_info: Dict,
        deploy_group: str,
        commit: str,
        old_git_sha: str,
        git_url: str,
        auto_rollback: bool,
        block: bool,
        soa_dir: str,
        timeout: float,
        warn_pct: float,
        auto_certify_delay: float,
        auto_abandon_delay: float,
        auto_rollback_delay: float,
        image_version: Optional[str] = None,
        old_image_version: Optional[str] = None,
        additional_rollback_groups: Optional[List[str]] = None,
        authors: Optional[List[str]] = None,
        polling_interval: float = None,
        diagnosis_interval: float = None,
        time_before_first_diagnosis: float = None,
        metrics_interface: metrics_lib.BaseMetrics = metrics_lib.NoMetrics(
            "paasta.mark_for_deployment"
        ),
    ) -> None:
        # our own deploy group is always rolled back, so it never needs rolling back again as a prior group
        self.additional_rollback_groups: List[str] = [
            group for group in additional_rollback_groups or [] if group != deploy_group
        ]
        # prior deploy groups that were rolled back are rolled forward to new version
        self.rolled_back_groups: List[str] = []
        self.service = service
        self.deploy_info = deploy_info
        self.deploy_group = deploy_group
        self.commit = commit
        self.old_git_sha = old_git_sha
        self.image_version = image_version
        self.old_image_version = old_image_version
        self.deployment_version = DeploymentVersion(commit, image_version)
        self.old_deployment_version = DeploymentVersion(old_git_sha, old_image_version)
        self.git_url = git_url
        # NOTE: marking the version that is already deployed also skips the preexisting alert gate. We may want to revisit this later.
        rollback_is_possible = (
            old_git_sha is not None
            and self.deployment_version != self.old_deployment_version
        )
        # NOTE: auto_rollback only controls SLO-based auto-rollbacks - AlertManager-based
        # auto-rollbacks are controlled independently (see alertmanager_rollback_enabled below)
        self.auto_rollback = auto_rollback and rollback_is_possible
        self.block = block
        self.soa_dir = soa_dir
        self.timeout = timeout
        self.warn_pct = warn_pct
        self.mark_for_deployment_return_code = -1
        self.auto_certify_delay = auto_certify_delay
        self.auto_abandon_delay = auto_abandon_delay
        self.authors = authors
        self.polling_interval = polling_interval
        self.diagnosis_interval = diagnosis_interval
        self.time_before_first_diagnosis = time_before_first_diagnosis
        self.metrics_interface = metrics_interface
        self.rollback_type: Optional[RollbackTypes] = None
        self.instance_configs_per_cluster: Dict[
            str, List[LongRunningServiceConfig]
        ] = get_instance_configs_for_service_in_deploy_group_all_clusters(
            service, deploy_group, soa_dir
        )

        system_paasta_config = load_system_paasta_config()
        # whether crashloop-based auto-rollbacks are configured for this step. This never changes during the deploy:
        # the Slack buttons toggle crashloop_auto_rollback_enabled instead, which "Enable auto rollbacks" resets to this
        self.crashloop_auto_rollback_available: bool = (
            self._get_deploy_group_config(
                "enable_crashloop_auto_rollback",
                system_paasta_config.get_enable_crashloop_auto_rollback(),
            )
            # without this, a crashloop would start a countdown to a rollback that can't happen
            and rollback_is_possible
        )
        self.crashloop_auto_rollback_enabled = self.crashloop_auto_rollback_available
        self.min_restarts_for_crashloop_rollback = self._get_deploy_group_config(
            "min_restarts_for_crashloop_rollback",
            system_paasta_config.get_min_restarts_for_crashloop_rollback(),
        )
        self.crashloop_rollback_percentage_threshold = self._get_deploy_group_config(
            "crashloop_rollback_percentage_threshold",
            system_paasta_config.get_crashloop_rollback_percentage_threshold(),
        )
        # whether timeout-based auto-rollbacks are configured for this service (unlike crashloop auto-rollbacks, this
        # is a top-level deploy.yaml setting rather than a per-step one). Like crashloop_auto_rollback_available,
        # this never changes during the deploy: the Slack buttons toggle timeout_auto_rollback_enabled instead
        self.timeout_auto_rollback_available: bool = (
            self.deploy_info.get(
                "auto_rollback_on_timeout",
                system_paasta_config.get_auto_rollback_on_timeout(),
            )
            # without this, a timeout would start a countdown to a rollback that can't happen
            and rollback_is_possible
        )
        self.timeout_auto_rollback_enabled = self.timeout_auto_rollback_available
        self.alertmanager_rollback_enabled: bool = (
            self._get_deploy_group_config(
                "alertmanager_rollback",
                system_paasta_config.get_enable_alertmanager_rollback(),
            )
            and rollback_is_possible
        )
        self.alertmanager_url = system_paasta_config.get_alertmanager_url()
        self.auto_rollbacks_ever_enabled = self.any_auto_rollbacks_enabled()
        self.alertmanager_poll_interval_s = self._get_deploy_group_config(
            "alertmanager_poll_interval_s",
            system_paasta_config.get_alertmanager_poll_interval_s(),
        )
        self.alertmanager_rollback_dry_run = self._get_deploy_group_config(
            "alertmanager_rollback_dry_run", False
        )
        if auto_rollback_delay is None:
            if self.alertmanager_rollback_enabled:
                auto_rollback_delay = DEFAULT_ALERTMANAGER_AUTO_ROLLBACK_DELAY
            else:
                auto_rollback_delay = DEFAULT_SLO_AUTO_ROLLBACK_DELAY
        self.auto_rollback_delay = auto_rollback_delay
        # Keep track of each wait_for_deployment task so we can cancel it.
        self.wait_for_deployment_tasks: Dict[DeploymentVersion, asyncio.Task] = {}

        # Track which instances are currently crashlooping (by (cluster, instance) key).
        # We trigger rollback as soon as any instance reports all pods crashlooping.
        self._crashlooping_instances: Set[Tuple[str, str]] = set()

        self.human_readable_status = "Waiting on mark-for-deployment to initialize..."
        self.progress = Progress()
        self.last_action = None
        if not self.preexisting_alert_gate_enabled():
            self.start_slo_watcher_threads(self.service, self.soa_dir)

        if self.alertmanager_rollback_enabled:
            self.start_alertmanager_watcher()

        # Initialize Slack threads and send the first message
        super().__init__()
        self.record_slack_thread(system_paasta_config)
        self.print_who_is_running_this()

    def start_alertmanager_watcher(self) -> None:
        if self.alertmanager_watcher is not None or not self.alertmanager_url:
            return
        filters = build_alertmanager_rollback_filters(
            service=self.service,
            instance_configs_per_cluster=self.instance_configs_per_cluster,
        )
        self.start_alertmanager_watcher_threads(
            alertmanager_url=self.alertmanager_url,
            filters=filters,
            check_interval_s=self.alertmanager_poll_interval_s,
            # while we can technically grab these from the filters, we'll pass
            # these through separately so that we're not relying on a specific filter format :p
            extra_monitoring_labels={
                "deploy_group": self.deploy_group,
                "service": self.service,
            },
        )

    def get_progress(self, summary: bool = False) -> str:
        if not self.block:
            return "Deploying in background, progress not tracked."
        return self.progress.human_readable(summary)

    def record_slack_thread(self, system_paasta_config: SystemPaastaConfig) -> None:
        """Record this deploy's Slack thread so other tools can reply in it.

        Done here rather than in send_initial_slack_message, which sticht calls again
        when it falls back to the default channel, so that each deploy writes one record.
        """
        # slack_ts is never set when there's no Slack client, and is None if posting failed
        thread_ts = getattr(self, "slack_ts", None)
        channel_id = getattr(self, "slack_channel_id", None)
        if not thread_ts or not channel_id:
            return
        record_deploy_slack_thread(
            system_paasta_config=system_paasta_config,
            service=self.service,
            deploy_group=self.deploy_group,
            commit=self.commit,
            channel_id=channel_id,
            channel_name=self.slack_channel,
            thread_ts=thread_ts,
            authors=self.authors,
        )

    def print_who_is_running_this(self) -> None:
        build_url = get_jenkins_build_output_url()
        if build_url is not None:
            message = f"(<{build_url}|Jenkins Job>)"
        else:
            message = f"(Run by `{getpass.getuser()}` on {socket.getfqdn()})"
        self.update_slack_thread(message)

    def get_authors(self) -> str:
        # In order to avoid notifying people who aren't part of the current
        # service push, we calculate authors based on commits different since
        # the current production SHA, as opposed to the old SHA on this deploy
        # group.
        #
        # This avoids situations such as:
        #   * Notifying people from a previous push which went through stagef,
        #     if the new push goes through stageg.
        #   * Notifying everybody who has committed to a repo in the past year
        #     when updating a "legacy" deploy group (e.g. for yelp-main).
        prod_deploy_group = self.deploy_info.get("production_deploy_group")
        from_sha = None
        if prod_deploy_group is not None:
            from_sha = get_currently_deployed_sha(
                service=self.service, deploy_group=prod_deploy_group
            )
        # If there's no production deploy group, or the production deploy group
        # has never been deployed to, just use the old SHA from this deploy group.
        if from_sha is None:
            from_sha = self.old_git_sha
        return get_authors_to_be_notified(
            git_url=self.git_url,
            from_sha=from_sha,
            to_sha=self.commit,
            authors=self.authors,
        )

    def ping_authors(self, message: str = None) -> None:
        if message:
            self.update_slack_thread(f"{message}\n{self.get_authors()}")
        else:
            self.update_slack_thread(self.get_authors())

    def get_slack_client(self) -> SlackClient:
        return get_slack_client().sc

    def get_slack_channel(self) -> str:
        """Safely get some slack channel to post to. Defaults to ``DEFAULT_SLACK_CHANNEL``.
        Currently only uses the first slack channel available, and doesn't support
        multi-channel notifications."""
        if self.deploy_info.get("slack_notify", True):
            try:
                channel = self.deploy_info.get("slack_channels")[0]
                # Nightly jenkins builds will often re-deploy master. This causes Slack noise that wasn't present before
                # the auto-rollbacks work.
                if self.deployment_version == self.old_deployment_version:
                    print(
                        f"Rollback image matches rollforward image: {self.deployment_version}, "
                        f"Sending slack notifications to {DEFAULT_SLACK_CHANNEL} instead of {channel}."
                    )
                    return DEFAULT_SLACK_CHANNEL
                else:
                    return channel
            except (IndexError, AttributeError, TypeError):
                return DEFAULT_SLACK_CHANNEL
        else:
            return DEFAULT_SLACK_CHANNEL

    def get_deployment_name(self) -> str:
        return f"Deploy of `{self.deployment_version.short_sha_repr()}` of `{self.service}` to `{self.deploy_group}`:"

    def on_enter_start_deploy(self) -> None:
        # With the alert gate on, SLO watchers start here, once the gate is clear or bypassed. Otherwise an SLO that
        # went bad while we were held would be blamed on a deploy that hasn't started.
        self.start_slo_watcher_threads(self.service, self.soa_dir)
        self.update_slack_status(
            f"Marking `{self.deployment_version.short_sha_repr()}` for deployment for {self.deploy_group}..."
        )
        self.mark_for_deployment_return_code = mark_for_deployment_shim(
            git_url=self.git_url,
            deploy_group=self.deploy_group,
            service=self.service,
            commit=self.commit,
            image_version=self.image_version,
        )
        if self.mark_for_deployment_return_code != 0:
            self.trigger("mfd_failed")
        else:
            self.update_slack_thread(
                f"Marked `{self.deployment_version.short_sha_repr()}` for {self.deploy_group}. Waiting for it to "
                "roll out..."
                + (
                    "\n" + self.get_authors()
                    if self.deploy_group_is_set_to_notify("notify_after_mark")
                    else ""
                )
            )
            self.roll_forward_prior_groups()
            log.debug("triggering mfd_succeeded")
            self.trigger("mfd_succeeded")

    def roll_forward_prior_groups(self) -> None:
        """Marks the prior deploy groups we rolled back for the new version again, so rolling forward undoes all of
        the rollback, not just self.deploy_group's."""
        # if we haven't previously rolled back during this m-f-d, we shouldn't
        # touch any other deploy groups - this is really just so that we're not
        # in an inconsistent state if someone decides to ignore an
        # auto-rollback and roll-forward AFTER we've marked the rollback
        # ...but function naming is hard!
        if not self.rolled_back_groups:
            return
        # like on_enter_start_rollback, only touch a group that is still on the version we rolled it back to: if
        # something else has moved it since, rolling it forward would clobber that
        try:
            refs = remote_git.list_remote_refs(self.git_url)
        except Exception as e:
            self.update_slack_thread(
                f"WARNING: Could not read the deploy tags ({e}), so not rolling forward the prior deploy groups."
            )
            self.rolled_back_groups = []
            return
        for prior_group in self.rolled_back_groups:
            _, current_sha, current_image_version = get_latest_deployment_tag(
                refs, prior_group
            )
            current_version = DeploymentVersion(
                sha=current_sha, image_version=current_image_version
            )
            if current_version != self.old_deployment_version:
                formatted_version = (
                    current_version.short_sha_repr() if current_sha else "no deployment"
                )
                self.update_slack_thread(
                    f"Not rolling forward prior deploy group `{prior_group}`: "
                    f"it is on {formatted_version}, "
                    f"not `{self.old_deployment_version.short_sha_repr()}`."
                )
                continue
            return_code = mark_for_deployment_shim(
                git_url=self.git_url,
                deploy_group=prior_group,
                service=self.service,
                commit=self.commit,
                image_version=self.image_version,
            )
            if return_code != 0:
                self.update_slack_thread(
                    f"WARNING: Failed to roll forward prior deploy group `{prior_group}`."
                )
            else:
                self.update_slack_thread(
                    f"Marked `{self.deployment_version.short_sha_repr()}` for {prior_group}."
                )
        self.rolled_back_groups = []

    def schedule_paasta_status_reminder(self) -> None:
        def waiting_on_to_status(
            waiting_on: Mapping[str, Collection[str]],
        ) -> List[str]:
            if waiting_on is None:
                return [
                    f"`paasta status --service {self.service} --deploy-group {self.deploy_group} -vv`"
                ]
            commands = []
            for cluster, instances in waiting_on.items():
                num_instances = len(instances)
                if num_instances == 0:
                    continue
                else:
                    commands.append(
                        f"`paasta status --service {self.service} --cluster {cluster} --instance {','.join(instances)} -vv`"
                    )
            return commands

        def times_up() -> None:
            try:
                if self.state == "deploying":
                    human_max_deploy_time = humanize.naturaldelta(
                        datetime.timedelta(seconds=self.timeout)
                    )
                    stuck_bounce_runbook = os.environ.get(
                        "STUCK_BOUNCE_RUNBOOK",
                        DEFAULT_STUCK_BOUNCE_RUNBOOK,
                    )
                    status_commands = "\n".join(
                        waiting_on_to_status(self.progress.waiting_on)
                    )

                    self.notify_users(
                        (
                            f"It has been {self.warn_pct}% of the "
                            f"maximum deploy time ({human_max_deploy_time}), "
                            "which means the deployment may be stuck. "
                            "Here are some things you can try:\n\n"
                            f"* See {stuck_bounce_runbook} for debugging help\n"
                            f"* Run these commands to see the status of instances that "
                            "have not yet finished deploying:\n\n"
                            f"{status_commands}"
                        )
                    )
            except Exception as e:
                log.error(
                    f"Non-fatal exception encountered when processing the status reminder: {e}"
                )

        def schedule_callback() -> None:
            time_to_notify = self.timeout * self.warn_pct / 100
            self.paasta_status_reminder_handle = self.event_loop.call_later(
                time_to_notify, times_up
            )

        try:
            self.event_loop.call_soon_threadsafe(schedule_callback)
        except Exception as e:
            log.error(
                f"Non-fatal error encountered scheduling the status reminder callback: {e}"
            )

    def cancel_paasta_status_reminder(self) -> None:
        try:
            handle = self.get_paasta_status_reminder_handle()
            if handle is not None:
                handle.cancel()
                self.paasta_status_reminder_handle = None
        except Exception as e:
            log.error(
                f"Non-fatal error encountered when canceling the paasta status reminder: {e}"
            )

    def get_paasta_status_reminder_handle(self) -> Optional[asyncio.TimerHandle]:
        try:
            return self.paasta_status_reminder_handle
        except AttributeError:
            return None

    def states(self) -> Collection[str]:
        return [
            "_begin",
            "start_deploy",
            "deploying",
            "deployed",
            "mfd_failed",
            "deploy_errored",
            "deploy_cancelled",
            "start_rollback",
            "rolling_back",
            "rolled_back",
            "abandon",
            "complete",
        ]

    def start_state(self) -> str:
        return "_begin"

    def start_transition(self) -> str:
        return "start_deploy"

    def valid_transitions(self) -> Iterator[state_machine.TransitionDefinition]:
        rollback_is_possible = (
            self.old_git_sha is not None
            and self.deployment_version != self.old_deployment_version
        )

        yield {"source": "_begin", "dest": "start_deploy", "trigger": "start_deploy"}
        yield {
            "source": "start_deploy",
            "dest": "deploying",
            "trigger": "mfd_succeeded",
        }
        yield {"source": "deploying", "dest": "deployed", "trigger": "deploy_finished"}

        yield {
            "source": ["start_deploy", "start_rollback"],
            "dest": "mfd_failed",
            "trigger": "mfd_failed",
        }
        yield {
            "source": [s for s in self.states() if not self.is_terminal_state(s)],
            "dest": "deploy_errored",
            "trigger": "deploy_errored",
        }
        yield {
            "source": [s for s in self.states() if not self.is_terminal_state(s)],
            "dest": "deploy_cancelled",
            "trigger": "deploy_cancelled",
        }

        if rollback_is_possible:
            yield {
                "source": self.rollforward_states,
                "dest": "start_rollback",
                "trigger": "rollback_button_clicked",
                "before": self.log_user_rollback,
            }
            yield {
                "source": self.rollback_states,
                "dest": None,  # this makes it an "internal transition", effectively a noop.
                "trigger": "rollback_button_clicked",
            }
            yield {
                "source": self.rollforward_states,
                "dest": "start_rollback",
                "trigger": "rollback_slo_failure",
                # countdowns are cancelled when rollbacks are disabled, but let's be extra careful to never roll
                # back after a human has told us not to
                "conditions": [self.auto_rollbacks_enabled],
                "before": self.log_slo_rollback,
            }
            yield {
                "source": self.rollback_states,
                "dest": None,  # this makes it an "internal transition", effectively a noop.
                "trigger": "rollback_slo_failure",
            }
            yield {
                "source": self.rollforward_states,
                "dest": "start_rollback",
                "trigger": "rollback_alertmanager_failure",
                "conditions": [self.alertmanager_rollbacks_enabled],
                "unless": [self._alertmanager_dry_run],
                "before": self.log_alertmanager_rollback,
            }
            yield {
                "source": self.rollback_states,
                "dest": None,
                "trigger": "rollback_alertmanager_failure",
            }
            yield {
                "source": self.rollforward_states,
                "dest": "start_rollback",
                "trigger": "rollback_crashloop_failure",
                "conditions": [self.crashloop_rollbacks_enabled],
                "before": self.log_crashloop_rollback,
            }
            yield {
                "source": self.rollback_states,
                "dest": None,
                "trigger": "rollback_crashloop_failure",
            }
            yield {
                "source": self.rollforward_states,
                "dest": "start_rollback",
                "trigger": "rollback_timeout_failure",
                "conditions": [self.timeout_rollbacks_enabled],
                "before": self.log_timeout_rollback,
            }
            yield {
                "source": self.rollback_states,
                "dest": None,
                "trigger": "rollback_timeout_failure",
            }
            yield {
                "source": self.rollback_states,
                "dest": "start_deploy",
                "trigger": "forward_button_clicked",
                "before": self.on_forward_button_clicked,
            }
            yield {
                "source": self.rollforward_states,
                "dest": None,  # this makes it an "internal transition": we stay put, but still clear any countdowns
                "trigger": "forward_button_clicked",
                "before": self.on_forward_button_clicked,
            }
            yield {
                "source": "start_rollback",
                "dest": "rolling_back",
                "trigger": "mfd_succeeded",
            }
            yield {
                "source": "rolling_back",
                "dest": "rolled_back",
                "trigger": "deploy_finished",
            }

        yield {
            "source": "deployed",
            "dest": "complete",
            "trigger": "complete_button_clicked",
            "before": self.on_complete_button_clicked,
        }
        yield {
            "source": "deployed",
            "dest": "complete",
            "trigger": "auto_certify",
            # starting a rollback countdown cancels auto-certify, but let's be extra careful to never certify a deploy
            # that we're about to roll back
            "unless": [self.is_auto_rollback_countdown_running],
        }
        yield {
            "source": ["rolled_back", "rolling_back"],
            "dest": "abandon",
            "trigger": "abandon_button_clicked",
        }
        yield {"source": "rolled_back", "dest": "abandon", "trigger": "auto_abandon"}

        if rollback_is_possible:
            # Suppress these buttons if it doesn't make sense to roll back.
            yield {
                "source": "*",
                "dest": None,  # Don't actually change state, just call the before function.
                "trigger": "enable_auto_rollbacks_button_clicked",
                "unless": [self.any_auto_rollbacks_enabled],
                "before": self.enable_auto_rollbacks,
            }
            yield {
                "source": "*",
                "dest": None,  # Don't actually change state, just call the before function.
                "trigger": "disable_auto_rollbacks_button_clicked",
                "conditions": [
                    self.any_rollback_condition_failing,
                    self.any_auto_rollback_kind_enabled,
                ],
                "before": self.disable_auto_rollbacks,
            }
        yield {
            "source": "*",
            "dest": None,
            "trigger": "slos_started_failing",
            "conditions": [self.auto_rollbacks_enabled],
            "unless": [self.already_rolling_back],
            "before": functools.partial(
                self.start_auto_rollback_countdown,
                "rollback_slo_failure",
                reason=SLO_ROLLBACK_COUNTDOWN_REASON.reason,
                cancelled_reason=SLO_ROLLBACK_COUNTDOWN_REASON.cancelled_reason,
            ),
        }
        yield {
            "source": "*",
            "dest": None,
            "trigger": "slos_stopped_failing",
            "before": self.on_slos_stopped_failing,
        }
        yield {
            "source": "*",
            "dest": None,
            "trigger": "alertmanager_started_failing",
            "conditions": [self.alertmanager_rollbacks_enabled],
            "unless": [
                self.already_rolling_back,
                self.waiting_at_alert_gate,
                self._alertmanager_dry_run,
            ],
            "before": functools.partial(
                self.start_auto_rollback_countdown,
                "rollback_alertmanager_failure",
                reason=ALERTMANAGER_ROLLBACK_COUNTDOWN_REASON.reason,
                cancelled_reason=ALERTMANAGER_ROLLBACK_COUNTDOWN_REASON.cancelled_reason,
            ),
        }
        # without this, the trigger would be silently swallowed in dry-run mode
        # (the above transition is skipped via `unless`).
        # this ensures we still notify that a rollback would have been triggered
        yield {
            "source": "*",
            "dest": None,
            "trigger": "alertmanager_started_failing",
            "conditions": [self._alertmanager_dry_run],
            "before": self._log_alertmanager_dry_run,
        }
        yield {
            "source": "*",
            "dest": None,
            "trigger": "alertmanager_stopped_failing",
            "before": self._on_alertmanager_stopped_failing,
        }
        yield {
            "source": "*",
            "dest": None,
            "trigger": "crashloops_started_failing",
            "conditions": [self.crashloop_rollbacks_enabled],
            "unless": [self.already_rolling_back],
            "before": functools.partial(
                self.start_auto_rollback_countdown,
                "rollback_crashloop_failure",
                reason=CRASHLOOP_ROLLBACK_COUNTDOWN_REASON.reason,
                cancelled_reason=CRASHLOOP_ROLLBACK_COUNTDOWN_REASON.cancelled_reason,
            ),
        }
        yield {
            "source": "*",
            "dest": None,
            "trigger": "deploy_timed_out",
            "conditions": [self.timeout_rollbacks_enabled],
            "unless": [self.already_rolling_back],
            "before": functools.partial(
                self.start_auto_rollback_countdown,
                "rollback_timeout_failure",
                reason=TIMEOUT_ROLLBACK_COUNTDOWN_REASON.reason,
                cancelled_reason=TIMEOUT_ROLLBACK_COUNTDOWN_REASON.cancelled_reason,
            ),
        }
        # fallback: if the timeout won't start a rollback (it's turned off, there's nothing to roll back to, or
        # we're already rolling back), cancel the deploy instead.
        # NOTE: this must stay below the transition above, since the first transition whose conditions pass wins
        yield {
            "source": [s for s in self.states() if not self.is_terminal_state(s)],
            "dest": "deploy_cancelled",
            "trigger": "deploy_timed_out",
        }
        yield {
            "source": "*",
            "dest": None,  # cancel_timed_out_deploy() moves us to deploy_cancelled itself
            "trigger": "skip_auto_rollback_button_clicked",
            "conditions": [self.is_timeout_rollback_countdown_running],
            "before": self.cancel_timed_out_deploy,
        }
        yield {
            "source": "*",
            "dest": None,
            "trigger": "snooze_button_clicked",
            "before": self.restart_timer,
            "conditions": [self.is_timer_running],
        }

    def disable_auto_rollbacks(self) -> None:
        self.cancel_timed_out_deploy()
        self.cancel_auto_rollback_countdown()
        self.auto_rollback = False
        self.alertmanager_rollback_enabled = False
        self.crashloop_auto_rollback_enabled = False
        self.timeout_auto_rollback_enabled = False
        self.restart_auto_certify_if_safe()
        message = (
            "Automatic SLO, AlertManager, crashloop and timeout rollbacks disabled for this deploy. "
            "To disable this permanently, edit `deploy.yaml` and set `auto_rollback: false` (for SLO-triggered rollbacks) "
            "+ `alertmanager_rollback: false` (for AlertManager-triggered rollbacks) "
            f"+ `enable_crashloop_auto_rollback: false` (for crashloop-triggered rollbacks) for the `{self.deploy_group}` step, "
            "and set `auto_rollback_on_timeout: false` (for timeout-triggered rollbacks) at the top level."
        )
        self.update_slack_status(message)
        self.update_slack_thread(message)

    def enable_auto_rollbacks(self) -> None:
        self.auto_rollback = True
        self.alertmanager_rollback_enabled = True
        # unlike SLO/AlertManager rollbacks, we only watch for crashloops if they're configured for this step - so we
        # can only turn crashloop rollbacks back on if they were configured in the first place
        self.crashloop_auto_rollback_enabled = self.crashloop_auto_rollback_available
        # like crashloop rollbacks, timeout rollbacks only come back on if they were configured for this step
        self.timeout_auto_rollback_enabled = self.timeout_auto_rollback_available
        self.auto_rollbacks_ever_enabled = True
        # NOTE: if AlertManager rollbacks weren't enabled at the start of this deploy, the watcher
        # will only be started now - so any alerts that are already firing will be ignored
        self.start_alertmanager_watcher()
        # TODO: We will want to clear this up later to point at a wiki page so we can simplify the code
        enabled_kinds = ["SLO", "AlertManager"]
        if self.crashloop_auto_rollback_enabled:
            enabled_kinds.append("crashloop")
        if self.timeout_auto_rollback_enabled:
            enabled_kinds.append("timeout")
        enabled = f"{', '.join(enabled_kinds[:-1])} and {enabled_kinds[-1]}"
        message = (
            f"Automatic {enabled} rollback enabled for this deploy. "
            "Will watch for failures and rollback when necessary. "
            "To set this permanently, edit `deploy.yaml` and set `auto_rollback: true` (for SLO-triggered rollbacks) "
            "+ `alertmanager_rollback: true` (for AlertManager-triggered rollbacks) "
            f"+ `enable_crashloop_auto_rollback: true` (for crashloop-triggered rollbacks) for the `{self.deploy_group}` step, "
            "and set `auto_rollback_on_timeout: true` (for timeout-triggered rollbacks) at the top level."
        )
        self.update_slack_status(message)
        self.update_slack_thread(message)

    def auto_rollbacks_enabled(self) -> bool:
        """Whether SLO-based auto-rollbacks are enabled.

        This getter exists so it can be a condition on transitions, since those need to be callables."""
        return self.auto_rollback

    def alertmanager_rollbacks_enabled(self) -> bool:
        """Whether AlertManager-based auto-rollbacks are enabled.

        This getter exists so it can be a condition on transitions, since those need to be callables."""
        return self.alertmanager_rollback_enabled

    def preexisting_alert_gate_enabled(self) -> bool:
        """Whether to wait for pre-existing alerts before deploying.

        Without --wait-for-deployment nobody is watching to click proceed, so we deploy as before. Dry-run only logs
        what AlertManager would have done, so it never changes the deploy flow either."""
        return (
            self.block
            and self.alertmanager_rollback_enabled
            and not self.alertmanager_rollback_dry_run
        )

    def preexisting_alert_gate_release_state(self) -> str:
        return "start_deploy"

    def preexisting_alert_gate_timeout_state(self) -> str:
        return "deploy_cancelled"

    def crashloop_rollbacks_enabled(self) -> bool:
        """Whether crashloop-based auto-rollbacks are enabled.

        This getter exists so it can be a condition on transitions, since those need to be callables."""
        return self.crashloop_auto_rollback_enabled

    def timeout_rollbacks_enabled(self) -> bool:
        """Whether timeout-based auto-rollbacks are enabled.

        This getter exists so it can be a condition on transitions, since those need to be callables."""
        return self.timeout_auto_rollback_enabled

    def any_auto_rollback_kind_enabled(self) -> bool:
        """Whether any kind of auto-rollback (SLO, AlertManager, crashloop or timeout) is enabled."""
        return (
            self.any_auto_rollbacks_enabled()
            or self.crashloop_rollbacks_enabled()
            or self.timeout_rollbacks_enabled()
        )

    def any_rollback_condition_failing(self) -> bool:
        return (
            super().any_rollback_condition_failing()
            or (self.crashloop_rollbacks_enabled() and self.any_crashloop_failing())
            # a deploy that timed out can't recover, so it will be failing for as long as the countdown is running
            or self.is_timer_running("rollback_timeout_failure")
        )

    def any_auto_rollbacks_enabled(self) -> bool:
        return self.auto_rollbacks_enabled() or self.alertmanager_rollbacks_enabled()

    def get_auto_rollback_delay(self) -> float:
        return self.auto_rollback_delay

    def get_auto_certify_delay(self) -> float:
        if self.auto_certify_delay is not None:
            return self.auto_certify_delay
        else:
            if self.auto_rollbacks_ever_enabled:
                return DEFAULT_AUTO_CERTIFY_DELAY
            else:
                return 0

    def already_rolling_back(self) -> bool:
        return self.state in self.rollback_states

    def waiting_at_alert_gate(self) -> bool:
        """Whether the deploy is held at the alert gate, i.e., nothing has been deployed yet.

        The gate state is named after what it waits for (no pre-existing alerts), so being in it means we ARE still
        waiting: alerts were firing before the deploy and it holds until they resolve or someone clicks proceed.

        This getter exists so it can be a condition on transitions, since those need to be callables."""
        return self.state == AWAITING_PREEXISTING_ALERTS_TO_CLEAR_STATE

    def status_code_by_state(self) -> Mapping[str, int]:
        codes = {
            "deploy_errored": 2,
            "deploy_cancelled": 1,
            "mfd_failed": self.mark_for_deployment_return_code,
            "abandon": 1,
            "complete": 0,
        }

        if not self.block:
            # If we don't pass --wait-for-deployment, then exit immediately after mark-for-deployment succeeds.
            codes["deploying"] = 0
        if self.get_auto_certify_delay() <= 0:
            # Instead of setting a 0-second timer to move to certify, just exit 0 when the deploy finishes.
            codes["deployed"] = 0

        return codes

    def is_timeout_rollback_countdown_running(self) -> bool:
        """Whether we're counting down to roll back a deploy that timed out."""
        return self.is_timer_running("rollback_timeout_failure")

    def get_available_buttons(self) -> List[str]:
        buttons = super().get_available_buttons()
        if self.is_timeout_rollback_countdown_running():
            # the deploy has already timed out, so the only choice left is whether or not we roll back: the other
            # buttons (e.g., forward) would read as if the deploy could still carry on
            return [button for button in buttons if button == "skip_auto_rollback"]
        return buttons

    def get_active_button(self) -> Optional[str]:
        return {
            "start_deploy": "forward",
            "deploying": "forward",
            "deployed": None,
            "start_rollback": "rollback",
            "rolling_back": "rollback",
            "rolled_back": None,
        }.get(self.state)

    def on_enter_mfd_failed(self) -> None:
        self.update_slack_status(
            f"Marking `{self.deployment_version.short_sha_repr()}` for deployment for {self.deploy_group} failed. Please see Jenkins for more output."
        )  # noqa E501

    def on_enter_deploying(self) -> None:
        # if self.block is False, then deploying is a terminal state so we will promptly exit.
        # Don't bother starting the background thread in this case.
        if self.block:
            thread = Thread(
                target=self.do_wait_for_deployment,
                args=(self.commit, self.image_version),
                daemon=True,
            )
            thread.start()
            self.cancel_paasta_status_reminder()
            self.schedule_paasta_status_reminder()

    def on_exit_deploying(self) -> None:
        self.stop_waiting_for_deployment(self.commit)
        self.cancel_paasta_status_reminder()

    def on_forward_button_clicked(self) -> None:
        # this must come first: the countdown is how we know that the deploy timed out
        self.cancel_timed_out_deploy()
        # a human telling us to go forward overrides any pending automatic rollback
        self.cancel_auto_rollback_countdown()
        # if we'd rolled back, we're going forward again rather than abandoning: say so (rather than letting
        # on_exit_rolled_back post a "Countdown to abandon cancelled." that reads as if the deploy has stopped)
        if self.cancel_timer(trigger="auto_abandon", quiet=True):
            self.update_slack_thread(
                f"Not abandoning: rolling forward to `{self.deployment_version.short_sha_repr()}` again instead."
            )
        self.restart_auto_certify_if_safe()

    def on_complete_button_clicked(self) -> None:
        # same idea as in on_forward_button_clicked: there's no longer any need to count down to certify, since a
        # human just did it
        if self.cancel_timer(trigger="auto_certify", quiet=True):
            self.update_slack_thread(
                "Deploy certified, no need to wait for the auto-certify countdown."
            )

    def on_exit_deployed(self) -> None:
        # auto_certify can only certify from deployed: once we've left (e.g., to roll back), it must not fire
        self.cancel_timer(trigger="auto_certify")

    def roll_back_deploy_group(
        self, deploy_group: Optional[str] = None
    ) -> RollbackStatus:
        """Marks deploy_group (by default, our own) for the old version and tags the bad one as rolled back."""
        return rollback_deployment_shim(
            git_url=self.git_url,
            deploy_group=deploy_group or self.deploy_group,
            service=self.service,
            version=self.old_deployment_version,
            from_version=self.deployment_version,
        )

    def report_rollback_status(self, deploy_group: str, status: RollbackStatus) -> bool:
        """Posts any warnings about rolling back deploy_group; returns whether the mark succeeded."""
        if status & RollbackStatus.FAILED_MARK:
            self.update_slack_thread(
                f"WARNING: Failed to roll back deploy group `{deploy_group}`."
            )
            return False
        if status & RollbackStatus.FAILED_TAG:
            self.update_slack_thread(
                f"WARNING: Failed to create rollback tag for `{self.commit[:8]}` on `{deploy_group}`. "
                "Jenkins will automatically re-deploy this commit in the near future!"
            )
        return True

    def prior_group_is_on_bad_version(
        self, refs: Dict[str, str], prior_group: str
    ) -> bool:
        _, current_sha, current_image_version = get_latest_deployment_tag(
            refs, prior_group
        )
        current_version = DeploymentVersion(
            sha=current_sha, image_version=current_image_version
        )
        if current_version == self.deployment_version:
            return True
        formatted_version = (
            current_version.short_sha_repr() if current_sha else "no deployment"
        )
        self.update_slack_thread(
            f"Not rolling back prior deploy group `{prior_group}`: "
            f"it is on {formatted_version}, "
            f"not `{self.deployment_version.short_sha_repr()}`."
        )
        return False

    def roll_back_prior_deploy_groups(self) -> None:
        """Rolls back additional_rollback_groups still on the bad version, without waiting for them to deploy."""
        self.rolled_back_groups = []
        if not self.additional_rollback_groups:
            return
        # only roll back a prior group that is still on the version we're rolling back from: if something else
        # (e.g., a pipelined deploy) has moved it since, rolling it back would clobber that. We read the deploy
        # tags from git (like generate_deployments_for_service) rather than deployments.json, which can lag
        try:
            refs = remote_git.list_remote_refs(self.git_url)
        except Exception as e:
            self.update_slack_thread(
                f"WARNING: Could not read the deploy tags ({e}), so not rolling back the prior deploy groups."
            )
            return
        for prior_group in self.additional_rollback_groups:
            if not self.prior_group_is_on_bad_version(refs, prior_group):
                continue
            if self.report_rollback_status(
                prior_group, self.roll_back_deploy_group(prior_group)
            ):
                self.rolled_back_groups.append(prior_group)
        if self.rolled_back_groups:
            self.update_slack_thread(
                "Additional deploy groups "
                f"({', '.join(f'`{group}`' for group in self.rolled_back_groups)}) "
                "were also rolled back - not waiting for them to deploy."
            )

    def on_enter_start_rollback(self) -> None:
        # we're already rolling back, so any other countdowns (e.g., for other failing conditions) are moot - and
        # leaving them running would roll us back *again* if someone then clicked forward. This is quiet since a
        # "Countdown to automatically roll back cancelled" right before we roll back could be interpreted as the
        # rollback itself being canceled
        self.cancel_auto_rollback_countdown(quiet=True)
        self.alert_authors_about_rollback()
        self.update_slack_status(
            f"Rolling back ({self.deploy_group}) to {self.old_deployment_version}"
        )

        rollback_status = self.roll_back_deploy_group()
        self.mark_for_deployment_return_code = min(1, rollback_status.value)
        if not self.report_rollback_status(self.deploy_group, rollback_status):
            self.trigger("mfd_failed")
            return

        authors_to_notify = (
            "\n" + self.get_authors()
            if self.deploy_group_is_set_to_notify("notify_after_mark")
            else ""
        )
        self.update_slack_thread(
            f"Rollback started: marked `{self.old_git_sha[:8]}` for {self.deploy_group}.{authors_to_notify}"
        )
        # we only wait for the deploy group that triggered the rollback to finish rolling back
        self.roll_back_prior_deploy_groups()
        self.trigger("mfd_succeeded")

    def on_enter_rolling_back(self) -> None:
        if self.block:
            thread = Thread(
                target=self.do_wait_for_deployment,
                # we pass in self.rollback_type to the thread instead of using self.rollback_type directly
                # this avoids a race condition where self.rollback_type may change after the thread starts
                args=(self.old_git_sha, self.old_image_version, self.rollback_type),
                daemon=True,
            )
            thread.start()

    def on_exit_rolled_back(self) -> None:
        # auto_abandon can only abandon from rolled_back: once we've left (e.g., to go forward), it must not fire
        self.cancel_timer(trigger="auto_abandon")

    def on_exit_rolling_back(self) -> None:
        self.stop_waiting_for_deployment(self.old_git_sha, self.old_image_version)

    def on_enter_deploy_errored(self) -> None:
        report_waiting_aborted(self.service, self.deploy_group)
        self.update_slack_status("Deploy aborted, but it will still try to converge.")
        self.send_manual_rollback_instructions()
        if self.deploy_group_is_set_to_notify("notify_after_abort"):
            self.ping_authors("Deploy errored")

    def on_enter_deploy_cancelled(self) -> None:
        if self.deploy_group_is_set_to_notify("notify_after_abort"):
            self.ping_authors("Deploy cancelled")

    def stop_waiting_for_deployment(
        self, target_commit: str, target_image_version: Optional[str] = None
    ) -> None:
        try:
            target_version = DeploymentVersion(
                sha=target_commit, image_version=target_image_version
            )
            self.wait_for_deployment_tasks[target_version].cancel()
            del self.wait_for_deployment_tasks[target_version]
        except (KeyError, asyncio.InvalidStateError):
            pass

    @to_blocking
    async def do_wait_for_deployment(
        self,
        target_commit: str,
        target_image_version: Optional[str] = None,
        rollback_type: Optional[RollbackTypes] = None,
    ) -> None:
        try:
            target_version = DeploymentVersion(
                sha=target_commit, image_version=target_image_version
            )
            self.stop_waiting_for_deployment(target_commit, target_image_version)
            wait_for_deployment_task = asyncio.create_task(
                wait_for_deployment(
                    service=self.service,
                    deploy_group=self.deploy_group,
                    instance_configs_per_cluster=self.instance_configs_per_cluster,
                    git_sha=target_commit,
                    image_version=target_image_version,
                    soa_dir=self.soa_dir,
                    timeout=self.timeout,
                    progress=self.progress,
                    polling_interval=self.polling_interval,
                    diagnosis_interval=self.diagnosis_interval,
                    time_before_first_diagnosis=self.time_before_first_diagnosis,
                    notify_fn=self.ping_authors,
                    metrics_interface=self.metrics_interface,
                    rollback_type=rollback_type,
                    # NOTE: we pass this as an arg 'cause wait_for_deployment() is not an instance method and therefore
                    # doesn't have access to on_crashloop_detected()
                    # ...and we can't easily make wait_for_deployment() an instance method 'cause we reuse that in places
                    # where we don't want a MarkForDeploymentProcess (e.g., the `wait-for-deployment` CLI :p)
                    crashloop_fn=self.on_crashloop_detected
                    # NOTE: we watch for crashloops whenever they're configured (rather than only while they're
                    # enabled), so that "Enable auto rollbacks" can turn them back on mid-deploy
                    if self.crashloop_auto_rollback_available else None,
                    min_restarts_for_crashloop_rollback=self.min_restarts_for_crashloop_rollback,
                    crashloop_rollback_percentage_threshold=self.crashloop_rollback_percentage_threshold,
                )
            )
            self.wait_for_deployment_tasks[target_version] = wait_for_deployment_task
            await wait_for_deployment_task
            # rollbacks already post "Finished rolling back", so this would be redundant
            if rollback_type is None:
                if self.deploy_group_is_set_to_notify("notify_after_wait"):
                    self.ping_authors(
                        f"Finished waiting for deployment of {target_version}"
                    )
                else:
                    self.update_slack_thread(
                        f"Finished waiting for deployment of {target_version}"
                    )
            self.trigger("deploy_finished")

        except KeyboardInterrupt:
            self.trigger("deploy_cancelled")
        except TimeoutError:
            self.trigger("deploy_timed_out")
        except NoSuchCluster:
            self.trigger("deploy_errored")
        except asyncio.CancelledError:
            # Don't trigger deploy_errored when someone calls stop_waiting_for_deployment.
            pass
        except Exception:
            log.error("Caught exception in wait_for_deployment:")
            log.error(traceback.format_exc())
            self.trigger("deploy_errored")

    def get_rollback_dm_text(self) -> str:
        lines = [
            f":rewind: `{self.service}` is being rolled back in `{self.deploy_group}`.",
            f"Rolling back to `{self.old_deployment_version.short_sha_repr()}` from "
            f"`{self.deployment_version.short_sha_repr()}`.",
        ]
        lines.append("You are listed as an author of this deploy.")
        link = self.get_thread_link()
        if link:
            lines.append(f"For more information, see the deploy thread: {link}")
        return "\n".join(lines)

    def alert_authors_about_rollback(self) -> None:
        try:
            text = self.get_rollback_dm_text()
            for username in sorted(set(self.authors or [])):
                self.send_dm(username, text)
        except Exception:
            log.warning(f"Failed to DM authors: {traceback.format_exc()}")

    def on_enter_rolled_back(self) -> None:
        message = f"Finished rolling back to `{self.old_deployment_version.short_sha_repr()}` in {self.deploy_group}."
        self.update_slack_status(message)
        # NOTE: update_slack_status() only edits the status message at the top of the thread (which is easy to miss/editable),
        # so we also post this to the thread itself so that it's always clear that a rollback happened and was successful
        # XXX: perhaps we should audit our update_* calls and ensure we do this everywhere?
        self.update_slack_thread(message)
        line = f"Rollback to {self.old_deployment_version.short_sha_repr()} for {self.deploy_group} complete"
        _log(service=self.service, component="deploy", line=line, level="event")
        self.start_timer(self.auto_abandon_delay, "auto_abandon", "abandon")

    def on_enter_deployed(self) -> None:
        self.update_slack_status(
            f"Finished deployment of `{self.deployment_version.short_sha_repr()}` to {self.deploy_group}"
        )
        line = f"Deployment of {self.deployment_version.short_sha_repr()} for {self.deploy_group} complete"
        _log(service=self.service, component="deploy", line=line, level="event")
        self.send_manual_rollback_instructions()

        reason = self.get_reason_not_to_auto_certify()
        if reason is not None:
            self.ping_authors(
                f"Because {reason}, we will not automatically certify. Instead, we will wait until this is resolved or you click one of the buttons above."
            )
        else:
            if self.get_auto_certify_delay() > 0:
                self.start_timer(
                    self.get_auto_certify_delay(), "auto_certify", "certify"
                )
                if self.deploy_group_is_set_to_notify("notify_after_good_deploy"):
                    self.ping_authors()

    def restart_auto_certify_if_safe(self) -> None:
        """If we're waiting in deployed only because of something that has since been resolved (e.g., a failing SLO
        recovered or a human disabled auto rollbacks), start counting down to certify again."""
        if (
            self.state != "deployed"
            or self.get_auto_certify_delay() <= 0
            or self.is_timer_running("auto_certify")
            or self.get_reason_not_to_auto_certify() is not None
        ):
            return
        self.update_slack_thread(
            "Nothing is preventing us from automatically certifying anymore."
        )
        self.start_timer(self.get_auto_certify_delay(), "auto_certify", "certify")

    def cancel_timed_out_deploy(self) -> None:
        """If we're counting down to roll back a deploy that timed out, cancel the countdown and the deploy with it.

        We stop waiting for the new version once it times out, so if the rollback is called off (e.g., someone
        disabled auto rollbacks or clicked forward) nothing else would finish the deploy."""
        if not self.cancel_auto_rollback_countdown(
            "rollback_timeout_failure", quiet=True
        ):
            return
        self.update_slack_thread(
            "Automatic rollback skipped: the deploy timed out, so we've stopped waiting for it."
        )
        self.trigger("deploy_cancelled")

    def get_reason_not_to_auto_certify(self) -> Optional[str]:
        """If it isn't currently safe to automatically certify this deploy, returns a human-readable reason why."""
        if self.any_slo_failing() and self.auto_rollbacks_enabled():
            return "an SLO is currently failing"
        elif self.any_alertmanager_failing():
            return "an AlertManager alert for this service is currently firing"
        elif self.crashloop_rollbacks_enabled() and self.any_crashloop_failing():
            return "the new deployment has replicas that are repeatedly crashing"
        elif self.is_auto_rollback_countdown_running():
            return "an automatic rollback countdown is running"
        return None

    def on_enter_complete(self) -> None:
        if self.deploy_group_is_set_to_notify("notify_after_good_deploy"):
            self.ping_authors()

    def send_manual_rollback_instructions(self) -> None:
        # NOTE: new deploy groups are not exactly a particularly frequent occurrence, but
        # we want to prevent sending messages that look like
        # `If you need to roll back manually, run: paasta rollback --service $S --deploy-group $G --commit None`
        # since that's not actually valid/actionable.
        # thus the seemingly out-of-nowhere old_git_sha check: new deploy groups won't have value set there.
        if (
            self.deployment_version != self.old_deployment_version
            and self.old_git_sha is not None
        ):
            extra_rollback_args = ""
            if self.old_deployment_version.image_version:
                extra_rollback_args = (
                    f" --image-version {self.old_deployment_version.image_version}"
                )
            message = (
                "If you need to roll back manually, run: "
                f"`paasta rollback --service {self.service} --deploy-group {self.deploy_group} "
                f"--commit {self.old_git_sha}{extra_rollback_args}`"
            )
            self.update_slack_thread(message)
            print(message)

    def after_state_change(self) -> None:
        self.update_slack()
        super().after_state_change()

    def get_signalfx_api_token(self) -> str:
        return (
            load_system_paasta_config()
            .get_monitoring_config()
            .get("signalfx_api_key", None)
        )

    def get_button_text(self, button: str, is_active: bool) -> str:
        # Button text max length 75 characters
        # Current button templates allow version max length of 36
        version_short_str = self.deployment_version.short_sha_repr()
        if len(version_short_str) > 36:
            # we'll have to depend on subsequent slack messages to show full version
            version_short_str = "new version"
        active_button_texts = {
            "forward": f"Rolling Forward to {version_short_str} :zombocom:"
        }
        inactive_button_texts = {
            "forward": f"Continue Forward to {version_short_str} :arrow_forward:",
            "complete": f"Complete deploy to {version_short_str} :white_check_mark:",
            "proceed": f"Deploy {version_short_str} anyway :warning:",
            "snooze": "Reset countdown",
            "enable_auto_rollbacks": "Enable auto rollbacks :eyes:",
            "disable_auto_rollbacks": "Disable auto rollbacks :close_eyes_monkey:",
            "skip_auto_rollback": "Skip Automatic Rollback",
        }

        if self.old_deployment_version is not None:
            old_version_short_str = self.old_deployment_version.short_sha_repr()
            # Current button templates allow old version max length 43
            if len(old_version_short_str) > 43:
                old_version_short_str = "old version"
            active_button_texts.update(
                {"rollback": f"Rolling Back to {old_version_short_str} :zombocom:"}
            )
            inactive_button_texts.update(
                {
                    "rollback": f"Roll Back to {old_version_short_str} :arrow_backward:",
                    "abandon": f"Abandon deploy, staying on {old_version_short_str} :x:",
                }
            )

        return (active_button_texts if is_active else inactive_button_texts)[button]

    def start_auto_rollback_countdown(
        self,
        trigger: str,
        extra_text: str = "",
        reason: str = "",
        cancelled_reason: str = "",
    ) -> None:
        # a deploy that we might be about to roll back shouldn't be certified in the meantime
        self.cancel_timer(trigger="auto_certify")
        if not extra_text:
            cancel_button_text = self.get_button_text(
                # this is the only button shown while we count down to roll back a deploy that timed out
                button=(
                    "skip_auto_rollback"
                    if trigger == "rollback_timeout_failure"
                    else "disable_auto_rollbacks"
                ),
                is_active=False,
            )
            extra_text = f'Click "{cancel_button_text}" to cancel this!'
        super().start_auto_rollback_countdown(
            trigger=trigger,
            extra_text=extra_text,
            reason=reason,
            cancelled_reason=cancelled_reason,
        )
        if self.deploy_group_is_set_to_notify("notify_after_auto_rollback"):
            self.ping_authors()

    def deploy_group_is_set_to_notify(self, notify_type: str) -> bool:
        return deploy_group_is_set_to_notify(
            self.deploy_info, self.deploy_group, notify_type
        )

    def _get_deploy_group_config(self, key: str, default: Any) -> Any:
        for step in self.deploy_info.get("pipeline", []):
            if step.get("step", "") == self.deploy_group:
                return step.get(key, default)
        return default

    def __build_rollback_audit_details(
        self, rollback_type: RollbackTypes, is_dry_run: bool = False
    ) -> Dict[str, str]:
        return {
            "rolled_back_from": str(self.deployment_version),
            "rolled_back_to": str(self.old_deployment_version),
            "rollback_type": rollback_type.value,
            "deploy_group": self.deploy_group,
            "dry_run": str(is_dry_run),
        }

    def log_slo_rollback(self) -> None:
        self.rollback_type = RollbackTypes.AUTOMATIC_SLO_ROLLBACK
        rollback_details = self.__build_rollback_audit_details(
            RollbackTypes.AUTOMATIC_SLO_ROLLBACK
        )
        self._log_rollback(rollback_details)

    def log_alertmanager_rollback(self) -> None:
        self.rollback_type = RollbackTypes.AUTOMATIC_ALERTMANAGER_ROLLBACK
        rollback_details = self.__build_rollback_audit_details(
            RollbackTypes.AUTOMATIC_ALERTMANAGER_ROLLBACK
        )
        self._log_rollback(rollback_details)

    def on_slos_stopped_failing(self) -> None:
        self.cancel_auto_rollback_countdown("rollback_slo_failure")
        self.restart_auto_certify_if_safe()

    def _on_alertmanager_stopped_failing(self) -> None:
        # only count this if we actually cancelled a countdown (e.g., not when in dry-run mode or when we're
        # already rolling back)
        if self.cancel_auto_rollback_countdown("rollback_alertmanager_failure"):
            self.metrics_interface.create_counter(
                "alertmanager_rollback_cancelled",
            ).count()
        self.restart_auto_certify_if_safe()

    def _alertmanager_dry_run(self) -> bool:
        return self.alertmanager_rollback_dry_run

    def _log_alertmanager_dry_run(self) -> None:
        self.update_slack_thread(
            "[DRY-RUN] AlertManager alerts are failing — would have triggered "
            "rollback, but alertmanager_rollback_dry_run is enabled.",
            color="warning",
        )
        rollback_details = self.__build_rollback_audit_details(
            RollbackTypes.AUTOMATIC_ALERTMANAGER_ROLLBACK, is_dry_run=True
        )
        _log_audit(
            action="rollback",
            action_details=rollback_details,
            service=self.service,
        )

    def log_crashloop_rollback(self) -> None:
        self.rollback_type = RollbackTypes.AUTOMATIC_CRASHLOOP_ROLLBACK
        rollback_details = self.__build_rollback_audit_details(
            RollbackTypes.AUTOMATIC_CRASHLOOP_ROLLBACK
        )
        self._log_rollback(rollback_details)

    def log_timeout_rollback(self) -> None:
        self.rollback_type = RollbackTypes.AUTOMATIC_TIMEOUT_ROLLBACK
        rollback_details = self.__build_rollback_audit_details(
            RollbackTypes.AUTOMATIC_TIMEOUT_ROLLBACK
        )
        self._log_rollback(rollback_details)

    def any_crashloop_failing(self) -> bool:
        return len(self._crashlooping_instances) > 0

    def on_crashloop_detected(
        self, cluster: str, instance: str, is_crashlooping: bool
    ) -> None:
        if not is_crashlooping:
            return

        key = (cluster, instance)
        was_any = self.any_crashloop_failing()
        self._crashlooping_instances.add(key)

        # Only fire on the first instance that reports crashlooping — if multiple instances
        # are in the deploy group, subsequent True reports won't re-trigger (preventing the
        # rollback countdown from restarting multiple times).
        if not was_any:
            self.trigger("crashloops_started_failing")

    def log_user_rollback(self) -> None:
        self.rollback_type = RollbackTypes.USER_INITIATED_ROLLBACK
        rollback_details = self.__build_rollback_audit_details(
            RollbackTypes.USER_INITIATED_ROLLBACK
        )
        self._log_rollback(rollback_details)

    def _log_rollback(self, rollback_details: Dict[str, str]) -> None:
        base_dimensions = dict(rollback_details)
        base_dimensions["paasta_service"] = self.service
        # Emit one event per cluster to sfx
        for cluster in self.instance_configs_per_cluster.keys():
            dimensions = dict(base_dimensions)
            dimensions["paasta_cluster"] = cluster
            self.metrics_interface.emit_event(
                name="rollback",
                dimensions=dimensions,
            )
        self.metrics_interface.create_counter(
            "rollback_count",
            default_dimensions={
                "paasta_service": self.service,
                "deploy_group": self.deploy_group,
                "rollback_type": rollback_details.get("rollback_type", "unknown"),
            },
        ).count()
        _log_audit(
            action="rollback",
            action_details=rollback_details,
            service=self.service,
        )


async def wait_until_instance_is_done(
    executor: concurrent.futures.Executor,
    service: str,
    instance: str,
    cluster: str,
    version: DeploymentVersion,
    instance_config: LongRunningServiceConfig,
    polling_interval: float,
    diagnosis_interval: float,
    time_before_first_diagnosis: float,
    should_ping_for_unhealthy_pods: bool,
    notify_fn: Optional[Callable[[str], None]] = None,
    crashloop_fn: Optional[Callable[[str, str, bool], None]] = None,
    min_restarts_for_crashloop_rollback: int = 2,
    crashloop_rollback_percentage_threshold: float = 1.0,
) -> Tuple[str, str]:
    loop = asyncio.get_running_loop()
    diagnosis_task = asyncio.create_task(
        periodically_diagnose_instance(
            executor,
            service,
            instance,
            cluster,
            version,
            instance_config,
            diagnosis_interval,
            time_before_first_diagnosis,
            should_ping_for_unhealthy_pods,
            notify_fn,
            crashloop_fn,
            min_restarts_for_crashloop_rollback,
            crashloop_rollback_percentage_threshold,
        )
    )
    try:
        while not await loop.run_in_executor(
            executor,
            functools.partial(
                check_if_instance_is_done,
                service,
                instance,
                cluster,
                version,
                instance_config,
            ),
        ):
            await asyncio.sleep(polling_interval)
        return (
            cluster,
            instance,
        )  # for the convenience of the caller, to know which future is finishing.
    finally:
        diagnosis_task.cancel()


async def periodically_diagnose_instance(
    executor: concurrent.futures.Executor,
    service: str,
    instance: str,
    cluster: str,
    version: DeploymentVersion,
    instance_config: LongRunningServiceConfig,
    diagnosis_interval: float,
    time_before_first_diagnosis: float,
    should_ping_for_unhealthy_pods: bool,
    notify_fn: Optional[Callable[[str], None]] = None,
    crashloop_fn: Optional[Callable[[str, str, bool], None]] = None,
    min_restarts_for_crashloop_rollback: int = 2,
    crashloop_rollback_percentage_threshold: float = 1.0,
) -> None:
    await asyncio.sleep(time_before_first_diagnosis)
    loop = asyncio.get_running_loop()
    # None means "first probe hasn't happened yet" — we can't use an empty dict because
    # that would make every pod look like it increased from 0, triggering on the first probe.
    baseline_restart_counts: Optional[Dict[str, int]] = None
    while True:
        try:
            # XXX: might be worth extracting the status call so that we don't have to return a value from here
            # to prevent making multiple potentially expensive status calls
            restart_counts = await loop.run_in_executor(
                executor,
                functools.partial(
                    diagnose_why_instance_is_stuck,
                    service,
                    instance,
                    cluster,
                    version,
                    instance_config,
                    should_ping_for_unhealthy_pods,
                    notify_fn,
                ),
            )
            # i am sorry, but it was either pass through a callback function or do some funky global shenanigans
            # to be able to store some state here :(
            if crashloop_fn and restart_counts is not None:
                if baseline_restart_counts is None:
                    baseline_restart_counts = restart_counts
                else:
                    is_crashlooping = pods_above_crashloop_threshold(
                        restart_counts,
                        baseline_restart_counts,
                        min_restarts=min_restarts_for_crashloop_rollback,
                        percentage_threshold=crashloop_rollback_percentage_threshold,
                    )
                    # NOTE: this should always be the on_crashloop_detected() function from MarkForDeploymentProcess
                    crashloop_fn(cluster, instance, is_crashlooping)
        except asyncio.CancelledError:
            raise
        except Exception:
            print(f"Couldn't get status of {service}.{instance}:")
            traceback.print_exc()
        await asyncio.sleep(diagnosis_interval)


def diagnose_why_instance_is_stuck(
    service: str,
    instance: str,
    cluster: str,
    version: DeploymentVersion,
    instance_config: LongRunningServiceConfig,
    should_ping_for_unhealthy_pods: bool,
    notify_fn: Optional[Callable[[str], None]] = None,
) -> Optional[Dict[str, int]]:
    """
    Periodically check instance health state. Returns:
    * None: unable to talk to the PaaSTA API
    * Dict[str, int]: pod_name → restart_count for pods of the target version
    """
    api = client.get_paasta_oapi_client(cluster=cluster)
    try:
        status = api.service.status_instance(
            service=service,
            instance=instance,
            include_envoy=False,
            include_mesos=False,
            new=True,
        )
    except api.api_error as e:
        log.warning(
            "Error getting service status from PaaSTA API for "
            f"{cluster}: {e.status} {e.reason}"
        )
        return None

    print(f"  Status for {service}.{instance} in {cluster}:")
    for active_version in status.kubernetes_v2.versions:
        # We call get_version_table_entry directly so that we can set version_name_suffix based on git_sha instead of
        # creation time of the version (which is what get_versions_table does.)
        # Without this, we'd call the old version "new" until the new version is actually created, which would be confusing.
        for line in get_version_table_entry(
            active_version,
            service,
            instance,
            cluster,
            version_name_suffix="new"
            if active_version.git_sha == version.sha
            and active_version.image_version == version.image_version
            else "old",
            show_config_sha=True,
            verbose=0,
        ):
            print(f"    {line}")
    print("")

    if should_ping_for_unhealthy_pods and notify_fn:
        maybe_ping_for_unhealthy_pods(
            service, instance, cluster, version, status, notify_fn
        )

    return get_pod_restart_counts(version, status)


already_pinged = False


def maybe_ping_for_unhealthy_pods(
    service: str,
    instance: str,
    cluster: str,
    version: DeploymentVersion,
    status: InstanceStatusKubernetesV2,
    notify_fn: Callable[[str], None],
) -> None:
    global already_pinged

    if not already_pinged:
        # there can be multiple current versions, e.g. if someone changes yelpsoa-configs during a bounce.
        current_versions = [
            v
            for v in status.kubernetes_v2.versions
            if v.git_sha == version.sha and v.image_version == version.image_version
        ]
        pingable_pods = [
            pod
            for current_version in current_versions
            for pod in current_version.pods
            if should_ping_for_pod(pod)
        ]
        if pingable_pods:
            already_pinged = True
            ping_for_pods(service, instance, cluster, pingable_pods, notify_fn)


def should_ping_for_pod(pod: KubernetesPodV2) -> bool:
    return recent_container_restart(get_main_container(pod))


def get_pod_restart_counts(
    version: DeploymentVersion,
    status: InstanceStatusKubernetesV2,
) -> Dict[str, int]:
    pods = [
        pod
        for v in status.kubernetes_v2.versions
        if v.git_sha == version.sha and v.image_version == version.image_version
        for pod in v.pods
    ]
    result: Dict[str, int] = {}
    for pod in pods:
        container = get_main_container(pod)
        if container is not None:
            result[pod.name] = container.restart_count
    return result


def pods_above_crashloop_threshold(
    current_counts: Dict[str, int],
    baseline_counts: Dict[str, int],
    min_restarts: int = 2,
    percentage_threshold: float = 1.0,
) -> bool:
    if not current_counts:
        return False

    crashlooping_count = sum(
        1
        for pod_name, count in current_counts.items()
        if count >= min_restarts and count > baseline_counts.get(pod_name, 0)
    )
    return (crashlooping_count / len(current_counts)) >= percentage_threshold


def ping_for_pods(
    service: str,
    instance: str,
    cluster: str,
    pods: List[KubernetesPodV2],
    notify_fn: Callable[[str], None],
) -> None:
    pods_by_reason: Dict[str, List[KubernetesPodV2]] = {}
    for pod in pods:
        pods_by_reason.setdefault(get_main_container(pod).reason, []).append(pod)

    for reason, pods_with_reason in pods_by_reason.items():
        explanation = {
            "Error": "crashed on startup",
            "OOMKilled": "run out of memory",
            "CrashLoopBackOff": "crashed on startup several times, and Kubernetes is backing off restarting them",
        }.get(reason, f"restarted ({reason})")

        status_tip = f"Take a look at the output of your unhealthy pods with `paasta status -s {service} -i {instance} -c {cluster} -vv` (more -v for more output.)"

        tip = {
            "Error": (
                f"This may indicate a bug in your code, a misconfiguration in yelpsoa-configs, or missing srv-configs. {status_tip}"
            ),
            "CrashLoopBackOff": f"This may indicate a bug in your code, a misconfiguration in yelpsoa-configs, or missing srv-configs. {status_tip}",
            "OOMKilled": " ".join(
                (
                    "This probably means your new version of code requires more memory than the old version."
                    "You may want to increase memory in yelpsoa-configs or roll back."
                    "Ask #paasta if you need help with this.",
                )
            ),
        }.get(reason, "")

        notify_fn(
            f"Some of the replicas of your new version have {explanation}: {', '.join(f'`{p.name}`' for p in pods_with_reason)}\n{tip}"
        )


def check_if_instance_is_done(
    service: str,
    instance: str,
    cluster: str,
    version: DeploymentVersion,
    instance_config: LongRunningServiceConfig,
    api: Optional[client.PaastaOApiClient] = None,
) -> bool:
    if api is None:
        api = client.get_paasta_oapi_client(cluster=cluster)
        if not api:
            log.warning(
                "Couldn't reach the PaaSTA api for {}! Assuming it is not "
                "deployed there yet.".format(cluster)
            )
            return False

    inst_str = f"{service}.{instance} in {cluster}"
    log.debug(f"Inspecting the deployment status of {inst_str}")

    status = None
    try:
        status = api.service.bounce_status_instance(service=service, instance=instance)
    except api.api_error as e:
        if e.status == 404:  # non-existent instance
            # TODO(PAASTA-17290): just print the error message so that we
            # can distinguish between sources of 404s
            log.warning(
                "Can't get status for instance {}, service {} in "
                "cluster {}. This is normally because it is a new "
                "service that hasn't been deployed by PaaSTA yet.".format(
                    instance, service, cluster
                )
            )
        elif e.status == 599:  # Temporary issue
            log.warning(
                f"Temporary issue fetching service status from PaaSTA API for {cluster}. Will retry on next poll interval."
            )
        else:  # 500 - error talking to api
            log.warning(
                "Error getting service status from PaaSTA API for "
                f"{cluster}: {e.status} {e.reason}"
            )

        log.debug(f"No status for {inst_str}. Not deployed yet.")
        return False

    if not status:  # 204 - instance is not bounceable
        log.debug(
            f"{inst_str} is not a supported bounceable instance. "
            "Only long-running instances running on Kubernetes are currently "
            "supported. Continuing without watching."
        )
        return True

    # Case: instance is stopped
    if status.expected_instance_count == 0 or status.desired_state == "stop":
        log.debug(f"{inst_str} is marked as stopped. Ignoring it.")
        return True

    active_deploy_versions = {
        DeploymentVersion(sha=g, image_version=i) for g, i, c in status.active_versions
    }
    if version in active_deploy_versions:
        non_desired_versions = active_deploy_versions.difference({version})
        # Case: bounce in-progress
        if len(non_desired_versions) == 1:
            (other_version,) = non_desired_versions
            print(f"  {inst_str} is still bouncing, from {other_version} to {version}")
            return False

        # Case: previous bounces not yet finished when this one was triggered
        elif len(non_desired_versions) > 1:
            print(
                f"  {inst_str} is still bouncing to {version}, but there are "
                f"multiple other bouncing versions running: {non_desired_versions}"
            )
            return False
    else:
        # Case: bounce not yet started
        print(
            f"  {inst_str} hasn't started bouncing to {version}; "
            f"only the following versions are running: {active_deploy_versions}"
        )
        return False

    # Case: instance is in not running
    if status.deploy_status not in {"Running", "Deploying", "Waiting"}:
        print(
            f"  {inst_str} isn't running yet; it is in the state: {status.deploy_status}"
        )
        return False

    # Case: not enough replicas are up for the instance to be considered bounced
    # The bounce margin factor defines what proportion of instances we need to be "safe",
    # so consider it scaled up "enough" if we have that proportion of instances ready.
    required_instance_count = int(
        math.ceil(
            instance_config.get_bounce_margin_factor() * status.expected_instance_count
        )
    )
    if required_instance_count > status.running_instance_count:
        print(
            f"  {inst_str} has only {status.running_instance_count} replicas up, "
            f"below the required minimum of {required_instance_count}"
        )
        return False

    # Case: completed
    print(
        f"Complete: {service}.{instance} on {cluster} is 100% deployed at "
        f"{status.running_instance_count} replicas on {DeploymentVersion(sha=status.active_versions[0][0], image_version=status.active_versions[0][1])}"
    )
    return True


WAIT_FOR_INSTANCE_CLASSES = [
    KubernetesDeploymentConfig,
    EksDeploymentConfig,
    CassandraClusterDeploymentConfig,
    CassandraClusterEksDeploymentConfig,
]


def get_instance_configs_for_service_in_cluster_and_deploy_group(
    service_configs: PaastaServiceConfigLoader, cluster: str, deploy_group: str
) -> Iterator[LongRunningServiceConfig]:
    for instance_class in WAIT_FOR_INSTANCE_CLASSES:
        for instance_config in service_configs.instance_configs(
            cluster=cluster, instance_type_class=instance_class
        ):
            if instance_config.get_deploy_group() == deploy_group:
                yield instance_config


def get_instance_configs_for_service_in_deploy_group_all_clusters(
    service: str, deploy_group: str, soa_dir: str
) -> Dict[str, List[LongRunningServiceConfig]]:
    service_configs = PaastaServiceConfigLoader(
        service=service, soa_dir=soa_dir, load_deployments=False
    )

    instance_configs_per_cluster = {}

    api_endpoints = load_system_paasta_config().get_api_endpoints()
    for cluster in service_configs.clusters:
        if cluster not in api_endpoints:
            print(
                PaastaColors.red(
                    "Cluster %s is NOT in paasta-api endpoints config." % cluster
                )
            )
            raise NoSuchCluster

        instance_configs_per_cluster[cluster] = list(
            get_instance_configs_for_service_in_cluster_and_deploy_group(
                service_configs, cluster, deploy_group
            )
        )

    return instance_configs_per_cluster


def _record_instance_duration(
    metrics_interface: Optional[metrics_lib.BaseMetrics],
    kube_cluster: Dict[str, Any],
    service: str,
    deploy_group: str,
    cluster: str,
    instance: str,
    elapsed: float,
    deploy_outcome: DeployOutcome,
    rollback_type: Optional[RollbackTypes] = None,
) -> None:
    if not metrics_interface:
        return
    try:
        cluster_info = kube_cluster.get(cluster, {})
        instance_timer = metrics_interface.create_timer(
            "instance_deploy_duration",
            default_dimensions={
                "paasta_service": service,
                "deploy_group": deploy_group,
                "paasta_cluster": cluster,
                "paasta_instance": instance,
                "superregion": cluster_info.get("superregion", "unknown"),
                "ecosystem": cluster_info.get("ecosystem", "unknown"),
                "deploy_outcome": deploy_outcome.value,
                "rollback_type": rollback_type.value if rollback_type else "unknown",
            },
        )
        instance_timer.record(elapsed)
    except Exception:
        log.warning("Failed to record instance deploy duration metrics", exc_info=True)


async def wait_for_deployment(
    service: str,
    deploy_group: str,
    git_sha: str,
    soa_dir: str,
    timeout: float,
    image_version: Optional[str] = None,
    instance_configs_per_cluster: Optional[
        Dict[str, List[LongRunningServiceConfig]]
    ] = None,
    progress: Optional[Progress] = None,
    polling_interval: float = None,
    diagnosis_interval: float = None,
    time_before_first_diagnosis: float = None,
    notify_fn: Optional[Callable[[str], None]] = None,
    metrics_interface: Optional[metrics_lib.BaseMetrics] = None,
    rollback_type: Optional[RollbackTypes] = None,
    crashloop_fn: Optional[Callable[[str, str, bool], None]] = None,
    min_restarts_for_crashloop_rollback: int = 2,
    crashloop_rollback_percentage_threshold: float = 1.0,
) -> Optional[int]:
    if not instance_configs_per_cluster:
        instance_configs_per_cluster = (
            get_instance_configs_for_service_in_deploy_group_all_clusters(
                service, deploy_group, soa_dir
            )
        )
    total_instances = sum(len(ics) for ics in instance_configs_per_cluster.values())

    target_version = DeploymentVersion(sha=git_sha, image_version=image_version)
    if not instance_configs_per_cluster:
        _log(
            service=service,
            component="deploy",
            line=(
                "Couldn't find any long-running instances for service {} in deploy group {}. Exiting.".format(
                    service, deploy_group
                )
            ),
            level="event",
        )
        return None

    print(
        "Waiting for deployment of {} for '{}' to complete...".format(
            target_version, deploy_group
        )
    )

    system_paasta_config = load_system_paasta_config()
    max_workers = system_paasta_config.get_mark_for_deployment_max_polling_threads()
    if polling_interval is None:
        polling_interval = (
            system_paasta_config.get_mark_for_deployment_default_polling_interval()
        )
    if diagnosis_interval is None:
        diagnosis_interval = (
            system_paasta_config.get_mark_for_deployment_default_diagnosis_interval()
        )
    if time_before_first_diagnosis is None:
        time_before_first_diagnosis = (
            system_paasta_config.get_mark_for_deployment_default_time_before_first_diagnosis()
        )

    kube_clusters = system_paasta_config.get_kube_clusters()
    start_time = time.time()

    with progressbar.ProgressBar(max_value=total_instances) as bar:
        instance_done_futures = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
            for cluster, instance_configs in instance_configs_per_cluster.items():
                for instance_config in instance_configs:
                    instance_done_futures.append(
                        asyncio.ensure_future(
                            wait_until_instance_is_done(
                                executor,
                                service,
                                instance_config.get_instance(),
                                cluster,
                                target_version,
                                instance_config,
                                polling_interval=polling_interval,
                                diagnosis_interval=diagnosis_interval,
                                time_before_first_diagnosis=time_before_first_diagnosis,
                                should_ping_for_unhealthy_pods=instance_config.get_should_ping_for_unhealthy_pods(
                                    system_paasta_config.get_mark_for_deployment_should_ping_for_unhealthy_pods()
                                ),
                                notify_fn=notify_fn,
                                crashloop_fn=crashloop_fn,
                                min_restarts_for_crashloop_rollback=min_restarts_for_crashloop_rollback,
                                crashloop_rollback_percentage_threshold=crashloop_rollback_percentage_threshold,
                            ),
                        )
                    )

            remaining_instances: Dict[str, Set[str]] = {
                cluster: {ic.get_instance() for ic in instance_configs}
                for cluster, instance_configs in instance_configs_per_cluster.items()
            }
            finished_instances = 0

            async def periodically_update_progressbar() -> None:
                while True:
                    await asyncio.sleep(60)
                    bar.update(finished_instances)
                    print()

            periodically_update_progressbar_task = asyncio.create_task(
                periodically_update_progressbar()
            )

            try:
                for coro in asyncio.as_completed(
                    instance_done_futures, timeout=timeout
                ):
                    cluster, instance = await coro
                    elapsed = time.time() - start_time
                    _record_instance_duration(
                        metrics_interface,
                        kube_clusters,
                        service,
                        deploy_group,
                        cluster,
                        instance,
                        elapsed,
                        DeployOutcome.SUCCESS,
                        rollback_type,
                    )
                    finished_instances += 1
                    bar.update(finished_instances)
                    if progress is not None:
                        progress.percent = bar.percentage
                        remaining_instances[cluster].remove(instance)
                        progress.waiting_on = remaining_instances
            except asyncio.TimeoutError:
                elapsed = time.time() - start_time
                for cluster, instances in remaining_instances.items():
                    for instance in instances:
                        _record_instance_duration(
                            metrics_interface,
                            kube_clusters,
                            service,
                            deploy_group,
                            cluster,
                            instance,
                            elapsed,
                            DeployOutcome.TIMEOUT,
                            rollback_type,
                        )
                _log(
                    service=service,
                    component="deploy",
                    line=compose_timeout_message(
                        remaining_instances,
                        timeout,
                        deploy_group,
                        service,
                        target_version,
                    ),
                    level="event",
                )
                raise TimeoutError
            except asyncio.CancelledError:
                elapsed = time.time() - start_time
                for cluster, instances in remaining_instances.items():
                    for instance in instances:
                        _record_instance_duration(
                            metrics_interface,
                            kube_clusters,
                            service,
                            deploy_group,
                            cluster,
                            instance,
                            elapsed,
                            DeployOutcome.CANCELLED,
                            rollback_type,
                        )
                # Wait for all the tasks to finish before closing out the ThreadPoolExecutor, to avoid RuntimeError('cannot schedule new futures after shutdown')
                for coro in instance_done_futures:
                    coro.cancel()
                    try:
                        await coro
                    except asyncio.CancelledError:
                        pass
                raise
            else:
                sys.stdout.flush()
                if progress is not None:
                    progress.percent = 100.0
                    progress.waiting_on = None
                return 0
            finally:
                periodically_update_progressbar_task.cancel()


def compose_timeout_message(
    remaining_instances: Mapping[str, Collection[str]],
    timeout: float,
    deploy_group: str,
    service: str,
    version: DeploymentVersion,
) -> str:
    paasta_status = []
    paasta_logs = []
    for cluster, instances in sorted(remaining_instances.items()):
        if instances:
            joined_instances = ",".join(instances)
            paasta_status.append(
                "paasta status -c {cluster} -s {service} -i {instances}".format(
                    cluster=cluster, service=service, instances=joined_instances
                )
            )
            paasta_logs.append(
                "paasta logs -c {cluster} -s {service} -i {instances} -C deploy -l 1000".format(
                    cluster=cluster, service=service, instances=joined_instances
                )
            )

    return (
        "\n\nTimed out after {timeout} seconds, waiting for {service} "
        "in {deploy_group} to be deployed by PaaSTA.\n"
        "This probably means the deploy hasn't succeeded. The new service "
        "might not be healthy or one or more clusters could be having issues.\n\n"
        "To debug, follow steps in {stuck_bounce_runbook}, "
        "or try running the following to see the status of instances we tried to deploy:\n\n"
        "  {status_commands}\n\n  {logs_commands}"
        "\n\nIf the service is known to be slow to start you may wish to "
        "increase the timeout on this step.\n"
        "To wait a little longer run:\n\n"
        "  paasta wait-for-deployment -s {service} -l {deploy_group} -c {git_sha}{image_arg}".format(
            timeout=timeout,
            deploy_group=deploy_group,
            service=service,
            git_sha=version.sha,
            image_arg=f" --image-version {version.image_version}"
            if version.image_version
            else "",
            status_commands="\n  ".join(paasta_status),
            logs_commands="\n  ".join(paasta_logs),
            stuck_bounce_runbook=os.environ.get(
                "STUCK_BOUNCE_RUNBOOK",
                DEFAULT_STUCK_BOUNCE_RUNBOOK,
            ),
        )
    )


class NoSuchCluster(Exception):
    """To be raised by wait_for_deployment() when a service has a
    kubernetes config for a cluster that is not listed in /etc/paasta/api_endpoints.json.
    """

    pass
