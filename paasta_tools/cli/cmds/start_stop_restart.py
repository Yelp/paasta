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
import argparse
import asyncio
import concurrent.futures
import datetime
import functools
import math
import socket
import sys
from typing import Dict
from typing import FrozenSet
from typing import List
from typing import Literal
from typing import NamedTuple
from typing import Optional

import choice

from paasta_tools import remote_git
from paasta_tools import utils
from paasta_tools.api.client import PaastaOApiClient
from paasta_tools.api.client import get_paasta_oapi_client
from paasta_tools.cli.cmds.mark_for_deployment import DEFAULT_DEPLOYMENT_TIMEOUT
from paasta_tools.cli.cmds.mark_for_deployment import WAIT_FOR_INSTANCE_CLASSES
from paasta_tools.cli.cmds.mark_for_deployment import can_user_deploy_service
from paasta_tools.cli.cmds.status import add_instance_filter_arguments
from paasta_tools.cli.cmds.status import apply_args_filters
from paasta_tools.cli.utils import get_instance_config
from paasta_tools.cli.utils import get_paasta_oapi_client_with_auth
from paasta_tools.cli.utils import issue_state_change_for_service_shim
from paasta_tools.cli.utils import parse_error
from paasta_tools.deployment_utils import get_deploy_info
from paasta_tools.flink_tools import FlinkDeploymentConfig
from paasta_tools.generate_deployments_for_service import get_latest_deployment_tag
from paasta_tools.kubernetes_tools import KubernetesDeploymentConfig
from paasta_tools.long_running_service_tools import LongRunningServiceConfig
from paasta_tools.paastaapi.exceptions import ApiException
from paasta_tools.utils import DEFAULT_SOA_DIR
from paasta_tools.utils import InstanceConfig
from paasta_tools.utils import PaastaColors
from paasta_tools.utils import load_system_paasta_config


def add_subparser(subparsers):
    for command, lower, upper, cmd_func in [
        ("start", "start or restart", "Start or restart", paasta_start),
        ("restart", "start or restart", "Start or restart", paasta_restart),
        ("stop", "stop", "Stop", paasta_stop),
    ]:
        status_parser = subparsers.add_parser(
            command,
            help="%ss a PaaSTA service in a graceful way." % upper,
            description=(
                "%ss a PaaSTA service in a graceful way. This uses the Git control plane."
                % upper
            ),
            epilog=(
                "This command uses Git, and assumes access and authorization to the Git repo "
                "for the service is available."
            ),
        )
        add_instance_filter_arguments(status_parser, verb=lower)
        status_parser.add_argument(
            "-d",
            "--soa-dir",
            dest="soa_dir",
            metavar="SOA_DIR",
            default=DEFAULT_SOA_DIR,
            help="define a different soa config directory",
        )
        status_parser.add_argument(
            "--wait",
            dest="block",
            action="store_true",
            default=False,
            help="Set to poll paasta and wait for the %s to finish, "
            "the default strategy is to %s and exit straightaway" % (command, command),
        )
        status_parser.add_argument(
            "-t",
            "--timeout",
            dest="timeout",
            type=int,
            default=DEFAULT_DEPLOYMENT_TIMEOUT,
            help=(
                "Time in seconds to wait when using --wait. "
                "If the timeout is exceeded we return 1. "
                "Default is %(default)s seconds."
            ),
        )
        status_parser.add_argument(
            "--polling-interval",
            dest="polling_interval",
            type=float,
            default=None,
            help="How long to wait between each time we check to see if an instance is done.",
        )

        if command == "restart":
            status_parser.add_argument(
                "--replica",
                dest="replica",
                metavar="POD_NAME",
                help="Restart only a specific replica (pod) instead of the entire service instance. "
                "Provide the full pod name (e.g., 'myservice-main-12345abcde-xyz67'). "
                "Only works with Kubernetes-based deployments currently.",
            )
            status_parser.add_argument(
                "--force",
                dest="force",
                action="store_true",
                help="Force immediate deletion (grace_period_seconds=0) instead of graceful termination. "
                "Only applies when used with --replica.",
            )

        status_parser.set_defaults(command=cmd_func)


def print_kubernetes_message(desired_state):
    if desired_state == "start":
        print(
            "This service will soon be gracefully started/restarted, replacing old instances according "
            "to the bounce method chosen in soa-configs. "
        )
    elif desired_state == "stop":
        print(
            "This service will be gracefully stopped soon. It will be started back up again on the next deploy.\n"
            "To stop this service permanently. Set this in the soa-configs definition:\n"
            "\n"
            "    instances: 0\n"
        )


def print_flink_message(desired_state):
    if desired_state == "start":
        print("'Start' will tell Flink operator to start the cluster.")
    elif desired_state == "stop":
        print(
            "'Stop' will put Flink cluster in stopping mode, it may"
            "take some time before shutdown is completed."
        )
    elif desired_state == "restart":
        print(
            "'Restart' will tell the Flink operator to stop and start the cluster. "
            "This may take some time to complete."
        )


def confirm_to_continue(cluster_service_instances, desired_state):
    print(f"You are about to {desired_state} the following instances:")
    print("Either --instances or --clusters not specified. Asking for confirmation.")
    i_count = 0
    for cluster, services_instances in cluster_service_instances:
        for service, instances in services_instances.items():
            for instance in instances.keys():
                print(f"cluster = {cluster}, instance = {instance}")
                i_count += 1
    if sys.stdin.isatty():
        return choice.Binary(
            f"Are you sure you want to {desired_state} these {i_count} instances?",
            False,
        ).ask()
    return True


REMOTE_REFS: Dict[str, List[str]] = {}


def get_remote_refs(service, soa_dir):
    if service not in REMOTE_REFS:
        REMOTE_REFS[service] = remote_git.list_remote_refs(
            utils.get_git_url(service, soa_dir)
        )
    return REMOTE_REFS[service]


class StateChangeTarget(NamedTuple):
    cluster: str
    service: str
    instance: str
    instance_config: LongRunningServiceConfig
    desired_state: Literal["start", "stop"]
    previous_shas: FrozenSet[str]


def _target_name(target: StateChangeTarget) -> str:
    return f"{target.service}.{target.instance} in {target.cluster}"


def _get_api_client(cluster: str) -> Optional[PaastaOApiClient]:
    api = get_paasta_oapi_client(cluster=cluster)
    if not api:
        print(f"Couldn't reach the PaaSTA api for {cluster}!")
    return api


def get_active_config_shas(
    service: str,
    instance: str,
    cluster: str,
    api: Optional[PaastaOApiClient] = None,
) -> Optional[FrozenSet[str]]:
    if api is None:
        api = _get_api_client(cluster)
        if not api:
            return None
    try:
        status = api.service.bounce_status_instance(service=service, instance=instance)
    except api.api_error as e:
        print(
            f"Error getting bounce status of {service}.{instance} from PaaSTA API "
            f"for {cluster}: {e.status} {e.reason}"
        )
        return None
    if not status:  # 204 - not a bounceable instance
        return frozenset()
    return frozenset(config_sha for _, _, config_sha in status.active_versions)


def _make_wait_target(
    service_config: InstanceConfig,
    cluster: str,
    desired_state: str,
) -> Optional[StateChangeTarget]:
    """Returns None if we can't wait on this instance."""
    inst_str = f"{service_config.service}.{service_config.instance} in {cluster}"
    if not (
        isinstance(service_config, tuple(WAIT_FOR_INSTANCE_CLASSES))
        and isinstance(service_config, LongRunningServiceConfig)
    ):
        print(
            PaastaColors.yellow(
                f"--wait is not supported for {inst_str}; not waiting for it."
            )
        )
        return None
    target_state: Literal["start", "stop"]
    if desired_state == "start":
        target_state = "start"
    elif desired_state == "stop":
        target_state = "stop"
    else:
        raise ValueError(f"Unexpected desired_state {desired_state}")
    previous_shas = get_active_config_shas(
        service_config.service, service_config.instance, cluster
    )
    if previous_shas is None:
        print(
            PaastaColors.red(
                f"Couldn't get the current state of {inst_str} from the PaaSTA API; "
                "won't be able to wait for it."
            )
        )
        return None
    return StateChangeTarget(
        cluster=cluster,
        service=service_config.service,
        instance=service_config.instance,
        instance_config=service_config,
        desired_state=target_state,
        previous_shas=previous_shas,
    )


def check_if_state_change_is_done(
    target: StateChangeTarget,
    api: Optional[PaastaOApiClient] = None,
) -> bool:
    inst_str = _target_name(target)
    if api is None:
        api = _get_api_client(target.cluster)
        if not api:
            return False

    try:
        status = api.service.bounce_status_instance(
            service=target.service, instance=target.instance
        )
    except api.api_error as e:
        if e.status == 599:
            print(
                f"Temporary issue fetching status of {inst_str}. Will retry on next poll interval."
            )
        else:
            print(
                f"Error getting bounce status of {inst_str} from PaaSTA API: "
                f"{e.status} {e.reason}"
            )
        return False

    if not status:  # 204 - instance is not bounceable
        print(f"{inst_str} is not a bounceable instance. Not waiting for it.")
        return True

    if target.desired_state == "stop":
        if status.desired_state != "stop":
            print(f"  {inst_str} hasn't picked up the stop yet")
            return False
        if status.running_instance_count > 0:
            print(
                f"  {inst_str} is stopping; {status.running_instance_count} replicas still up"
            )
            return False
        print(f"Complete: {inst_str} is stopped")
        return True

    if status.desired_state != "start":
        print(f"  {inst_str} hasn't picked up the start yet")
        return False

    active_config_shas = {config_sha for _, _, config_sha in status.active_versions}
    if not active_config_shas:
        if status.expected_instance_count == 0:
            print(f"Complete: {inst_str} has 0 instances configured")
            return True
        print(f"  {inst_str} has no running versions yet")
        return False
    if active_config_shas & target.previous_shas:
        print(f"  {inst_str} hasn't finished bouncing; old versions still running")
        return False
    if len(active_config_shas) > 1:
        print(
            f"  {inst_str} is still bouncing; multiple versions running: "
            f"{sorted(active_config_shas)}"
        )
        return False

    if status.expected_instance_count == 0:
        print(f"Complete: {inst_str} has 0 instances configured")
        return True

    if status.deploy_status not in {"Running", "Deploying", "Waiting"}:
        print(
            f"  {inst_str} isn't running yet; it is in the state: {status.deploy_status}"
        )
        return False

    required_instance_count = int(
        math.ceil(
            target.instance_config.get_bounce_margin_factor()
            * status.expected_instance_count
        )
    )
    if required_instance_count > status.running_instance_count:
        print(
            f"  {inst_str} has only {status.running_instance_count} replicas up, "
            f"below the required minimum of {required_instance_count}"
        )
        return False

    print(
        f"Complete: {inst_str} is running {status.running_instance_count} replicas "
        "of the new version"
    )
    return True


async def wait_until_state_change_is_done(
    executor: concurrent.futures.Executor,
    target: StateChangeTarget,
    polling_interval: float,
) -> StateChangeTarget:
    loop = asyncio.get_running_loop()
    while not await loop.run_in_executor(
        executor, functools.partial(check_if_state_change_is_done, target)
    ):
        await asyncio.sleep(polling_interval)
    return target


async def wait_for_state_change(
    targets: List[StateChangeTarget],
    timeout: float,
    polling_interval: Optional[float] = None,
) -> None:
    """Raises TimeoutError if targets aren't done within `timeout`."""
    if not targets:
        return

    system_paasta_config = load_system_paasta_config()
    if polling_interval is None:
        polling_interval = (
            system_paasta_config.get_mark_for_deployment_default_polling_interval()
        )
    max_workers = system_paasta_config.get_mark_for_deployment_max_polling_threads()

    print(f"Waiting for {len(targets)} instance(s) to reach their desired state...")
    remaining = {_target_name(t) for t in targets}
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [
            asyncio.ensure_future(
                wait_until_state_change_is_done(executor, target, polling_interval)
            )
            for target in targets
        ]
        try:
            for coro in asyncio.as_completed(futures, timeout=timeout):
                done_target = await coro
                remaining.discard(_target_name(done_target))
                print(f"{len(targets) - len(remaining)}/{len(targets)} instances done")
        except asyncio.TimeoutError:
            print(
                PaastaColors.red(
                    f"Timed out after {timeout} seconds waiting for: "
                    + ", ".join(sorted(remaining))
                )
            )
            raise TimeoutError
        finally:
            for future in futures:
                future.cancel()


def paasta_start_or_stop(args: argparse.Namespace, desired_state: str) -> int:
    """Requests a change of state to start or stop given branches of a service."""
    soa_dir = args.soa_dir

    pargs = apply_args_filters(args)
    if len(pargs) == 0:
        return 1

    affected_services = {
        s for service_list in pargs.values() for s in service_list.keys()
    }
    if len(affected_services) > 1:
        print(
            PaastaColors.red("Warning: trying to start/stop/restart multiple services:")
        )

        for cluster, services_instances in pargs.items():
            print("Cluster %s:" % cluster)
            for service, instances in services_instances.items():
                print("    Service %s:" % service)
                print("        Instances %s" % ",".join(instances.keys()))

        if sys.stdin.isatty():
            confirm = choice.Binary("Are you sure you want to continue?", False).ask()
        else:
            confirm = False
        if not confirm:
            print()
            print("exiting")
            return 1

    if not all(
        [
            can_user_deploy_service(get_deploy_info(service, soa_dir), service)
            for service in affected_services
        ]
    ):
        print(PaastaColors.red("Exiting due to missing deploy permissions"))
        return 1

    invalid_deploy_groups = []
    kubernetes_message_printed = False
    affected_flinks = []
    wait_targets: List[StateChangeTarget] = []
    unverifiable_instances: List[str] = []

    if args.clusters is None or args.instances is None:
        if confirm_to_continue(pargs.items(), desired_state) is False:
            print()
            print("exiting")
            return 1

    for cluster, services_instances in pargs.items():
        for service, instances in services_instances.items():
            for instance in instances.keys():
                service_config = get_instance_config(
                    service=service,
                    cluster=cluster,
                    instance=instance,
                    soa_dir=soa_dir,
                    load_deployments=False,
                )
                if isinstance(service_config, FlinkDeploymentConfig):
                    affected_flinks.append(service_config)
                    continue

                try:
                    remote_refs = get_remote_refs(service, soa_dir)
                except remote_git.LSRemoteException as e:
                    msg = (
                        "Error talking to the git server: %s\n"
                        "This PaaSTA command requires access to the git server to operate.\n"
                        "The git server may be down or not reachable from here.\n"
                        "Try again from somewhere where the git server can be reached, "
                        "like your developer environment."
                    ) % str(e)
                    print(msg)
                    return 1

                deploy_group = service_config.get_deploy_group()
                (deploy_tag, _, _) = get_latest_deployment_tag(
                    remote_refs, deploy_group
                )

                if deploy_tag not in remote_refs:
                    invalid_deploy_groups.append(deploy_group)
                else:
                    force_bounce = utils.format_timestamp(datetime.datetime.utcnow())
                    if (
                        isinstance(service_config, KubernetesDeploymentConfig)
                        and not kubernetes_message_printed
                    ):
                        print_kubernetes_message(desired_state)
                        kubernetes_message_printed = True

                    # "restart" is just "start" with
                    # a new force_bounce timestamp — paasta only knows start/stop and will restart since force_bounce has changed
                    git_desired_state = (
                        "start" if desired_state == "restart" else desired_state
                    )
                    if args.block:
                        target = _make_wait_target(
                            service_config, cluster, git_desired_state
                        )
                        if target is None:
                            unverifiable_instances.append(
                                f"{service}.{instance} in {cluster}"
                            )
                        else:
                            wait_targets.append(target)
                    issue_state_change_for_service_shim(
                        service_config=service_config,
                        force_bounce=force_bounce,
                        desired_state=git_desired_state,
                    )

    return_val = 0

    # TODO: Refactor to discover if set_state is available for given
    #       instance_type in API
    if affected_flinks:
        print_flink_message(desired_state)

        system_paasta_config = load_system_paasta_config()
        for service_config in affected_flinks:
            cluster = service_config.cluster
            service = service_config.service
            instance = service_config.instance
            client = get_paasta_oapi_client(
                cluster=cluster,
                system_paasta_config=system_paasta_config,
            )
            if not client:
                print("Cannot get a paasta-api client")
                exit(1)

            try:
                client.service.instance_set_state(
                    service=service,
                    instance=instance,
                    desired_state=desired_state,
                )
            except client.api_error as exc:
                print(exc.reason)
                return 1

            return_val = 0

    if invalid_deploy_groups:
        print(f"No deploy tags found for {', '.join(invalid_deploy_groups)}.")
        print(f"Has {service} been deployed there yet?")
        return_val = 1

    if args.block:
        if affected_flinks:
            print(
                "--wait is not supported for flink instances; not waiting for: "
                + ", ".join(
                    f"{c.service}.{c.instance} in {c.cluster}" for c in affected_flinks
                )
            )
        try:
            asyncio.run(
                wait_for_state_change(
                    wait_targets,
                    timeout=args.timeout,
                    polling_interval=args.polling_interval,
                )
            )
        except (KeyboardInterrupt, TimeoutError):
            print(PaastaColors.red(f"Gave up waiting for {desired_state} to finish."))
            return 1
        if unverifiable_instances:
            print(
                PaastaColors.red(
                    f"Couldn't verify that {desired_state} finished for: "
                    + ", ".join(unverifiable_instances)
                )
            )
            return_val = 1

    return return_val


def paasta_start(args):
    return paasta_start_or_stop(args, "start")


def paasta_restart(args):
    # Handle single replica restart
    if args.replica:
        if args.block:
            print(PaastaColors.red("--wait is not supported together with --replica."))
            return 1
        return paasta_restart_replica(args)

    return paasta_start_or_stop(args, "restart")


PAASTA_STOP_UNDERSPECIFIED_ARGS_MESSAGE = PaastaColors.red(
    "paasta stop requires explicit specification of cluster, service, and instance."
)


def paasta_stop(args):
    if not args.clusters:
        print(PAASTA_STOP_UNDERSPECIFIED_ARGS_MESSAGE)
        return 1
    elif not args.service_instance and not (args.service and args.instances):
        print(PAASTA_STOP_UNDERSPECIFIED_ARGS_MESSAGE)
        return 1
    return paasta_start_or_stop(args, "stop")


def paasta_restart_replica(args: argparse.Namespace) -> int:
    """Restart a specific replica (pod) by deleting it and letting Kubernetes create a replacement."""
    # Validate required arguments
    pargs = apply_args_filters(args)
    if len(pargs) == 0:
        return 1

    # For replica restart, we need exactly one service/instance/cluster combination
    if len(pargs) > 1:
        print(
            PaastaColors.red("Error: --replica can only be used with a single cluster.")
        )
        return 1

    (cluster,) = pargs.keys()
    services_instances = pargs[cluster]

    if len(services_instances) > 1:
        print(
            PaastaColors.red("Error: --replica can only be used with a single service.")
        )
        return 1

    service = list(services_instances.keys())[0]
    instances = services_instances[service]

    if len(instances) > 1:
        print(
            PaastaColors.red(
                "Error: --replica can only be used with a single instance."
            )
        )
        return 1

    instance = list(instances.keys())[0]
    replica_name = args.replica
    soa_dir = args.soa_dir

    service_config = get_instance_config(
        service=service,
        cluster=cluster,
        instance=instance,
        soa_dir=soa_dir,
        load_deployments=False,
    )

    if not isinstance(service_config, KubernetesDeploymentConfig):
        print(
            PaastaColors.red(
                f"Error: --replica only works with Kubernetes deployments. "
                f"Instance {service}.{instance} is not a Kubernetes deployment."
            )
        )
        return 1

    # TODO: Remove once OPA rules are configured, and leave it only to API side authz
    if not can_user_deploy_service(get_deploy_info(service, soa_dir), service):
        print(PaastaColors.red("Exiting due to missing deploy permissions"))
        return 1

    # Log the action for audit trail
    user = utils.get_username()
    host = socket.getfqdn()
    line = f"Issued request to restart replica '{replica_name}' of {service}.{instance} by {user}@{host}"
    utils._log(
        service=service,
        level="event",
        cluster=cluster,
        instance=instance,
        component="deploy",
        line=line,
    )
    utils._log_audit(
        action="restart_replica",
        service=service,
        cluster=cluster,
        instance=instance,
    )

    system_paasta_config = load_system_paasta_config()

    # We will restrict who can restart replicas in OPA, typically for service owners
    client = get_paasta_oapi_client_with_auth(
        cluster=cluster,
        system_paasta_config=system_paasta_config,
    )

    if not client:
        print("Cannot get a paasta-api client")
        return 1

    try:
        client.service.instance_replica_restart(
            service=service,
            instance=instance,
            replica_name=replica_name,
            force=args.force,
        )

        print(
            PaastaColors.green(
                f"✓ Successfully initiated restart of replica '{replica_name}'"
            )
        )
        print(f"  Service: {service}")
        print(f"  Instance: {instance}")
        print(f"  Cluster: {cluster}")
        print(f"  Replica: {replica_name}")

        return 0

    except ApiException as e:
        error_msg = parse_error(e.body)
        if e.status == 401:
            print(
                PaastaColors.red(
                    "Error: Authentication failed. You may not have permission to restart replicas for this service."
                )
            )
        elif e.status == 403:
            print(
                PaastaColors.red(
                    f"Error: Access denied. You do not have permission to restart replicas for {service}.{instance}."
                )
            )
        elif e.status == 404:
            print(
                PaastaColors.red(
                    f"Error: Replica '{replica_name}' not found in {service}.{instance}. "
                    f"Please check the replica name and try again."
                )
            )
        elif e.status == 500:
            print(
                PaastaColors.red(
                    f"Error: Server error while restarting replica: {error_msg}"
                )
            )
        else:
            print(
                PaastaColors.red(
                    f"Error from PaaSTA API while restarting replica: {error_msg}"
                )
            )
        return 1
    except Exception as exc:
        # Catch any other unexpected errors
        print(PaastaColors.red(f"Unexpected error: {str(exc)}"))

        return 1
