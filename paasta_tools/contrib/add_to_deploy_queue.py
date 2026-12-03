#!/usr/bin/env python
"""Manually add one Kubernetes service instance to deployd's ZK queue."""
import argparse
import sys
import time
from typing import Optional
from typing import Sequence

from kazoo.client import KazooClient

from paasta_tools.deployd.common import SUPPORTED_INSTANCE_TYPES
from paasta_tools.deployd.common import ServiceInstance
from paasta_tools.deployd.queue import ZKDelayDeadlineQueue
from paasta_tools.utils import NoConfigurationForServiceError
from paasta_tools.utils import PaastaColors
from paasta_tools.utils import get_service_instance_list_no_cache
from paasta_tools.utils import load_system_paasta_config


def parse_args(
    default_bounce_by_delay_secs: float,
    argv: Optional[Sequence[str]] = None,
) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Add a Kubernetes service instance to deployd's ZK queue",
    )
    parser.add_argument(
        "--bounce-by-delay-secs",
        help="Seconds before this entry is considered late. Default: %(default)s",
        dest="bounce_by_delay_secs",
        type=float,
        default=default_bounce_by_delay_secs,
    )
    parser.add_argument("-d", "--soa-dir", default=None, help="SOA config directory")
    parser.add_argument("-c", "--cluster", default=None, help="PaaSTA cluster")
    parser.add_argument(
        "-t",
        "--instance-type",
        choices=SUPPORTED_INSTANCE_TYPES,
        default=None,
        help="Instance type (default: deployd_instance_type or eks)",
    )
    parser.add_argument(
        "--eks",
        dest="instance_type",
        action="store_const",
        const="eks",
        help="Enqueue an EKS instance (equivalent to --instance-type=eks)",
    )
    parser.add_argument(
        "service_instance", help="The service.instance to add to the deploy queue"
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    system_paasta_config = load_system_paasta_config()
    args = parse_args(system_paasta_config.get_deployd_default_bounce_deadline(), argv)
    if not system_paasta_config.get_deployd_use_zk_queue():
        print(
            PaastaColors.red(
                "Manual enqueue requires deployd_use_zk_queue=true; an "
                "in-memory queue cannot be accessed by this command."
            ),
            file=sys.stderr,
        )
        return 2

    cluster = args.cluster or system_paasta_config.get_cluster()
    soa_dir = args.soa_dir or system_paasta_config.get_deployd_soa_dir()
    instance_type = (
        args.instance_type or system_paasta_config.get_deployd_instance_type()
    )
    service, separator, instance = args.service_instance.partition(".")
    if not separator or not service or not instance:
        print(PaastaColors.red("Expected SERVICE.INSTANCE"), file=sys.stderr)
        return 2

    try:
        configured_instances = get_service_instance_list_no_cache(
            service=service,
            cluster=cluster,
            instance_type=instance_type,
            soa_dir=soa_dir,
        )
    except NoConfigurationForServiceError as error:
        print(PaastaColors.red(str(error)), file=sys.stderr)
        return 1
    if (service, instance) not in configured_instances:
        print(
            PaastaColors.red(
                f"{service}.{instance} is not a configured {instance_type} "
                f"instance in cluster {cluster}."
            ),
            file=sys.stderr,
        )
        return 1

    now = time.time()
    service_instance = ServiceInstance(
        service=service,
        instance=instance,
        bounce_by=now + args.bounce_by_delay_secs,
        wait_until=now,
        watcher="manually_added",
        enqueue_time=now,
        bounce_start_time=now,
        instance_type=instance_type,
    )

    zk_client = KazooClient(hosts=system_paasta_config.get_zk_hosts())
    zk_client.start()
    try:
        queue = ZKDelayDeadlineQueue(
            client=zk_client,
            path=system_paasta_config.get_deployd_zk_queue_path(),
        )
        queue.put(service_instance)
    finally:
        zk_client.stop()
        zk_client.close()

    print(
        f"Enqueued {service}.{instance} ({instance_type}) in {cluster} "
        "for on-demand reconciliation."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
