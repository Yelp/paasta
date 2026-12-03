#!/usr/bin/env python
import argparse
import logging
import socket
import time
from queue import Empty
from typing import List
from typing import Optional
from typing import Sequence

import service_configuration_lib

from paasta_tools.deployd.common import SUPPORTED_INSTANCE_TYPES
from paasta_tools.deployd.common import DelayDeadlineQueue
from paasta_tools.deployd.common import DelayDeadlineQueueProtocol
from paasta_tools.deployd.common import PaastaQueue
from paasta_tools.deployd.common import PaastaThread
from paasta_tools.deployd.leader import PaastaLeaderElection
from paasta_tools.deployd.metrics import QueueAndWorkerMetrics
from paasta_tools.deployd.queue import ZKDelayDeadlineQueue
from paasta_tools.deployd.watchers import SoaFileWatcher
from paasta_tools.deployd.workers import PaastaDeployWorker
from paasta_tools.metrics.metrics_lib import get_metrics_interface
from paasta_tools.utils import SystemPaastaConfig
from paasta_tools.utils import ZookeeperPool
from paasta_tools.utils import load_system_paasta_config

DEAD_DEPLOYD_WORKER_MESSAGE = "Detected a dead worker, starting a replacement thread"


class AddHostnameFilter(logging.Filter):
    def __init__(self) -> None:
        super().__init__()
        self.hostname = socket.gethostname()

    def filter(self, record: logging.LogRecord) -> bool:
        record.hostname = self.hostname
        return True


class DeployDaemon(PaastaThread):
    """Run one elected SOA watcher and a pool of local Kubernetes workers."""

    def __init__(
        self,
        config: Optional[SystemPaastaConfig] = None,
        soa_dir: Optional[str] = None,
        cluster: Optional[str] = None,
        instance_type: Optional[str] = None,
    ) -> None:
        super().__init__()
        self.started = False
        self.is_leader = False
        self.daemon = True
        service_configuration_lib.disable_yaml_cache()
        self.config = config or load_system_paasta_config()
        self.soa_dir = soa_dir or self.config.get_deployd_soa_dir()
        self.cluster = cluster or self.config.get_cluster()
        self.instance_type = instance_type or self.config.get_deployd_instance_type()
        if self.instance_type not in SUPPORTED_INSTANCE_TYPES:
            raise ValueError(
                f"deployd instance_type must be one of {SUPPORTED_INSTANCE_TYPES}, "
                f"got {self.instance_type!r}"
            )
        self.setup_logging()
        self.metrics = get_metrics_interface("paasta.deployd")
        self.control = PaastaQueue("ControlQueue")
        self.instances_to_bounce: Optional[DelayDeadlineQueueProtocol] = None
        self.watcher_threads: List[SoaFileWatcher] = []
        self.workers: List[PaastaDeployWorker] = []

    def setup_instances_to_bounce(self) -> None:
        if self.instances_to_bounce is not None:
            return
        if self.config.get_deployd_use_zk_queue():
            self.instances_to_bounce = ZKDelayDeadlineQueue(
                client=self.zk, path=self.config.get_deployd_zk_queue_path()
            )
        else:
            self.instances_to_bounce = DelayDeadlineQueue()

    def setup_logging(self) -> None:
        root_logger = logging.getLogger()
        root_logger.setLevel(getattr(logging, self.config.get_deployd_log_level()))
        handler = logging.StreamHandler()
        handler.addFilter(AddHostnameFilter())
        root_logger.addHandler(handler)
        logging.getLogger("kazoo").setLevel(logging.WARNING)
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s:%(hostname)s:%(levelname)s:%(name)s:%(message)s"
            )
        )

    def run(self) -> None:
        self.log.info("paasta-deployd starting up...")
        startup_counter = self.metrics.create_counter(
            "process_started", paasta_cluster=self.cluster
        )
        startup_counter.count()
        with ZookeeperPool() as self.zk:
            self.setup_instances_to_bounce()
            self.election = PaastaLeaderElection(
                self.zk,
                self.config.get_deployd_leader_path(),
                socket.getfqdn(),
                control=self.control,
            )
            self.log.info("Waiting to become leader")
            self.election.run(self.startup)
            self.log.info("Leadership given up, exiting...")

    @property
    def watcher_threads_enabled(self) -> List[type[SoaFileWatcher]]:
        if "SoaFileWatcher" in self.config.get_disabled_watchers():
            return []
        return [SoaFileWatcher]

    def startup(self) -> None:
        self.is_leader = True
        self.log.info(f"This node is elected as leader {socket.getfqdn()}")
        self.metrics.create_counter(
            "leader_elections", paasta_cluster=self.cluster
        ).count()
        self.setup_instances_to_bounce()
        self.log.info("Starting SOA watcher")
        self.start_watchers()
        # Deliberately no initial full-service enqueue. The existing periodic
        # setup_kubernetes_job cron owns full reconciliation and cleanup.
        self.log.info("Starting worker threads")
        self.start_workers()
        if self.instances_to_bounce is None:
            raise RuntimeError("Deploy queue was not initialized")
        QueueAndWorkerMetrics(
            queue=self.instances_to_bounce,
            workers=self.workers,
            cluster=self.cluster,
            metrics_provider=self.metrics,
        ).start()
        self.started = True
        self.log.info("Startup finished; waiting for targeted changes!")
        try:
            self.main_loop()
        finally:
            self.is_leader = False

    def main_loop(self) -> None:
        while True:
            try:
                message = self.control.get(block=False)
            except Empty:
                message = None
            if message == "ABORT":
                self.log.info("Got ABORT message, main_loop exiting...")
                break
            if not self.all_watchers_running():
                raise RuntimeError("The SOA watcher died; deployd must restart")
            if self.all_workers_dead():
                raise RuntimeError("All deploy workers died; deployd must restart")
            self.check_and_start_workers()
            time.sleep(0.1)

    def all_watchers_running(self) -> bool:
        return all(watcher.is_alive() for watcher in self.watcher_threads)

    def all_workers_dead(self) -> bool:
        return all(not worker.is_alive() for worker in self.workers)

    def check_and_start_workers(self) -> None:
        live_workers = len([worker for worker in self.workers if worker.is_alive()])
        number_of_dead_workers = self.config.get_deployd_number_workers() - live_workers
        for _ in range(number_of_dead_workers):
            self.log.error(DEAD_DEPLOYD_WORKER_MESSAGE)
            worker = PaastaDeployWorker(
                len(self.workers) + 1,
                self.instances_to_bounce,
                self.config,
                self.metrics,
                soa_dir=self.soa_dir,
            )
            worker.start()
            self.workers.append(worker)

    def stop(self) -> None:
        self.control.put("ABORT")

    def start_workers(self) -> None:
        self.workers = []
        for worker_number in range(self.config.get_deployd_number_workers()):
            worker = PaastaDeployWorker(
                worker_number,
                self.instances_to_bounce,
                self.config,
                self.metrics,
                soa_dir=self.soa_dir,
            )
            worker.start()
            self.workers.append(worker)

    def start_watchers(self) -> None:
        """Start watchers and wait until each has entered its event loop."""
        self.watcher_threads = [
            watcher(
                instances_to_bounce=self.instances_to_bounce,
                cluster=self.cluster,
                config=self.config,
                soa_dir=self.soa_dir,
                instance_type=self.instance_type,
            )
            for watcher in self.watcher_threads_enabled
        ]
        for watcher in self.watcher_threads:
            watcher.start()

        attempts = 0
        while attempts < 120:
            if all(watcher.is_ready for watcher in self.watcher_threads):
                return
            self.log.info(
                "Waiting on watchers: %s",
                [w.name for w in self.watcher_threads if not w.is_ready],
            )
            time.sleep(1)
            attempts += 1
        raise RuntimeError("Failed to start all deployd watchers")


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Reconcile changed PaaSTA Kubernetes service instances on demand."
    )
    parser.add_argument("-d", "--soa-dir", default=None, help="SOA config directory")
    parser.add_argument("-c", "--cluster", default=None, help="PaaSTA cluster")
    parser.add_argument(
        "-t",
        "--instance-type",
        choices=SUPPORTED_INSTANCE_TYPES,
        default=None,
        help="Instance type to watch (default: deployd_instance_type or eks)",
    )
    parser.add_argument(
        "--eks",
        dest="instance_type",
        action="store_const",
        const="eks",
        help="Watch EKS instances (equivalent to --instance-type=eks)",
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> None:
    args = parse_args(argv)
    deployd = DeployDaemon(
        soa_dir=args.soa_dir,
        cluster=args.cluster,
        instance_type=args.instance_type,
    )
    deployd.start()
    try:
        while deployd.is_alive():
            time.sleep(0.1)
    except KeyboardInterrupt:
        deployd.stop()
        deployd.join(timeout=5)


if __name__ == "__main__":
    main()
