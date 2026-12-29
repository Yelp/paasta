import time

from paasta_tools.deployd.common import SUPPORTED_INSTANCE_TYPES
from paasta_tools.deployd.common import DelayDeadlineQueueProtocol
from paasta_tools.deployd.common import PaastaThread
from paasta_tools.deployd.common import ReconcileTimers
from paasta_tools.deployd.common import ServiceInstance
from paasta_tools.deployd.common import exponential_back_off
from paasta_tools.kubernetes_tools import KubeClient
from paasta_tools.kubernetes_tools import ensure_namespace
from paasta_tools.metrics.metrics_lib import BaseMetrics
from paasta_tools.setup_kubernetes_job import get_hpa_overrides
from paasta_tools.setup_kubernetes_job import get_kubernetes_deployment_config
from paasta_tools.setup_kubernetes_job import get_service_instances_with_valid_names
from paasta_tools.setup_kubernetes_job import setup_kube_deployments
from paasta_tools.utils import DEFAULT_SOA_DIR
from paasta_tools.utils import SystemPaastaConfig
from paasta_tools.utils import compose_job_id


class PaastaDeployWorker(PaastaThread):
    """Consume queue entries and reconcile exactly one Kubernetes instance."""

    def __init__(
        self,
        worker_number: int,
        instances_to_bounce: DelayDeadlineQueueProtocol,
        config: SystemPaastaConfig,
        metrics_provider: BaseMetrics,
        soa_dir: str = DEFAULT_SOA_DIR,
    ) -> None:
        super().__init__()
        self.daemon = True
        self.name = f"Worker{worker_number}"
        self.instances_to_bounce = instances_to_bounce
        self.metrics = metrics_provider
        self.config = config
        self.cluster = self.config.get_cluster()
        self.soa_dir = soa_dir
        self.busy = False
        self.setup()

    def setup(self) -> None:
        # Kubernetes clients are not shared between worker threads.
        self.kube_client = KubeClient()
        self.max_failures = self.config.get_deployd_max_service_instance_failures()

    def setup_timers(self, service_instance: ServiceInstance) -> ReconcileTimers:
        dimensions = {
            "service": service_instance.service,
            "instance": service_instance.instance,
            "instance_type": service_instance.instance_type,
            "paasta_cluster": self.cluster,
        }
        return ReconcileTimers(
            processed_by_worker=self.metrics.create_timer(
                "processed_by_worker", **dimensions
            ),
            setup_kubernetes=self.metrics.create_timer(
                "setup_kubernetes_timer", **dimensions
            ),
            reconcile_length=self.metrics.create_timer(
                "reconcile_length_timer", **dimensions
            ),
        )

    def run(self) -> None:
        self.log.info(f"{self.name} starting up")
        while True:
            with self.instances_to_bounce.get() as service_instance:
                self.busy = True
                try:
                    self.handle_service_instance(service_instance)
                finally:
                    self.busy = False

    def handle_service_instance(self, service_instance: ServiceInstance) -> None:
        """Reconcile an entry and either consume it or enqueue one retry."""
        try:
            succeeded = self.process_service_instance(service_instance)
        except Exception:
            self.log.exception(
                f"{self.name} failed to reconcile "
                f"{service_instance.service}.{service_instance.instance}"
            )
            succeeded = False

        dimensions = {
            "service": service_instance.service,
            "instance": service_instance.instance,
            "instance_type": service_instance.instance_type,
            "paasta_cluster": self.cluster,
        }
        if succeeded:
            self.metrics.create_counter("reconcile_success", **dimensions).count()
            return

        self.metrics.create_counter("reconcile_failure", **dimensions).count()
        failures = service_instance.failures + 1
        if failures >= self.max_failures:
            self.log.error(
                f"{self.name} dropping {service_instance.service}."
                f"{service_instance.instance} after {failures} failures; "
                "the periodic setup_kubernetes_job reconciliation remains the fallback."
            )
            self.metrics.create_counter("reconcile_dropped", **dimensions).count()
            return

        backoff = exponential_back_off(
            failures=failures,
            factor=self.config.get_deployd_worker_failure_backoff_factor(),
            base=2,
            max_time=self.config.get_deployd_worker_max_backoff(),
        )
        retry_at = time.time() + backoff
        self.log.info(
            f"{self.name} retrying {service_instance.service}."
            f"{service_instance.instance} in {backoff:.1f} seconds "
            f"(failure {failures}/{self.max_failures})."
        )
        self.instances_to_bounce.put(
            service_instance._replace(
                bounce_by=retry_at,
                wait_until=retry_at,
                watcher=self.name,
                failures=failures,
                processed_count=service_instance.processed_count + 1,
                enqueue_time=time.time(),
            )
        )

    def process_service_instance(self, service_instance: ServiceInstance) -> bool:
        if service_instance.instance_type not in SUPPORTED_INSTANCE_TYPES:
            raise ValueError(
                f"Unsupported deployd instance type: {service_instance.instance_type}"
            )

        reconcile_timers = self.setup_timers(service_instance)
        reconcile_timers.processed_by_worker.record(
            max(0, time.time() - service_instance.enqueue_time)
        )
        eks = service_instance.instance_type == "eks"
        service_instance_name = compose_job_id(
            service_instance.service, service_instance.instance
        )
        self.log.info(
            f"{self.name} reconciling {service_instance_name} "
            f"as {service_instance.instance_type}."
        )

        reconcile_timers.setup_kubernetes.start()
        try:
            valid_names = get_service_instances_with_valid_names(
                [service_instance_name]
            )
            if len(valid_names) != 1:
                return False

            configs = get_kubernetes_deployment_config(
                service_instances_with_valid_names=valid_names,
                cluster=self.cluster,
                soa_dir=self.soa_dir,
                eks=eks,
            )
            if not configs:
                return False

            for _, config in configs:
                if config is not None:
                    ensure_namespace(self.kube_client, namespace=config.get_namespace())

            succeeded = setup_kube_deployments(
                kube_client=self.kube_client,
                cluster=self.cluster,
                service_instance_configs_list=configs,
                rate_limit=0,
                soa_dir=self.soa_dir,
                metrics_interface=self.metrics,
                eks=eks,
                hpa_overrides=get_hpa_overrides(self.kube_client),
                # SKJ's cron logs and continues past per-app API errors. A
                # targeted deployd entry must instead fail so it can retry.
                raise_on_error=True,
            )
            succeeded = succeeded and all(ok for ok, _ in configs)
            if succeeded:
                reconcile_timers.reconcile_length.record(
                    max(0, time.time() - service_instance.bounce_start_time)
                )
            return succeeded
        finally:
            reconcile_timers.setup_kubernetes.stop()
