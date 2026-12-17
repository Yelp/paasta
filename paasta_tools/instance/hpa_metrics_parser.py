from typing import Optional

from kubernetes.client import V2HorizontalPodAutoscaler
from kubernetes.client import V2MetricTarget
from kubernetes.client import V2MetricValueStatus
from kubernetes.client import V2ObjectMetricStatus
from kubernetes.client import V2ResourceMetricSource
from kubernetes.client import V2ResourceMetricStatus
from mypy_extensions import TypedDict


class HPAMetricsDict(TypedDict, total=False):
    name: str
    target_value: str
    current_value: str


class HPAMetricsParser:
    def __init__(
        self, hpa: Optional[V2HorizontalPodAutoscaler], *, for_display: bool = False
    ) -> None:
        self._cpu_target_type: Optional[str] = None
        if for_display and hpa is not None:
            for metric in hpa.spec.metrics or []:
                if metric.type == "Resource" and metric.resource.name == "cpu":
                    self._cpu_target_type = metric.resource.target.type
                    break

    def parse_target(self, metric) -> HPAMetricsDict:
        """
        Parse target metrics.
        """
        metric_spec = getattr(metric, metric.type.lower())
        status: HPAMetricsDict = {}
        switchers = {
            "Pods": self.parse_pod_metric,
            "External": self.parse_external_metric,
            "Resource": self.parse_resource_metric,
            "Object": self.parse_object_metric,
        }
        switchers[metric.type](metric_spec, status)
        status["target_value"] = (
            str(status["target_value"]) if status["target_value"] else "N/A"
        )
        return status

    def parse_current(self, metric) -> Optional[HPAMetricsDict]:
        """
        Parse current metrics
        """
        status: HPAMetricsDict = {}

        # Sometimes, when the custom metrics adapter is having a bad day, we get metric = {"type": ""}
        # Try to gracefully handle that.
        try:
            metric_spec = getattr(metric, metric.type.lower())
        except AttributeError:
            return None

        switchers = {
            "Pods": self.parse_pod_metric_current,
            "External": self.parse_external_metric_current,
            "Resource": self.parse_resource_metric_current,
            "Object": self.parse_object_metric_current,
        }
        switchers[metric.type](metric_spec, status)
        status["current_value"] = (
            str(status["current_value"]) if status["current_value"] else "N/A"
        )
        return status

    def parse_external_metric(self, metric_spec, status: HPAMetricsDict):
        status["name"] = metric_spec.metric.name
        status["target_value"] = (
            metric_spec.target.average_value
            if getattr(metric_spec.target, "average_value")
            else metric_spec.target.value
        )

    def parse_external_metric_current(self, metric_spec, status: HPAMetricsDict):
        status["name"] = metric_spec.metric.name
        status["current_value"] = (
            metric_spec.current.average_value
            if getattr(metric_spec.current, "average_value")
            else metric_spec.current.value
        )

    def parse_pod_metric(self, metric_spec, status: HPAMetricsDict):
        status["name"] = metric_spec.metric.name
        status["target_value"] = metric_spec.target.average_value

    def parse_pod_metric_current(self, metric_spec, status: HPAMetricsDict):
        status["name"] = metric_spec.metric.name
        status["current_value"] = metric_spec.current.average_value

    def _resource_value(
        self, name: str, value: V2MetricTarget | V2MetricValueStatus
    ) -> str:
        if name == "cpu" and self._cpu_target_type == "Utilization":
            utilization = value.average_utilization
            return f"{utilization}%" if utilization is not None else "N/A"
        if name == "cpu" and self._cpu_target_type == "AverageValue":
            return (
                str(value.average_value) if value.average_value is not None else "N/A"
            )
        raw_value = value.average_value or value.average_utilization
        return str(raw_value) if raw_value else "N/A"

    def parse_resource_metric(
        self, metric_spec: V2ResourceMetricSource, status: HPAMetricsDict
    ) -> None:
        status["name"] = metric_spec.name
        status["target_value"] = self._resource_value(
            metric_spec.name, metric_spec.target
        )

    def parse_resource_metric_current(
        self, metric_spec: V2ResourceMetricStatus, status: HPAMetricsDict
    ) -> None:
        status["name"] = metric_spec.name
        status["current_value"] = self._resource_value(
            metric_spec.name, metric_spec.current
        )

    def parse_object_metric(
        self, metric_spec: V2ObjectMetricStatus, status: HPAMetricsDict
    ) -> None:
        status["name"] = metric_spec.metric.name
        status["target_value"] = (
            metric_spec.target.average_value
            if getattr(metric_spec.target, "average_value")
            else metric_spec.target.value
        )

    def parse_object_metric_current(
        self, metric_spec: V2ObjectMetricStatus, status: HPAMetricsDict
    ) -> None:
        status["name"] = metric_spec.metric.name
        status["current_value"] = (
            metric_spec.current.average_value
            if getattr(metric_spec.current, "average_value")
            else metric_spec.current.value
        )
