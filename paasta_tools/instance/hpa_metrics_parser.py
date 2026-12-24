from typing import Optional

from kubernetes.client import V2MetricStatus
from kubernetes.client import V2ObjectMetricStatus
from kubernetes.client import V2ResourceMetricSource
from kubernetes.client import V2ResourceMetricStatus
from mypy_extensions import TypedDict


class HPAMetricsDict(TypedDict, total=False):
    name: str
    target_value: str
    current_value: str
    target_utilization_percent: int
    current_utilization_percent: int


class HPAMetricsParser:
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

    def parse_current(
        self, metric: Optional[V2MetricStatus]
    ) -> Optional[HPAMetricsDict]:
        switchers = {
            "Pods": self.parse_pod_metric_current,
            "External": self.parse_external_metric_current,
            "Resource": self.parse_resource_metric_current,
            "Object": self.parse_object_metric_current,
        }
        metric_type = getattr(metric, "type", None)
        if metric_type not in switchers:
            return None
        metric_spec = getattr(metric, metric_type.lower(), None)
        if getattr(metric_spec, "current", None) is None:
            return None
        status: HPAMetricsDict = {}
        switchers[metric_type](metric_spec, status)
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

    def parse_resource_metric(
        self, metric_spec: V2ResourceMetricSource, status: HPAMetricsDict
    ) -> None:
        target = metric_spec.target
        status["name"] = metric_spec.name
        status["target_value"] = target.average_value or target.average_utilization
        if target.type == "Utilization" and target.average_utilization is not None:
            status["target_utilization_percent"] = target.average_utilization

    def parse_resource_metric_current(
        self, metric_spec: V2ResourceMetricStatus, status: HPAMetricsDict
    ) -> None:
        current = metric_spec.current
        status["name"] = metric_spec.name
        status["current_value"] = current.average_value or current.average_utilization
        if current.average_utilization is not None:
            status["current_utilization_percent"] = current.average_utilization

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
