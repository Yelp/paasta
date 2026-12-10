# coding: utf-8

# flake8: noqa

# import all models into this package
# if you have many models here with many references from one model to another this may
# raise a RecursionError
# to avoid this, import only the models that you directly need like:
# from from paasta_tools.paastaapi.model.pet import Pet
# or import this package, but before doing it, use:
# import sys
# sys.setrecursionlimit(n)

from paasta_tools.paastaapi.model.adhoc_launch_history import AdhocLaunchHistory
from paasta_tools.paastaapi.model.autoscaler_count_msg import AutoscalerCountMsg
from paasta_tools.paastaapi.model.autoscaling_override import AutoscalingOverride
from paasta_tools.paastaapi.model.deploy_queue import DeployQueue
from paasta_tools.paastaapi.model.deploy_queue_service_instance import DeployQueueServiceInstance
from paasta_tools.paastaapi.model.deployment_info import DeploymentInfo
from paasta_tools.paastaapi.model.deployment_rollback_msg import DeploymentRollbackMsg
from paasta_tools.paastaapi.model.deployment_trigger_msg import DeploymentTriggerMsg
from paasta_tools.paastaapi.model.envoy_backend import EnvoyBackend
from paasta_tools.paastaapi.model.envoy_location import EnvoyLocation
from paasta_tools.paastaapi.model.envoy_status import EnvoyStatus
from paasta_tools.paastaapi.model.flink_checkpoint_status import FlinkCheckpointStatus
from paasta_tools.paastaapi.model.flink_checkpoint_status_counts import FlinkCheckpointStatusCounts
from paasta_tools.paastaapi.model.flink_cluster_overview import FlinkClusterOverview
from paasta_tools.paastaapi.model.flink_config import FlinkConfig
from paasta_tools.paastaapi.model.flink_job import FlinkJob
from paasta_tools.paastaapi.model.flink_job_details import FlinkJobDetails
from paasta_tools.paastaapi.model.flink_jobs import FlinkJobs
from paasta_tools.paastaapi.model.float_and_error import FloatAndError
from paasta_tools.paastaapi.model.hpa_metric import HPAMetric
from paasta_tools.paastaapi.model.inline_object import InlineObject
from paasta_tools.paastaapi.model.inline_response200 import InlineResponse200
from paasta_tools.paastaapi.model.inline_response2001 import InlineResponse2001
from paasta_tools.paastaapi.model.inline_response202 import InlineResponse202
from paasta_tools.paastaapi.model.inline_response403 import InlineResponse403
from paasta_tools.paastaapi.model.instance_bounce_status import InstanceBounceStatus
from paasta_tools.paastaapi.model.instance_mesh_status import InstanceMeshStatus
from paasta_tools.paastaapi.model.instance_replica_restart_outcome import InstanceReplicaRestartOutcome
from paasta_tools.paastaapi.model.instance_status import InstanceStatus
from paasta_tools.paastaapi.model.instance_status_adhoc import InstanceStatusAdhoc
from paasta_tools.paastaapi.model.instance_status_cassandracluster import InstanceStatusCassandracluster
from paasta_tools.paastaapi.model.instance_status_flink import InstanceStatusFlink
from paasta_tools.paastaapi.model.instance_status_kafkacluster import InstanceStatusKafkacluster
from paasta_tools.paastaapi.model.instance_status_kubernetes import InstanceStatusKubernetes
from paasta_tools.paastaapi.model.instance_status_kubernetes_autoscaling_status import InstanceStatusKubernetesAutoscalingStatus
from paasta_tools.paastaapi.model.instance_status_kubernetes_v2 import InstanceStatusKubernetesV2
from paasta_tools.paastaapi.model.instance_status_tron import InstanceStatusTron
from paasta_tools.paastaapi.model.instance_tasks import InstanceTasks
from paasta_tools.paastaapi.model.integer_and_error import IntegerAndError
from paasta_tools.paastaapi.model.kubernetes_container import KubernetesContainer
from paasta_tools.paastaapi.model.kubernetes_container_v2 import KubernetesContainerV2
from paasta_tools.paastaapi.model.kubernetes_healthcheck import KubernetesHealthcheck
from paasta_tools.paastaapi.model.kubernetes_pod import KubernetesPod
from paasta_tools.paastaapi.model.kubernetes_pod_event import KubernetesPodEvent
from paasta_tools.paastaapi.model.kubernetes_pod_v2 import KubernetesPodV2
from paasta_tools.paastaapi.model.kubernetes_replica_set import KubernetesReplicaSet
from paasta_tools.paastaapi.model.kubernetes_version import KubernetesVersion
from paasta_tools.paastaapi.model.remote_run_outcome import RemoteRunOutcome
from paasta_tools.paastaapi.model.remote_run_start import RemoteRunStart
from paasta_tools.paastaapi.model.remote_run_stop import RemoteRunStop
from paasta_tools.paastaapi.model.remote_run_token import RemoteRunToken
from paasta_tools.paastaapi.model.resource import Resource
from paasta_tools.paastaapi.model.resource_item import ResourceItem
from paasta_tools.paastaapi.model.resource_value import ResourceValue
from paasta_tools.paastaapi.model.rollback_status import RollbackStatus
from paasta_tools.paastaapi.model.smartstack_backend import SmartstackBackend
from paasta_tools.paastaapi.model.smartstack_location import SmartstackLocation
from paasta_tools.paastaapi.model.smartstack_status import SmartstackStatus
from paasta_tools.paastaapi.model.task_tail_lines import TaskTailLines
