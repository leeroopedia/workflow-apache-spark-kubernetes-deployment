"""Kubernetes configuration management for Spark deployments.

Manages Spark-on-Kubernetes configuration properties, pod templates,
RBAC resources, and namespace setup.

Usage:
    from src.kubernetes.config import SparkK8sConfig

    config = SparkK8sConfig(
        namespace="spark",
        container_image="myregistry.io/spark:3.5.0",
    )
    config.set_executor_instances(4)
    spark_conf = config.to_spark_conf()
"""

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)


@dataclass
class VolumeMount:
    """Kubernetes volume mount specification.

    Args:
        name: Volume name.
        mount_path: Path inside the container.
        volume_type: Volume type (hostPath, emptyDir, nfs, persistentVolumeClaim).
        source: Source configuration (path for hostPath, server for NFS, etc.).
        read_only: Whether the mount is read-only.
    """

    name: str
    mount_path: str
    volume_type: str = "emptyDir"
    source: Optional[str] = None
    read_only: bool = False


@dataclass
class SparkK8sConfig:
    """Configuration for Spark on Kubernetes.

    Manages the spark.kubernetes.* configuration properties and generates
    the corresponding --conf arguments for spark-submit.

    Args:
        namespace: Kubernetes namespace for Spark workloads.
        container_image: Docker image for Spark containers.
        service_account: Kubernetes service account name.
        driver_pod_template: Path to driver pod template YAML.
        executor_pod_template: Path to executor pod template YAML.
        executor_instances: Number of executor pods.
        driver_memory: Driver memory (e.g., '2g').
        executor_memory: Executor memory (e.g., '4g').
        driver_cores: Number of driver CPU cores.
        executor_cores: Number of executor CPU cores.
        driver_labels: Labels to apply to the driver pod.
        executor_labels: Labels to apply to executor pods.
        volumes: Volume mounts for driver and executor pods.
        secrets: Secrets to mount in pods (name -> mount path).
        extra_conf: Additional spark.kubernetes.* properties.
    """

    namespace: str = "default"
    container_image: str = ""
    service_account: str = "default"
    driver_pod_template: Optional[str] = None
    executor_pod_template: Optional[str] = None
    executor_instances: int = 2
    driver_memory: str = "1g"
    executor_memory: str = "1g"
    driver_cores: int = 1
    executor_cores: int = 1
    driver_labels: dict[str, str] = field(default_factory=dict)
    executor_labels: dict[str, str] = field(default_factory=dict)
    volumes: list[VolumeMount] = field(default_factory=list)
    secrets: dict[str, str] = field(default_factory=dict)
    extra_conf: dict[str, str] = field(default_factory=dict)

    def set_executor_instances(self, count: int) -> None:
        """Set the number of executor instances.

        Args:
            count: Number of executor pods (must be >= 1).
        """
        if count < 1:
            raise ValueError(f"Executor instances must be >= 1, got {count}")
        self.executor_instances = count

    def add_volume(self, volume: VolumeMount, target: str = "both") -> None:
        """Add a volume mount.

        Args:
            volume: Volume mount specification.
            target: Where to mount ('driver', 'executor', or 'both').
        """
        if target not in ("driver", "executor", "both"):
            raise ValueError(f"target must be 'driver', 'executor', or 'both', got '{target}'")
        self.volumes.append(volume)

    def add_secret(self, name: str, mount_path: str) -> None:
        """Add a Kubernetes secret mount.

        Args:
            name: Secret name.
            mount_path: Path to mount the secret inside the container.
        """
        self.secrets[name] = mount_path

    def to_spark_conf(self) -> dict[str, str]:
        """Convert configuration to Spark conf key-value pairs.

        Returns:
            Dictionary of spark.* configuration properties.
        """
        conf: dict[str, str] = {}

        if self.container_image:
            conf["spark.kubernetes.container.image"] = self.container_image

        conf["spark.kubernetes.namespace"] = self.namespace
        conf["spark.kubernetes.authenticate.driver.serviceAccountName"] = self.service_account
        conf["spark.executor.instances"] = str(self.executor_instances)
        conf["spark.driver.memory"] = self.driver_memory
        conf["spark.executor.memory"] = self.executor_memory
        conf["spark.driver.cores"] = str(self.driver_cores)
        conf["spark.executor.cores"] = str(self.executor_cores)

        if self.driver_pod_template:
            conf["spark.kubernetes.driver.podTemplateFile"] = self.driver_pod_template
        if self.executor_pod_template:
            conf["spark.kubernetes.executor.podTemplateFile"] = self.executor_pod_template

        for key, value in self.driver_labels.items():
            conf[f"spark.kubernetes.driver.label.{key}"] = value
        for key, value in self.executor_labels.items():
            conf[f"spark.kubernetes.executor.label.{key}"] = value

        for name, path in self.secrets.items():
            conf[f"spark.kubernetes.driver.secrets.{name}"] = path
            conf[f"spark.kubernetes.executor.secrets.{name}"] = path

        for vol in self.volumes:
            prefix = f"spark.kubernetes.driver.volumes.{vol.volume_type}.{vol.name}"
            conf[f"{prefix}.mount.path"] = vol.mount_path
            conf[f"{prefix}.mount.readOnly"] = str(vol.read_only).lower()
            if vol.source:
                conf[f"{prefix}.options.path"] = vol.source

        conf.update(self.extra_conf)

        return conf

    def to_spark_submit_args(self) -> list[str]:
        """Convert configuration to spark-submit --conf arguments.

        Returns:
            List of --conf key=value arguments.
        """
        args = []
        for key, value in self.to_spark_conf().items():
            args.extend(["--conf", f"{key}={value}"])
        return args

    def validate(self) -> list[str]:
        """Validate configuration and return any warnings or errors.

        Returns:
            List of warning/error messages. Empty if valid.
        """
        issues = []

        if not self.container_image:
            issues.append("ERROR: container_image is required")

        if self.executor_instances < 1:
            issues.append("ERROR: executor_instances must be >= 1")

        if self.driver_pod_template and not Path(self.driver_pod_template).exists():
            issues.append(f"WARNING: driver pod template not found: {self.driver_pod_template}")

        if self.executor_pod_template and not Path(self.executor_pod_template).exists():
            issues.append(f"WARNING: executor pod template not found: {self.executor_pod_template}")

        return issues


def generate_rbac_yaml(
    namespace: str = "spark",
    service_account: str = "spark-sa",
) -> str:
    """Generate RBAC YAML for Spark on Kubernetes.

    Args:
        namespace: Kubernetes namespace.
        service_account: Service account name.

    Returns:
        RBAC YAML string for creating namespace, service account, role, and binding.
    """
    return f"""---
apiVersion: v1
kind: Namespace
metadata:
  name: {namespace}
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {service_account}
  namespace: {namespace}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {service_account}-role
rules:
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["create", "get", "list", "watch", "delete", "patch"]
  - apiGroups: [""]
    resources: ["services"]
    verbs: ["create", "get", "delete"]
  - apiGroups: [""]
    resources: ["configmaps"]
    verbs: ["create", "get", "delete"]
  - apiGroups: [""]
    resources: ["persistentvolumeclaims"]
    verbs: ["create", "get", "delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {service_account}-binding
subjects:
  - kind: ServiceAccount
    name: {service_account}
    namespace: {namespace}
roleRef:
  kind: ClusterRole
  name: {service_account}-role
  apiGroup: rbac.authorization.k8s.io
"""


def generate_pod_template(
    role: str = "driver",
    labels: Optional[dict[str, str]] = None,
    node_selector: Optional[dict[str, str]] = None,
    tolerations: Optional[list[dict[str, Any]]] = None,
) -> str:
    """Generate a pod template YAML for driver or executor pods.

    Args:
        role: Pod role ('driver' or 'executor').
        labels: Additional labels for the pod.
        node_selector: Node selector constraints.
        tolerations: Pod tolerations.

    Returns:
        Pod template YAML string.
    """
    labels = labels or {}
    labels["spark-role"] = role

    label_lines = "\n".join(f"      {k}: {v}" for k, v in labels.items())

    template = f"""apiVersion: v1
kind: Pod
metadata:
  labels:
{label_lines}
spec:
  containers:
    - name: spark-{role}-container
      image: will-be-overwritten
"""

    if node_selector:
        template += "  nodeSelector:\n"
        for k, v in node_selector.items():
            template += f"    {k}: {v}\n"

    if tolerations:
        template += "  tolerations:\n"
        for t in tolerations:
            template += "    - "
            parts = []
            for k, v in t.items():
                parts.append(f"{k}: {v}")
            template += "\n      ".join(parts) + "\n"

    return template
