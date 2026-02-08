"""Application monitoring and lifecycle management for Spark on Kubernetes.

Provides utilities for monitoring Spark application pods, retrieving logs,
port-forwarding for the Spark UI, and cleaning up completed pods.

Usage:
    from src.monitoring.lifecycle import SparkK8sMonitor

    monitor = SparkK8sMonitor(namespace="spark")
    monitor.wait_for_completion("spark-pi-driver")
    logs = monitor.get_driver_logs("spark-pi-driver")
"""

import logging
import re
import subprocess
import time
from dataclasses import dataclass
from enum import Enum
from typing import Optional

logger = logging.getLogger(__name__)


class PodPhase(Enum):
    """Kubernetes pod phases."""

    PENDING = "Pending"
    RUNNING = "Running"
    SUCCEEDED = "Succeeded"
    FAILED = "Failed"
    UNKNOWN = "Unknown"


@dataclass
class PodStatus:
    """Status of a Kubernetes pod.

    Attributes:
        name: Pod name.
        phase: Current pod phase.
        ready: Whether the pod is ready.
        restarts: Number of container restarts.
        node: Node where the pod is scheduled.
    """

    name: str
    phase: PodPhase
    ready: bool = False
    restarts: int = 0
    node: Optional[str] = None


class SparkK8sMonitor:
    """Monitors Spark applications running on Kubernetes.

    Args:
        namespace: Kubernetes namespace where Spark pods are running.
        kubeconfig: Path to kubeconfig file. Uses default if not specified.
    """

    def __init__(
        self,
        namespace: str = "default",
        kubeconfig: Optional[str] = None,
    ) -> None:
        self.namespace = namespace
        self.kubeconfig = kubeconfig

    def _run_kubectl(
        self, args: list[str], timeout: int = 30
    ) -> subprocess.CompletedProcess:
        """Execute a kubectl command."""
        cmd = ["kubectl"]
        if self.kubeconfig:
            cmd.extend(["--kubeconfig", self.kubeconfig])
        cmd.extend([f"--namespace={self.namespace}"])
        cmd.extend(args)
        logger.debug("Running: %s", " ".join(cmd))
        return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)

    def get_driver_pod_status(self, pod_name: str) -> PodStatus:
        """Get the status of a driver pod.

        Args:
            pod_name: Name of the driver pod.

        Returns:
            PodStatus with current pod information.
        """
        result = self._run_kubectl([
            "get", "pod", pod_name,
            "-o", "jsonpath={.status.phase},{.status.containerStatuses[0].ready},"
            "{.status.containerStatuses[0].restartCount},{.spec.nodeName}",
        ])

        if result.returncode != 0:
            return PodStatus(name=pod_name, phase=PodPhase.UNKNOWN)

        parts = result.stdout.strip().split(",")
        phase_str = parts[0] if len(parts) > 0 else "Unknown"
        ready = parts[1].lower() == "true" if len(parts) > 1 else False
        restarts = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
        node = parts[3] if len(parts) > 3 else None

        try:
            phase = PodPhase(phase_str)
        except ValueError:
            phase = PodPhase.UNKNOWN

        return PodStatus(
            name=pod_name,
            phase=phase,
            ready=ready,
            restarts=restarts,
            node=node,
        )

    def list_spark_pods(self, app_id: Optional[str] = None) -> list[PodStatus]:
        """List all Spark-related pods in the namespace.

        Args:
            app_id: Optional Spark application ID to filter by.

        Returns:
            List of PodStatus for matching pods.
        """
        selector = "spark-role"
        if app_id:
            selector = f"spark-app-selector={app_id}"

        result = self._run_kubectl([
            "get", "pods",
            f"--selector={selector}",
            "--no-headers",
            "-o", "custom-columns=NAME:.metadata.name,PHASE:.status.phase,"
            "READY:.status.containerStatuses[0].ready,"
            "RESTARTS:.status.containerStatuses[0].restartCount,"
            "NODE:.spec.nodeName",
        ])

        if result.returncode != 0:
            logger.warning("Failed to list pods: %s", result.stderr)
            return []

        pods = []
        for line in result.stdout.strip().split("\n"):
            if not line.strip():
                continue
            parts = line.split()
            if len(parts) < 2:
                continue

            name = parts[0]
            try:
                phase = PodPhase(parts[1])
            except ValueError:
                phase = PodPhase.UNKNOWN
            ready = parts[2].lower() == "true" if len(parts) > 2 else False
            restarts = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
            node = parts[4] if len(parts) > 4 and parts[4] != "<none>" else None

            pods.append(PodStatus(
                name=name, phase=phase, ready=ready,
                restarts=restarts, node=node,
            ))

        return pods

    def get_driver_logs(
        self,
        pod_name: str,
        follow: bool = False,
        tail_lines: Optional[int] = None,
    ) -> str:
        """Retrieve logs from the driver pod.

        Args:
            pod_name: Name of the driver pod.
            follow: Stream logs in real-time (blocks until pod completes).
            tail_lines: Number of recent lines to retrieve.

        Returns:
            Log output as a string.
        """
        args = ["logs", pod_name]
        if follow:
            args.append("-f")
        if tail_lines is not None:
            args.extend(["--tail", str(tail_lines)])

        timeout = None if follow else 60
        result = self._run_kubectl(args, timeout=timeout)

        if result.returncode != 0:
            logger.error("Failed to get logs for %s: %s", pod_name, result.stderr)
            return f"Error retrieving logs: {result.stderr}"

        return result.stdout

    def wait_for_completion(
        self,
        pod_name: str,
        poll_interval: int = 10,
        timeout: Optional[int] = None,
    ) -> PodStatus:
        """Wait for a driver pod to reach a terminal state.

        Args:
            pod_name: Name of the driver pod.
            poll_interval: Seconds between status checks.
            timeout: Maximum wait time in seconds. None for no limit.

        Returns:
            Final PodStatus.
        """
        logger.info("Waiting for pod %s to complete...", pod_name)
        terminal_phases = {PodPhase.SUCCEEDED, PodPhase.FAILED}
        start = time.time()

        while True:
            status = self.get_driver_pod_status(pod_name)
            logger.info("Pod %s: %s", pod_name, status.phase.value)

            if status.phase in terminal_phases:
                return status

            if timeout and (time.time() - start) > timeout:
                logger.warning("Timed out waiting for pod %s", pod_name)
                return status

            time.sleep(poll_interval)

    def port_forward(
        self, pod_name: str, local_port: int = 4040, remote_port: int = 4040
    ) -> subprocess.Popen:
        """Start port forwarding to access the Spark Web UI.

        Args:
            pod_name: Name of the driver pod.
            local_port: Local port to forward from.
            remote_port: Remote port (Spark UI port, default 4040).

        Returns:
            Popen process handle for the port-forward.
        """
        cmd = ["kubectl"]
        if self.kubeconfig:
            cmd.extend(["--kubeconfig", self.kubeconfig])
        cmd.extend([
            f"--namespace={self.namespace}",
            "port-forward", pod_name,
            f"{local_port}:{remote_port}",
        ])

        logger.info(
            "Starting port-forward: localhost:%d -> %s:%d",
            local_port, pod_name, remote_port,
        )
        process = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        # Give it a moment to establish
        time.sleep(1)
        if process.poll() is not None:
            stderr = process.stderr.read().decode() if process.stderr else ""
            raise RuntimeError(f"Port-forward failed: {stderr}")

        logger.info("Spark UI available at http://localhost:%d", local_port)
        return process

    def cleanup_completed_pods(self, app_id: Optional[str] = None) -> int:
        """Delete completed driver and executor pods.

        Args:
            app_id: Optional Spark application ID to filter by.

        Returns:
            Number of pods deleted.
        """
        pods = self.list_spark_pods(app_id=app_id)
        terminal_pods = [
            p for p in pods if p.phase in {PodPhase.SUCCEEDED, PodPhase.FAILED}
        ]

        deleted = 0
        for pod in terminal_pods:
            result = self._run_kubectl(["delete", "pod", pod.name, "--grace-period=0"])
            if result.returncode == 0:
                logger.info("Deleted pod: %s", pod.name)
                deleted += 1
            else:
                logger.warning("Failed to delete pod %s: %s", pod.name, result.stderr)

        logger.info("Cleaned up %d completed pod(s)", deleted)
        return deleted

    def describe_pod(self, pod_name: str) -> str:
        """Get detailed description of a pod.

        Args:
            pod_name: Name of the pod.

        Returns:
            kubectl describe output.
        """
        result = self._run_kubectl(["describe", "pod", pod_name], timeout=30)
        if result.returncode != 0:
            return f"Error describing pod: {result.stderr}"
        return result.stdout

    def get_pod_events(self, pod_name: str) -> str:
        """Get events related to a specific pod.

        Args:
            pod_name: Name of the pod.

        Returns:
            Events output.
        """
        result = self._run_kubectl([
            "get", "events",
            f"--field-selector=involvedObject.name={pod_name}",
            "--sort-by=.lastTimestamp",
        ])
        if result.returncode != 0:
            return f"Error getting events: {result.stderr}"
        return result.stdout
