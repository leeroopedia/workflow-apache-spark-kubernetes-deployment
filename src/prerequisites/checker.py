"""Kubernetes cluster prerequisites verification.

Verifies that the Kubernetes cluster is properly configured for running
Spark applications, including version checks, RBAC permissions, and DNS.

Usage:
    from src.prerequisites.checker import PrerequisitesChecker

    checker = PrerequisitesChecker(namespace="spark")
    checker.run_all_checks()
"""

import logging
import shutil
import subprocess
from dataclasses import dataclass, field
from typing import Optional

logger = logging.getLogger(__name__)

REQUIRED_K8S_VERSION = (1, 24)

REQUIRED_RBAC_PERMISSIONS = [
    ("create", "pods"),
    ("list", "pods"),
    ("get", "pods"),
    ("delete", "pods"),
    ("create", "services"),
    ("delete", "services"),
    ("create", "configmaps"),
    ("delete", "configmaps"),
]


@dataclass
class CheckResult:
    """Result of a single prerequisite check."""

    name: str
    passed: bool
    message: str
    details: Optional[str] = None


@dataclass
class PrerequisitesReport:
    """Aggregated report of all prerequisite checks."""

    results: list[CheckResult] = field(default_factory=list)

    @property
    def all_passed(self) -> bool:
        return all(r.passed for r in self.results)

    def summary(self) -> str:
        lines = ["Prerequisites Check Summary", "=" * 40]
        for r in self.results:
            status = "PASS" if r.passed else "FAIL"
            lines.append(f"  [{status}] {r.name}: {r.message}")
            if r.details:
                for detail_line in r.details.strip().split("\n"):
                    lines.append(f"         {detail_line}")
        passed = sum(1 for r in self.results if r.passed)
        total = len(self.results)
        lines.append(f"\nResult: {passed}/{total} checks passed")
        return "\n".join(lines)


class PrerequisitesChecker:
    """Verifies Kubernetes cluster prerequisites for Spark deployment.

    Args:
        namespace: Kubernetes namespace for Spark workloads.
        service_account: Service account name for Spark pods.
        kubeconfig: Path to kubeconfig file. Uses default if not specified.
    """

    def __init__(
        self,
        namespace: str = "default",
        service_account: str = "default",
        kubeconfig: Optional[str] = None,
    ) -> None:
        self.namespace = namespace
        self.service_account = service_account
        self.kubeconfig = kubeconfig

    def _run_kubectl(self, args: list[str], timeout: int = 30) -> subprocess.CompletedProcess:
        """Execute a kubectl command and return the result."""
        cmd = ["kubectl"]
        if self.kubeconfig:
            cmd.extend(["--kubeconfig", self.kubeconfig])
        cmd.extend(args)
        logger.debug("Running: %s", " ".join(cmd))
        return subprocess.run(
            cmd, capture_output=True, text=True, timeout=timeout
        )

    def check_kubectl_installed(self) -> CheckResult:
        """Verify kubectl is installed and accessible."""
        kubectl_path = shutil.which("kubectl")
        if kubectl_path:
            return CheckResult(
                name="kubectl installed",
                passed=True,
                message=f"Found at {kubectl_path}",
            )
        return CheckResult(
            name="kubectl installed",
            passed=False,
            message="kubectl not found in PATH",
            details="Install kubectl: https://kubernetes.io/docs/tasks/tools/",
        )

    def check_cluster_connectivity(self) -> CheckResult:
        """Verify connectivity to the Kubernetes cluster."""
        result = self._run_kubectl(["cluster-info"])
        if result.returncode == 0:
            first_line = result.stdout.strip().split("\n")[0] if result.stdout else ""
            return CheckResult(
                name="Cluster connectivity",
                passed=True,
                message="Connected to cluster",
                details=first_line,
            )
        return CheckResult(
            name="Cluster connectivity",
            passed=False,
            message="Cannot connect to Kubernetes cluster",
            details=result.stderr.strip(),
        )

    def check_kubernetes_version(self) -> CheckResult:
        """Verify Kubernetes version meets minimum requirements."""
        result = self._run_kubectl(
            ["version", "--output=json", "--client=false"]
        )
        if result.returncode != 0:
            return CheckResult(
                name="Kubernetes version",
                passed=False,
                message="Could not determine server version",
                details=result.stderr.strip(),
            )

        import json

        try:
            version_info = json.loads(result.stdout)
            server = version_info.get("serverVersion", {})
            major = int(server.get("major", "0").rstrip("+"))
            minor = int(server.get("minor", "0").rstrip("+"))

            meets_requirement = (major, minor) >= REQUIRED_K8S_VERSION
            version_str = f"{major}.{minor}"
            required_str = f"{REQUIRED_K8S_VERSION[0]}.{REQUIRED_K8S_VERSION[1]}"

            return CheckResult(
                name="Kubernetes version",
                passed=meets_requirement,
                message=f"Server v{version_str} (required >= {required_str})",
            )
        except (json.JSONDecodeError, ValueError, KeyError) as e:
            return CheckResult(
                name="Kubernetes version",
                passed=False,
                message=f"Failed to parse version info: {e}",
            )

    def check_rbac_permissions(self) -> CheckResult:
        """Verify RBAC permissions for the Spark service account."""
        missing = []
        for verb, resource in REQUIRED_RBAC_PERMISSIONS:
            result = self._run_kubectl([
                "auth", "can-i", verb, resource,
                f"--namespace={self.namespace}",
                f"--as=system:serviceaccount:{self.namespace}:{self.service_account}",
            ])
            if result.stdout.strip().lower() != "yes":
                missing.append(f"{verb} {resource}")

        if not missing:
            return CheckResult(
                name="RBAC permissions",
                passed=True,
                message=f"All required permissions granted for {self.service_account}",
            )
        return CheckResult(
            name="RBAC permissions",
            passed=False,
            message=f"Missing {len(missing)} permission(s)",
            details="\n".join(f"  - {p}" for p in missing),
        )

    def check_dns(self) -> CheckResult:
        """Verify Kubernetes DNS is operational."""
        result = self._run_kubectl([
            "get", "service", "kube-dns",
            "--namespace=kube-system",
            "--no-headers",
        ])
        if result.returncode == 0 and result.stdout.strip():
            return CheckResult(
                name="Kubernetes DNS",
                passed=True,
                message="kube-dns service found",
            )
        # Try CoreDNS as alternative
        result = self._run_kubectl([
            "get", "service", "coredns",
            "--namespace=kube-system",
            "--no-headers",
        ])
        if result.returncode == 0 and result.stdout.strip():
            return CheckResult(
                name="Kubernetes DNS",
                passed=True,
                message="CoreDNS service found",
            )
        return CheckResult(
            name="Kubernetes DNS",
            passed=False,
            message="No DNS service found in kube-system namespace",
        )

    def check_namespace_exists(self) -> CheckResult:
        """Verify the target namespace exists."""
        result = self._run_kubectl(["get", "namespace", self.namespace])
        if result.returncode == 0:
            return CheckResult(
                name="Namespace exists",
                passed=True,
                message=f"Namespace '{self.namespace}' exists",
            )
        return CheckResult(
            name="Namespace exists",
            passed=False,
            message=f"Namespace '{self.namespace}' not found",
            details=f"Create it with: kubectl create namespace {self.namespace}",
        )

    def check_docker_installed(self) -> CheckResult:
        """Verify Docker is installed for image building."""
        docker_path = shutil.which("docker")
        if docker_path:
            result = subprocess.run(
                ["docker", "version", "--format", "{{.Server.Version}}"],
                capture_output=True, text=True, timeout=10,
            )
            if result.returncode == 0:
                version = result.stdout.strip()
                return CheckResult(
                    name="Docker installed",
                    passed=True,
                    message=f"Docker {version} at {docker_path}",
                )
            return CheckResult(
                name="Docker installed",
                passed=True,
                message=f"Docker found at {docker_path} (daemon not reachable)",
                details="Docker is installed but the daemon may not be running.",
            )
        return CheckResult(
            name="Docker installed",
            passed=False,
            message="Docker not found in PATH",
            details="Install Docker: https://docs.docker.com/get-docker/",
        )

    def run_all_checks(self) -> PrerequisitesReport:
        """Run all prerequisite checks and return a report.

        Returns:
            PrerequisitesReport with results from all checks.
        """
        report = PrerequisitesReport()

        checks = [
            self.check_kubectl_installed,
            self.check_docker_installed,
            self.check_cluster_connectivity,
            self.check_kubernetes_version,
            self.check_namespace_exists,
            self.check_rbac_permissions,
            self.check_dns,
        ]

        for check_fn in checks:
            logger.info("Running check: %s", check_fn.__doc__.strip().split("\n")[0])
            try:
                result = check_fn()
            except subprocess.TimeoutExpired:
                result = CheckResult(
                    name=check_fn.__name__.replace("check_", "").replace("_", " "),
                    passed=False,
                    message="Check timed out",
                )
            except Exception as e:
                result = CheckResult(
                    name=check_fn.__name__.replace("check_", "").replace("_", " "),
                    passed=False,
                    message=f"Unexpected error: {e}",
                )
            report.results.append(result)

        return report
