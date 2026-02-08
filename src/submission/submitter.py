"""Spark application submission to Kubernetes.

Handles constructing and executing spark-submit commands with the k8s://
master URL, managing both cluster and client deploy modes.

Usage:
    from src.submission.submitter import SparkK8sSubmitter
    from src.kubernetes.config import SparkK8sConfig

    config = SparkK8sConfig(
        namespace="spark",
        container_image="myregistry.io/spark:3.5.0",
    )
    submitter = SparkK8sSubmitter(
        api_server="https://kubernetes.default.svc:443",
        spark_home="/opt/spark",
    )
    submitter.submit(
        app_resource="local:///opt/spark/examples/jars/spark-examples.jar",
        main_class="org.apache.spark.examples.SparkPi",
        config=config,
    )
"""

import logging
import os
import re
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from src.kubernetes.config import SparkK8sConfig

logger = logging.getLogger(__name__)

APP_NAME_PATTERN = re.compile(r"^[a-z0-9][a-z0-9\-.]*[a-z0-9]$")


@dataclass
class SubmissionResult:
    """Result of a Spark application submission.

    Attributes:
        success: Whether the submission succeeded.
        driver_pod_name: Name of the driver pod (if known).
        output: Standard output from spark-submit.
        error: Standard error from spark-submit.
        return_code: Process return code.
    """

    success: bool
    driver_pod_name: Optional[str] = None
    output: str = ""
    error: str = ""
    return_code: int = 0


class SparkK8sSubmitter:
    """Submits Spark applications to a Kubernetes cluster.

    Args:
        api_server: Kubernetes API server URL (e.g., 'https://host:6443').
        spark_home: Path to the Spark installation directory.
        deploy_mode: Deployment mode ('cluster' or 'client').
    """

    def __init__(
        self,
        api_server: str,
        spark_home: Optional[str] = None,
        deploy_mode: str = "cluster",
    ) -> None:
        self.api_server = api_server.rstrip("/")
        self.spark_home = Path(spark_home) if spark_home else None
        self.deploy_mode = deploy_mode
        self._validate_api_server()

    def _validate_api_server(self) -> None:
        """Validate the API server URL format."""
        if not self.api_server.startswith(("http://", "https://")):
            raise ValueError(
                f"API server must start with http:// or https://, got: {self.api_server}"
            )

    @property
    def master_url(self) -> str:
        """Construct the k8s:// master URL for spark-submit."""
        return f"k8s://{self.api_server}"

    def _find_spark_submit(self) -> str:
        """Locate the spark-submit binary."""
        if self.spark_home:
            spark_submit = self.spark_home / "bin" / "spark-submit"
            if spark_submit.exists():
                return str(spark_submit)

        spark_submit_path = shutil.which("spark-submit")
        if spark_submit_path:
            return spark_submit_path

        raise FileNotFoundError(
            "spark-submit not found. Set spark_home or add spark-submit to PATH."
        )

    @staticmethod
    def validate_app_name(name: str) -> bool:
        """Validate that an application name meets Kubernetes naming requirements.

        Kubernetes resource names must be lowercase alphanumeric, hyphens, and dots.

        Args:
            name: Application name to validate.

        Returns:
            True if the name is valid.
        """
        if not name or len(name) > 253:
            return False
        return APP_NAME_PATTERN.match(name) is not None

    def build_command(
        self,
        app_resource: str,
        main_class: Optional[str] = None,
        app_name: Optional[str] = None,
        config: Optional[SparkK8sConfig] = None,
        app_args: Optional[list[str]] = None,
        extra_conf: Optional[dict[str, str]] = None,
        packages: Optional[list[str]] = None,
        jars: Optional[list[str]] = None,
        py_files: Optional[list[str]] = None,
    ) -> list[str]:
        """Build the spark-submit command without executing it.

        Args:
            app_resource: Application JAR or Python file (use local:// for bundled).
            main_class: Main class for JVM applications.
            app_name: Application name (must be K8s-compatible).
            config: Spark Kubernetes configuration.
            app_args: Arguments to pass to the application.
            extra_conf: Additional Spark configuration properties.
            packages: Maven package coordinates.
            jars: Additional JAR files.
            py_files: Python files to distribute.

        Returns:
            Complete spark-submit command as a list of strings.
        """
        spark_submit = self._find_spark_submit()
        cmd = [spark_submit]

        cmd.extend(["--master", self.master_url])
        cmd.extend(["--deploy-mode", self.deploy_mode])

        if app_name:
            if not self.validate_app_name(app_name):
                raise ValueError(
                    f"Invalid app name '{app_name}'. Must be lowercase alphanumeric, "
                    f"hyphens, and dots only."
                )
            cmd.extend(["--name", app_name])

        if main_class:
            cmd.extend(["--class", main_class])

        if packages:
            cmd.extend(["--packages", ",".join(packages)])

        if jars:
            cmd.extend(["--jars", ",".join(jars)])

        if py_files:
            cmd.extend(["--py-files", ",".join(py_files)])

        # Add Kubernetes-specific config
        if config:
            cmd.extend(config.to_spark_submit_args())

        # Add extra configuration
        if extra_conf:
            for key, value in extra_conf.items():
                cmd.extend(["--conf", f"{key}={value}"])

        cmd.append(app_resource)

        if app_args:
            cmd.extend(app_args)

        return cmd

    def submit(
        self,
        app_resource: str,
        main_class: Optional[str] = None,
        app_name: Optional[str] = None,
        config: Optional[SparkK8sConfig] = None,
        app_args: Optional[list[str]] = None,
        extra_conf: Optional[dict[str, str]] = None,
        packages: Optional[list[str]] = None,
        jars: Optional[list[str]] = None,
        py_files: Optional[list[str]] = None,
        timeout: Optional[int] = None,
        verbose: bool = False,
    ) -> SubmissionResult:
        """Submit a Spark application to the Kubernetes cluster.

        Args:
            app_resource: Application JAR or Python file.
            main_class: Main class for JVM applications.
            app_name: Application name.
            config: Spark Kubernetes configuration.
            app_args: Application arguments.
            extra_conf: Additional Spark configuration.
            packages: Maven package coordinates.
            jars: Additional JAR files.
            py_files: Python files to distribute.
            timeout: Submission timeout in seconds.
            verbose: Enable verbose output.

        Returns:
            SubmissionResult with submission outcome.
        """
        cmd = self.build_command(
            app_resource=app_resource,
            main_class=main_class,
            app_name=app_name,
            config=config,
            app_args=app_args,
            extra_conf=extra_conf,
            packages=packages,
            jars=jars,
            py_files=py_files,
        )

        if verbose:
            cmd.insert(1, "--verbose")

        logger.info("Submitting Spark application to Kubernetes")
        logger.info("Command: %s", " ".join(cmd))

        env = {**os.environ}
        if self.spark_home:
            env["SPARK_HOME"] = str(self.spark_home)

        try:
            process = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=timeout,
                env=env,
            )

            driver_pod = self._extract_driver_pod_name(process.stdout + process.stderr)

            result = SubmissionResult(
                success=process.returncode == 0,
                driver_pod_name=driver_pod,
                output=process.stdout,
                error=process.stderr,
                return_code=process.returncode,
            )

            if result.success:
                logger.info("Application submitted successfully")
                if driver_pod:
                    logger.info("Driver pod: %s", driver_pod)
            else:
                logger.error("Submission failed with code %d", process.returncode)
                logger.error("Error: %s", process.stderr[:500])

            return result

        except subprocess.TimeoutExpired:
            logger.error("Submission timed out after %d seconds", timeout)
            return SubmissionResult(
                success=False,
                error=f"Submission timed out after {timeout} seconds",
                return_code=-1,
            )

    @staticmethod
    def _extract_driver_pod_name(output: str) -> Optional[str]:
        """Extract the driver pod name from spark-submit output."""
        patterns = [
            r"pod name: (\S+)",
            r"Submitting.*driver pod name: (\S+)",
        ]
        for pattern in patterns:
            match = re.search(pattern, output, re.IGNORECASE)
            if match:
                return match.group(1)
        return None
