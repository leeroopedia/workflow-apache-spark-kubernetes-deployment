"""Docker image builder for Spark on Kubernetes.

Builds and optionally pushes Docker images containing the Spark runtime,
supporting JVM, PySpark, and SparkR variants.

Usage:
    from src.docker.image_builder import SparkImageBuilder

    builder = SparkImageBuilder(spark_home="/opt/spark", repo="myregistry.io/spark")
    builder.build(tag="3.5.0", pyspark=True)
    builder.push(tag="3.5.0")
"""

import logging
import os
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)


@dataclass
class ImageBuildConfig:
    """Configuration for building Spark Docker images.

    Args:
        spark_home: Path to Spark installation directory.
        repo: Docker registry repository (e.g., 'myregistry.io/spark').
        tag: Image tag (e.g., '3.5.0' or 'latest').
        dockerfile: Custom Dockerfile path for the base JVM image.
        pyspark_dockerfile: Custom Dockerfile path for the PySpark image.
        uid: UID for the Spark process user inside the container.
        no_cache: Build images without Docker cache.
        use_minikube: Use minikube's Docker daemon.
        cross_build: Enable multi-architecture builds (amd64, arm64).
        build_args: Additional Docker build arguments.
    """

    spark_home: str
    repo: str = ""
    tag: str = "latest"
    dockerfile: Optional[str] = None
    pyspark_dockerfile: Optional[str] = None
    uid: int = 185
    no_cache: bool = False
    use_minikube: bool = False
    cross_build: bool = False
    build_args: Optional[dict[str, str]] = None


class SparkImageBuilder:
    """Builds Docker images for Spark on Kubernetes.

    Wraps the functionality of bin/docker-image-tool.sh, providing a
    Python interface for building base JVM, PySpark, and SparkR images.

    Args:
        spark_home: Path to the Spark installation.
        repo: Docker registry repository prefix.
    """

    BASE_DOCKERFILE = "kubernetes/dockerfiles/spark/Dockerfile"
    PYSPARK_DOCKERFILE = "kubernetes/dockerfiles/spark/bindings/python/Dockerfile"

    def __init__(self, spark_home: str, repo: str = "") -> None:
        self.spark_home = Path(spark_home)
        self.repo = repo
        self._validate_spark_home()

    def _validate_spark_home(self) -> None:
        """Verify SPARK_HOME has the expected structure."""
        if not self.spark_home.is_dir():
            raise FileNotFoundError(f"SPARK_HOME not found: {self.spark_home}")

        jars_dir = self.spark_home / "jars"
        if not jars_dir.is_dir():
            raise FileNotFoundError(
                f"No jars/ directory in SPARK_HOME. Is this a Spark distribution? "
                f"Build one with: dev/make-distribution.sh"
            )

    def _image_name(self, base: str, tag: str) -> str:
        """Construct full image name with optional repo prefix."""
        name = base
        if self.repo:
            name = f"{self.repo}/{base}"
        return f"{name}:{tag}"

    def _run_docker(self, args: list[str], env: Optional[dict] = None) -> subprocess.CompletedProcess:
        """Execute a docker command."""
        cmd = ["docker"] + args
        logger.debug("Running: %s", " ".join(cmd))
        merged_env = {**os.environ, **(env or {})}
        return subprocess.run(cmd, capture_output=True, text=True, env=merged_env)

    def _setup_minikube_env(self) -> dict[str, str]:
        """Get Docker environment variables from minikube."""
        result = subprocess.run(
            ["minikube", "docker-env", "--shell=bash"],
            capture_output=True, text=True,
        )
        if result.returncode != 0:
            raise RuntimeError(f"Failed to get minikube docker-env: {result.stderr}")

        env = {}
        for line in result.stdout.split("\n"):
            if line.startswith("export "):
                parts = line[7:].split("=", 1)
                if len(parts) == 2:
                    key = parts[0]
                    value = parts[1].strip('"')
                    env[key] = value
        return env

    def build(
        self,
        tag: Optional[str] = None,
        pyspark: bool = False,
        config: Optional[ImageBuildConfig] = None,
    ) -> list[str]:
        """Build Spark Docker images.

        Args:
            tag: Image tag. Defaults to 'latest'.
            pyspark: Whether to also build the PySpark image.
            config: Full build configuration. Overrides other parameters.

        Returns:
            List of built image names.
        """
        if config:
            tag = config.tag
            pyspark = config.pyspark_dockerfile is not None
        tag = tag or "latest"

        docker_bin = shutil.which("docker")
        if not docker_bin:
            raise RuntimeError("Docker not found. Install Docker to build images.")

        env = {}
        if config and config.use_minikube:
            env = self._setup_minikube_env()

        built_images = []

        # Build base JVM image
        base_image = self._image_name("spark", tag)
        logger.info("Building base Spark image: %s", base_image)

        dockerfile = self.spark_home / self.BASE_DOCKERFILE
        if config and config.dockerfile:
            dockerfile = Path(config.dockerfile)

        build_args = self._build_docker_args(base_image, dockerfile, tag, config)
        result = self._run_docker(build_args, env=env)

        if result.returncode != 0:
            raise RuntimeError(f"Failed to build base image: {result.stderr}")
        built_images.append(base_image)
        logger.info("Built base image: %s", base_image)

        # Build PySpark image
        if pyspark:
            py_image = self._image_name("spark-py", tag)
            logger.info("Building PySpark image: %s", py_image)

            py_dockerfile = self.spark_home / self.PYSPARK_DOCKERFILE
            if config and config.pyspark_dockerfile:
                py_dockerfile = Path(config.pyspark_dockerfile)

            py_build_args = self._build_docker_args(
                py_image, py_dockerfile, tag, config, base_image=base_image
            )
            result = self._run_docker(py_build_args, env=env)

            if result.returncode != 0:
                raise RuntimeError(f"Failed to build PySpark image: {result.stderr}")
            built_images.append(py_image)
            logger.info("Built PySpark image: %s", py_image)

        return built_images

    def _build_docker_args(
        self,
        image_name: str,
        dockerfile: Path,
        tag: str,
        config: Optional[ImageBuildConfig],
        base_image: Optional[str] = None,
    ) -> list[str]:
        """Construct docker build command arguments."""
        args = ["build"]

        if config and config.no_cache:
            args.append("--no-cache")

        args.extend(["-t", image_name])
        args.extend(["-f", str(dockerfile)])

        uid = config.uid if config else 185
        args.extend(["--build-arg", f"spark_uid={uid}"])

        if base_image:
            args.extend(["--build-arg", f"base_img={base_image}"])

        if config and config.build_args:
            for key, value in config.build_args.items():
                args.extend(["--build-arg", f"{key}={value}"])

        args.append(str(self.spark_home))
        return args

    def push(self, tag: Optional[str] = None, pyspark: bool = False) -> list[str]:
        """Push built images to the configured registry.

        Args:
            tag: Image tag. Defaults to 'latest'.
            pyspark: Whether to also push the PySpark image.

        Returns:
            List of pushed image names.
        """
        if not self.repo:
            raise ValueError("Cannot push without a registry repo. Set repo in constructor.")

        tag = tag or "latest"
        pushed = []

        for name in ["spark"] + (["spark-py"] if pyspark else []):
            image = self._image_name(name, tag)
            logger.info("Pushing image: %s", image)
            result = self._run_docker(["push", image])
            if result.returncode != 0:
                raise RuntimeError(f"Failed to push {image}: {result.stderr}")
            pushed.append(image)
            logger.info("Pushed: %s", image)

        return pushed

    def use_docker_image_tool(self, extra_args: Optional[list[str]] = None) -> subprocess.CompletedProcess:
        """Invoke the native bin/docker-image-tool.sh script directly.

        For cases where the full flexibility of the shell script is needed.

        Args:
            extra_args: Arguments to pass to docker-image-tool.sh.

        Returns:
            CompletedProcess from the script execution.
        """
        script = self.spark_home / "bin" / "docker-image-tool.sh"
        if not script.exists():
            raise FileNotFoundError(f"docker-image-tool.sh not found at {script}")

        cmd = ["bash", str(script)] + (extra_args or [])
        logger.info("Running docker-image-tool.sh: %s", " ".join(cmd))
        return subprocess.run(cmd, capture_output=True, text=True)
