"""Tests for Kubernetes configuration management."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.kubernetes.config import SparkK8sConfig, VolumeMount, generate_rbac_yaml


def test_default_config_to_spark_conf():
    config = SparkK8sConfig(
        namespace="spark",
        container_image="spark:3.5.0",
        executor_instances=3,
    )
    conf = config.to_spark_conf()

    assert conf["spark.kubernetes.container.image"] == "spark:3.5.0"
    assert conf["spark.kubernetes.namespace"] == "spark"
    assert conf["spark.executor.instances"] == "3"


def test_config_with_pod_templates():
    config = SparkK8sConfig(
        container_image="spark:latest",
        driver_pod_template="/tmp/driver.yaml",
        executor_pod_template="/tmp/executor.yaml",
    )
    conf = config.to_spark_conf()

    assert conf["spark.kubernetes.driver.podTemplateFile"] == "/tmp/driver.yaml"
    assert conf["spark.kubernetes.executor.podTemplateFile"] == "/tmp/executor.yaml"


def test_config_with_labels():
    config = SparkK8sConfig(
        container_image="spark:latest",
        driver_labels={"team": "data-eng"},
        executor_labels={"team": "data-eng", "tier": "compute"},
    )
    conf = config.to_spark_conf()

    assert conf["spark.kubernetes.driver.label.team"] == "data-eng"
    assert conf["spark.kubernetes.executor.label.team"] == "data-eng"
    assert conf["spark.kubernetes.executor.label.tier"] == "compute"


def test_config_with_secrets():
    config = SparkK8sConfig(container_image="spark:latest")
    config.add_secret("aws-credentials", "/etc/secrets/aws")
    conf = config.to_spark_conf()

    assert conf["spark.kubernetes.driver.secrets.aws-credentials"] == "/etc/secrets/aws"
    assert conf["spark.kubernetes.executor.secrets.aws-credentials"] == "/etc/secrets/aws"


def test_config_with_volumes():
    config = SparkK8sConfig(container_image="spark:latest")
    config.add_volume(VolumeMount(
        name="data-volume",
        mount_path="/data",
        volume_type="hostPath",
        source="/mnt/data",
    ))
    conf = config.to_spark_conf()

    assert conf["spark.kubernetes.driver.volumes.hostPath.data-volume.mount.path"] == "/data"
    assert conf["spark.kubernetes.driver.volumes.hostPath.data-volume.options.path"] == "/mnt/data"


def test_config_validation_missing_image():
    config = SparkK8sConfig(container_image="")
    issues = config.validate()
    assert any("container_image" in i for i in issues)


def test_config_to_spark_submit_args():
    config = SparkK8sConfig(
        namespace="spark",
        container_image="spark:3.5.0",
    )
    args = config.to_spark_submit_args()

    assert "--conf" in args
    assert "spark.kubernetes.container.image=spark:3.5.0" in args


def test_generate_rbac_yaml():
    yaml = generate_rbac_yaml(namespace="test-ns", service_account="test-sa")

    assert "test-ns" in yaml
    assert "test-sa" in yaml
    assert "ClusterRole" in yaml
    assert "ClusterRoleBinding" in yaml
    assert "ServiceAccount" in yaml


def test_set_executor_instances_validation():
    config = SparkK8sConfig(container_image="spark:latest")
    try:
        config.set_executor_instances(0)
        assert False, "Should have raised ValueError"
    except ValueError:
        pass

    config.set_executor_instances(5)
    assert config.executor_instances == 5


if __name__ == "__main__":
    test_default_config_to_spark_conf()
    test_config_with_pod_templates()
    test_config_with_labels()
    test_config_with_secrets()
    test_config_with_volumes()
    test_config_validation_missing_image()
    test_config_to_spark_submit_args()
    test_generate_rbac_yaml()
    test_set_executor_instances_validation()
    print("All tests passed!")
