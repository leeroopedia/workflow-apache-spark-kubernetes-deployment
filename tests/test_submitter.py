"""Tests for Spark application submission."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.submission.submitter import SparkK8sSubmitter


def test_master_url_construction():
    submitter = SparkK8sSubmitter(api_server="https://k8s-api:6443")
    assert submitter.master_url == "k8s://https://k8s-api:6443"


def test_master_url_trailing_slash():
    submitter = SparkK8sSubmitter(api_server="https://k8s-api:6443/")
    assert submitter.master_url == "k8s://https://k8s-api:6443"


def test_validate_app_name_valid():
    assert SparkK8sSubmitter.validate_app_name("spark-pi") is True
    assert SparkK8sSubmitter.validate_app_name("my.app.name") is True
    assert SparkK8sSubmitter.validate_app_name("app-v1.0") is True


def test_validate_app_name_invalid():
    assert SparkK8sSubmitter.validate_app_name("Spark-Pi") is False  # uppercase
    assert SparkK8sSubmitter.validate_app_name("spark_pi") is False  # underscore
    assert SparkK8sSubmitter.validate_app_name("") is False  # empty


def test_api_server_validation():
    try:
        SparkK8sSubmitter(api_server="k8s-api:6443")
        assert False, "Should have raised ValueError"
    except ValueError:
        pass


def test_build_command_basic():
    submitter = SparkK8sSubmitter(
        api_server="https://k8s-api:6443",
        spark_home="/opt/spark",
    )
    # This will raise FileNotFoundError if spark-submit is not found,
    # which is expected in a test environment without Spark installed
    try:
        cmd = submitter.build_command(
            app_resource="local:///opt/spark/examples/jars/spark-examples.jar",
            main_class="org.apache.spark.examples.SparkPi",
        )
        assert "k8s://https://k8s-api:6443" in " ".join(cmd)
    except FileNotFoundError:
        # Expected when Spark is not installed
        pass


def test_extract_driver_pod_name():
    output = "pod name: spark-pi-1234-driver"
    name = SparkK8sSubmitter._extract_driver_pod_name(output)
    assert name == "spark-pi-1234-driver"


def test_extract_driver_pod_name_not_found():
    output = "No pod name in this output"
    name = SparkK8sSubmitter._extract_driver_pod_name(output)
    assert name is None


if __name__ == "__main__":
    test_master_url_construction()
    test_master_url_trailing_slash()
    test_validate_app_name_valid()
    test_validate_app_name_invalid()
    test_api_server_validation()
    test_build_command_basic()
    test_extract_driver_pod_name()
    test_extract_driver_pod_name_not_found()
    print("All tests passed!")
