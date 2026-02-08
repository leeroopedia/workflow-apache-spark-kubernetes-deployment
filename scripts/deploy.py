#!/usr/bin/env python3
"""Deploy a Spark application to Kubernetes.

End-to-end deployment workflow: prerequisites check, optional image build,
Kubernetes configuration, and application submission.

Usage:
    python scripts/deploy.py --config config/default.yaml
    python scripts/deploy.py --api-server https://k8s-api:6443 --image spark:3.5.0 \
        --app-jar local:///opt/spark/examples/jars/spark-examples.jar \
        --main-class org.apache.spark.examples.SparkPi
    python scripts/deploy.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.kubernetes.config import SparkK8sConfig
from src.prerequisites.checker import PrerequisitesChecker
from src.submission.submitter import SparkK8sSubmitter

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def load_yaml_config(config_path: str) -> dict:
    """Load deployment configuration from a YAML file."""
    try:
        import yaml
    except ImportError:
        logger.error("PyYAML is required to load config files: pip install pyyaml")
        sys.exit(1)

    with open(config_path) as f:
        return yaml.safe_load(f)


def create_config_from_args(args: argparse.Namespace) -> SparkK8sConfig:
    """Create SparkK8sConfig from command-line arguments."""
    return SparkK8sConfig(
        namespace=args.namespace,
        container_image=args.image,
        service_account=args.service_account,
        executor_instances=args.executors,
        driver_memory=args.driver_memory,
        executor_memory=args.executor_memory,
        driver_cores=args.driver_cores,
        executor_cores=args.executor_cores,
        driver_pod_template=args.driver_template,
        executor_pod_template=args.executor_template,
    )


def create_config_from_yaml(data: dict) -> SparkK8sConfig:
    """Create SparkK8sConfig from YAML configuration."""
    k8s = data.get("kubernetes", {})
    resources = data.get("resources", {})
    driver = resources.get("driver", {})
    executor = resources.get("executor", {})

    return SparkK8sConfig(
        namespace=k8s.get("namespace", "default"),
        container_image=k8s.get("container_image", ""),
        service_account=k8s.get("service_account", "default"),
        executor_instances=executor.get("instances", 2),
        driver_memory=driver.get("memory", "1g"),
        executor_memory=executor.get("memory", "1g"),
        driver_cores=driver.get("cores", 1),
        executor_cores=executor.get("cores", 1),
        driver_pod_template=k8s.get("driver_pod_template"),
        executor_pod_template=k8s.get("executor_pod_template"),
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    parser.add_argument(
        "--config", "-c",
        help="Path to YAML configuration file",
    )
    parser.add_argument(
        "--api-server",
        help="Kubernetes API server URL (e.g., https://k8s-api:6443)",
    )
    parser.add_argument(
        "--image",
        help="Spark container image (e.g., spark:3.5.0)",
    )
    parser.add_argument(
        "--app-jar",
        help="Application JAR or Python file (use local:// for bundled files)",
    )
    parser.add_argument(
        "--main-class",
        help="Main class for JVM applications",
    )
    parser.add_argument(
        "--app-name",
        help="Application name (lowercase alphanumeric, hyphens, dots)",
    )
    parser.add_argument(
        "--namespace", default="default",
        help="Kubernetes namespace (default: default)",
    )
    parser.add_argument(
        "--service-account", default="default",
        help="Kubernetes service account (default: default)",
    )
    parser.add_argument(
        "--executors", type=int, default=2,
        help="Number of executor instances (default: 2)",
    )
    parser.add_argument(
        "--driver-memory", default="1g",
        help="Driver memory (default: 1g)",
    )
    parser.add_argument(
        "--executor-memory", default="1g",
        help="Executor memory (default: 1g)",
    )
    parser.add_argument(
        "--driver-cores", type=int, default=1,
        help="Driver CPU cores (default: 1)",
    )
    parser.add_argument(
        "--executor-cores", type=int, default=1,
        help="Executor CPU cores (default: 1)",
    )
    parser.add_argument(
        "--deploy-mode", default="cluster", choices=["cluster", "client"],
        help="Deployment mode (default: cluster)",
    )
    parser.add_argument(
        "--spark-home",
        help="Path to Spark installation",
    )
    parser.add_argument(
        "--driver-template",
        help="Path to driver pod template YAML",
    )
    parser.add_argument(
        "--executor-template",
        help="Path to executor pod template YAML",
    )
    parser.add_argument(
        "--skip-prerequisites", action="store_true",
        help="Skip prerequisite checks",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Print the spark-submit command without executing",
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Enable verbose output",
    )
    parser.add_argument(
        "app_args", nargs="*",
        help="Arguments to pass to the Spark application",
    )

    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    # Load configuration
    if args.config:
        logger.info("Loading configuration from %s", args.config)
        yaml_data = load_yaml_config(args.config)
        config = create_config_from_yaml(yaml_data)
        api_server = yaml_data.get("kubernetes", {}).get("api_server", args.api_server)
        app_jar = yaml_data.get("application", {}).get("jar", args.app_jar)
        main_class = yaml_data.get("application", {}).get("main_class", args.main_class)
        app_name = yaml_data.get("application", {}).get("name", args.app_name)
        deploy_mode = yaml_data.get("application", {}).get("deploy_mode", args.deploy_mode)
        spark_home = yaml_data.get("spark_home", args.spark_home)
    else:
        config = create_config_from_args(args)
        api_server = args.api_server
        app_jar = args.app_jar
        main_class = args.main_class
        app_name = args.app_name
        deploy_mode = args.deploy_mode
        spark_home = args.spark_home

    # Validate required parameters
    if not api_server:
        parser.error("--api-server is required (or set in config file)")
    if not app_jar:
        parser.error("--app-jar is required (or set in config file)")
    if not config.container_image:
        parser.error("--image is required (or set in config file)")

    # Step 1: Prerequisites check
    if not args.skip_prerequisites:
        logger.info("Step 1/3: Checking prerequisites...")
        checker = PrerequisitesChecker(
            namespace=config.namespace,
            service_account=config.service_account,
        )
        report = checker.run_all_checks()
        print(report.summary())
        print()

        if not report.all_passed:
            logger.warning("Some prerequisites checks failed. Proceeding anyway...")
    else:
        logger.info("Step 1/3: Prerequisites check skipped")

    # Step 2: Validate configuration
    logger.info("Step 2/3: Validating configuration...")
    issues = config.validate()
    for issue in issues:
        if issue.startswith("ERROR"):
            logger.error(issue)
        else:
            logger.warning(issue)

    errors = [i for i in issues if i.startswith("ERROR")]
    if errors:
        logger.error("Configuration validation failed")
        sys.exit(1)

    # Step 3: Submit application
    logger.info("Step 3/3: Submitting application...")
    submitter = SparkK8sSubmitter(
        api_server=api_server,
        spark_home=spark_home,
        deploy_mode=deploy_mode,
    )

    if args.dry_run:
        cmd = submitter.build_command(
            app_resource=app_jar,
            main_class=main_class,
            app_name=app_name,
            config=config,
            app_args=args.app_args if args.app_args else None,
        )
        print("\nDry run - spark-submit command:")
        print(" \\\n  ".join(cmd))
        return

    result = submitter.submit(
        app_resource=app_jar,
        main_class=main_class,
        app_name=app_name,
        config=config,
        app_args=args.app_args if args.app_args else None,
        verbose=args.verbose,
    )

    if result.success:
        logger.info("Application submitted successfully!")
        if result.driver_pod_name:
            logger.info("Driver pod: %s", result.driver_pod_name)
            logger.info("View logs: kubectl logs -f %s -n %s", result.driver_pod_name, config.namespace)
            logger.info("Spark UI:  kubectl port-forward %s 4040:4040 -n %s", result.driver_pod_name, config.namespace)
    else:
        logger.error("Application submission failed")
        if result.error:
            logger.error("Error output:\n%s", result.error[:2000])
        sys.exit(1)


if __name__ == "__main__":
    main()
