#!/usr/bin/env python3
"""Check Kubernetes cluster prerequisites for Spark deployment.

Verifies cluster connectivity, version, RBAC permissions, DNS, and
tool availability.

Usage:
    python scripts/check_prerequisites.py
    python scripts/check_prerequisites.py --namespace spark --service-account spark-sa
    python scripts/check_prerequisites.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.prerequisites.checker import PrerequisitesChecker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--namespace", "-n", default="default",
        help="Kubernetes namespace to check (default: default)",
    )
    parser.add_argument(
        "--service-account", "-s", default="default",
        help="Service account to check RBAC for (default: default)",
    )
    parser.add_argument(
        "--kubeconfig", "-k",
        help="Path to kubeconfig file",
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Enable verbose output",
    )

    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    logger.info("Checking Kubernetes prerequisites...")
    logger.info("Namespace: %s | Service Account: %s", args.namespace, args.service_account)

    checker = PrerequisitesChecker(
        namespace=args.namespace,
        service_account=args.service_account,
        kubeconfig=args.kubeconfig,
    )

    report = checker.run_all_checks()
    print()
    print(report.summary())

    if report.all_passed:
        logger.info("All prerequisites met. Ready for Spark deployment.")
        sys.exit(0)
    else:
        logger.warning("Some prerequisites are not met. Review the report above.")
        sys.exit(1)


if __name__ == "__main__":
    main()
