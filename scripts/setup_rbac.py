#!/usr/bin/env python3
"""Generate and apply RBAC resources for Spark on Kubernetes.

Creates the namespace, service account, cluster role, and role binding
required for Spark to manage pods in Kubernetes.

Usage:
    python scripts/setup_rbac.py --namespace spark --service-account spark-sa
    python scripts/setup_rbac.py --namespace spark --dry-run
    python scripts/setup_rbac.py --help
"""

import argparse
import logging
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.kubernetes.config import generate_rbac_yaml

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
        "--namespace", "-n", default="spark",
        help="Kubernetes namespace (default: spark)",
    )
    parser.add_argument(
        "--service-account", "-s", default="spark-sa",
        help="Service account name (default: spark-sa)",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Print the YAML without applying it",
    )
    parser.add_argument(
        "--output", "-o",
        help="Write YAML to file instead of applying",
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Enable verbose output",
    )

    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    rbac_yaml = generate_rbac_yaml(
        namespace=args.namespace,
        service_account=args.service_account,
    )

    if args.dry_run or args.output:
        if args.output:
            Path(args.output).write_text(rbac_yaml)
            logger.info("RBAC YAML written to %s", args.output)
        else:
            print(rbac_yaml)
        return

    # Apply the RBAC configuration
    logger.info("Applying RBAC configuration...")
    logger.info("Namespace: %s | Service Account: %s", args.namespace, args.service_account)

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write(rbac_yaml)
        tmp_path = f.name

    try:
        result = subprocess.run(
            ["kubectl", "apply", "-f", tmp_path],
            capture_output=True, text=True,
        )
        if result.returncode == 0:
            print(result.stdout)
            logger.info("RBAC resources applied successfully")
        else:
            logger.error("Failed to apply RBAC: %s", result.stderr)
            sys.exit(1)
    finally:
        Path(tmp_path).unlink(missing_ok=True)


if __name__ == "__main__":
    main()
