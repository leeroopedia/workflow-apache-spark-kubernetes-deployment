#!/usr/bin/env python3
"""Build Spark Docker images for Kubernetes deployment.

Builds base JVM and optional PySpark Docker images from a Spark distribution.

Usage:
    python scripts/build_images.py --spark-home /opt/spark --tag 3.5.0
    python scripts/build_images.py --spark-home /opt/spark --tag 3.5.0 --repo myregistry.io --pyspark
    python scripts/build_images.py --spark-home /opt/spark --tag 3.5.0 --push
    python scripts/build_images.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.docker.image_builder import ImageBuildConfig, SparkImageBuilder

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
        "--spark-home", required=True,
        help="Path to Spark distribution directory",
    )
    parser.add_argument(
        "--repo", "-r", default="",
        help="Docker registry repository (e.g., myregistry.io/spark)",
    )
    parser.add_argument(
        "--tag", "-t", default="latest",
        help="Image tag (default: latest)",
    )
    parser.add_argument(
        "--pyspark", action="store_true",
        help="Also build PySpark image",
    )
    parser.add_argument(
        "--push", action="store_true",
        help="Push images to registry after building",
    )
    parser.add_argument(
        "--no-cache", action="store_true",
        help="Build without Docker cache",
    )
    parser.add_argument(
        "--minikube", "-m", action="store_true",
        help="Use minikube's Docker daemon",
    )
    parser.add_argument(
        "--uid", type=int, default=185,
        help="UID for spark process user (default: 185)",
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Enable verbose output",
    )

    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    logger.info("Building Spark Docker images...")
    logger.info("Spark home: %s", args.spark_home)
    logger.info("Tag: %s", args.tag)
    if args.repo:
        logger.info("Registry: %s", args.repo)

    try:
        builder = SparkImageBuilder(
            spark_home=args.spark_home,
            repo=args.repo,
        )

        config = ImageBuildConfig(
            spark_home=args.spark_home,
            repo=args.repo,
            tag=args.tag,
            uid=args.uid,
            no_cache=args.no_cache,
            use_minikube=args.minikube,
        )

        images = builder.build(tag=args.tag, pyspark=args.pyspark, config=config)

        print(f"\nBuilt {len(images)} image(s):")
        for img in images:
            print(f"  - {img}")

        if args.push:
            if not args.repo:
                logger.error("Cannot push without --repo")
                sys.exit(1)
            logger.info("Pushing images to registry...")
            pushed = builder.push(tag=args.tag, pyspark=args.pyspark)
            print(f"\nPushed {len(pushed)} image(s):")
            for img in pushed:
                print(f"  - {img}")

        logger.info("Image build completed successfully!")

    except FileNotFoundError as e:
        logger.error("File not found: %s", e)
        sys.exit(1)
    except RuntimeError as e:
        logger.error("Build failed: %s", e)
        sys.exit(1)


if __name__ == "__main__":
    main()
