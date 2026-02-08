#!/usr/bin/env python3
"""Monitor a Spark application running on Kubernetes.

Watches the driver pod, streams logs, and provides access to the Spark UI.

Usage:
    python scripts/monitor.py --pod spark-pi-driver --namespace spark
    python scripts/monitor.py --pod spark-pi-driver --logs --tail 100
    python scripts/monitor.py --pod spark-pi-driver --port-forward
    python scripts/monitor.py --list --namespace spark
    python scripts/monitor.py --cleanup --namespace spark
    python scripts/monitor.py --help
"""

import argparse
import logging
import signal
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.monitoring.lifecycle import SparkK8sMonitor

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
        "--pod", "-p",
        help="Driver pod name to monitor",
    )
    parser.add_argument(
        "--namespace", "-n", default="default",
        help="Kubernetes namespace (default: default)",
    )
    parser.add_argument(
        "--kubeconfig", "-k",
        help="Path to kubeconfig file",
    )

    action_group = parser.add_argument_group("Actions")
    action_group.add_argument(
        "--status", action="store_true",
        help="Show pod status",
    )
    action_group.add_argument(
        "--logs", action="store_true",
        help="Show driver pod logs",
    )
    action_group.add_argument(
        "--follow", "-f", action="store_true",
        help="Follow (stream) logs in real-time",
    )
    action_group.add_argument(
        "--tail", type=int,
        help="Number of recent log lines to show",
    )
    action_group.add_argument(
        "--wait", action="store_true",
        help="Wait for pod to complete",
    )
    action_group.add_argument(
        "--port-forward", action="store_true",
        help="Port-forward to access Spark UI (localhost:4040)",
    )
    action_group.add_argument(
        "--local-port", type=int, default=4040,
        help="Local port for port-forwarding (default: 4040)",
    )
    action_group.add_argument(
        "--list", action="store_true",
        help="List all Spark pods in the namespace",
    )
    action_group.add_argument(
        "--describe", action="store_true",
        help="Show detailed pod description",
    )
    action_group.add_argument(
        "--events", action="store_true",
        help="Show pod events",
    )
    action_group.add_argument(
        "--cleanup", action="store_true",
        help="Delete completed Spark pods",
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Enable verbose output",
    )

    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    monitor = SparkK8sMonitor(
        namespace=args.namespace,
        kubeconfig=args.kubeconfig,
    )

    # List pods
    if args.list:
        pods = monitor.list_spark_pods()
        if not pods:
            print("No Spark pods found in namespace:", args.namespace)
        else:
            print(f"Spark pods in namespace '{args.namespace}':")
            print(f"{'NAME':<50} {'PHASE':<12} {'READY':<8} {'RESTARTS':<10} {'NODE'}")
            print("-" * 100)
            for pod in pods:
                print(
                    f"{pod.name:<50} {pod.phase.value:<12} "
                    f"{str(pod.ready):<8} {pod.restarts:<10} {pod.node or '<none>'}"
                )
        return

    # Cleanup
    if args.cleanup:
        deleted = monitor.cleanup_completed_pods()
        print(f"Deleted {deleted} completed pod(s)")
        return

    # Pod-specific actions require --pod
    if not args.pod:
        parser.error("--pod is required for this action")

    # Status (default if no specific action)
    if args.status or not any([args.logs, args.follow, args.wait, args.port_forward, args.describe, args.events]):
        status = monitor.get_driver_pod_status(args.pod)
        print(f"Pod: {status.name}")
        print(f"Phase: {status.phase.value}")
        print(f"Ready: {status.ready}")
        print(f"Restarts: {status.restarts}")
        print(f"Node: {status.node or '<none>'}")

    # Logs
    if args.logs or args.follow:
        logs = monitor.get_driver_logs(
            args.pod,
            follow=args.follow,
            tail_lines=args.tail,
        )
        print(logs)

    # Wait for completion
    if args.wait:
        final_status = monitor.wait_for_completion(args.pod)
        print(f"\nPod {args.pod} completed with phase: {final_status.phase.value}")
        if final_status.phase.value == "Succeeded":
            sys.exit(0)
        else:
            sys.exit(1)

    # Port-forward
    if args.port_forward:
        try:
            process = monitor.port_forward(args.pod, local_port=args.local_port)
            print(f"Spark UI available at http://localhost:{args.local_port}")
            print("Press Ctrl+C to stop port-forwarding")

            def handle_signal(sig, frame):
                process.terminate()
                sys.exit(0)

            signal.signal(signal.SIGINT, handle_signal)
            process.wait()
        except RuntimeError as e:
            logger.error("Port-forward failed: %s", e)
            sys.exit(1)

    # Describe
    if args.describe:
        print(monitor.describe_pod(args.pod))

    # Events
    if args.events:
        print(monitor.get_pod_events(args.pod))


if __name__ == "__main__":
    main()
