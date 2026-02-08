# Apache Spark Kubernetes Deployment

> Deploy and run Apache Spark applications on Kubernetes with automated prerequisite checks, Docker image builds, RBAC setup, and pod lifecycle management.

## Overview

### What is this?

A Python-based workflow that automates the full process of running Apache Spark applications on a Kubernetes cluster. It handles everything from verifying your cluster is ready, building the right Docker images, configuring Kubernetes resources, submitting Spark jobs, and monitoring them until completion.

### Why use this?

Deploying Spark on Kubernetes involves multiple manual steps: checking RBAC permissions, building Docker images with the correct Spark runtime, setting up pod templates, constructing long `spark-submit` commands with the right `k8s://` master URL, and then monitoring pods across namespaces. This workflow automates each step with proper validation, so you can go from a Spark application JAR to a running Kubernetes job with a single command.

### When to use this?

This workflow is the right choice when:
- Your organization runs workloads on Kubernetes and wants Spark jobs alongside other services
- You need dynamic resource allocation across multiple Spark applications
- You want Kubernetes-native features (RBAC, namespaces, resource quotas) for Spark
- You're moving from standalone or YARN-based Spark to Kubernetes

**Example use cases:**
- Running nightly ETL pipelines as Spark jobs on a shared Kubernetes cluster
- Submitting ad-hoc data analysis jobs with automatic executor scaling
- CI/CD integration where Spark jobs run as part of a data validation pipeline

---

## Quick Start

### Prerequisites

- Python 3.10+
- A running Kubernetes cluster (v1.24+) with `kubectl` configured
- Docker (for building Spark images)
- Apache Spark distribution (3.4+ recommended)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-spark-kubernetes-deployment.git
cd workflow-apache-spark-kubernetes-deployment
pip install -r requirements.txt
```

### Basic Usage

```bash
# 1. Check that your cluster is ready
python scripts/check_prerequisites.py --namespace default

# 2. Build Spark Docker images
python scripts/build_images.py --spark-home /opt/spark --tag 3.5.0

# 3. Set up RBAC (if using a dedicated namespace)
python scripts/setup_rbac.py --namespace spark --service-account spark-sa

# 4. Deploy a Spark application
python scripts/deploy.py \
    --api-server https://your-k8s-api:6443 \
    --image spark:3.5.0 \
    --app-jar local:///opt/spark/examples/jars/spark-examples_2.12-3.5.0.jar \
    --main-class org.apache.spark.examples.SparkPi \
    --executors 3

# 5. Monitor the running application
python scripts/monitor.py --pod spark-pi-driver --namespace default --logs
```

Or use a configuration file:

```bash
python scripts/deploy.py --config config/default.yaml
```

---

## Project Structure

```
workflow-apache-spark-kubernetes-deployment/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   ├── default.yaml              # Default deployment configuration
│   └── minikube.yaml             # Local development config for minikube
├── src/
│   ├── __init__.py
│   ├── prerequisites/
│   │   ├── __init__.py
│   │   └── checker.py            # Cluster prerequisite verification
│   ├── docker/
│   │   ├── __init__.py
│   │   └── image_builder.py      # Docker image build and push
│   ├── kubernetes/
│   │   ├── __init__.py
│   │   └── config.py             # K8s config, RBAC, and pod templates
│   ├── submission/
│   │   ├── __init__.py
│   │   └── submitter.py          # spark-submit with k8s:// master
│   └── monitoring/
│       ├── __init__.py
│       └── lifecycle.py           # Pod monitoring and lifecycle mgmt
├── scripts/
│   ├── deploy.py                  # Full deployment workflow entry point
│   ├── check_prerequisites.py     # Standalone prerequisite checker
│   ├── build_images.py            # Docker image builder
│   ├── monitor.py                 # Application monitoring tool
│   └── setup_rbac.py             # RBAC resource generator/applier
├── k8s/
│   ├── spark-rbac.yaml           # Ready-to-apply RBAC manifest
│   └── templates/
│       ├── driver-template.yaml   # Driver pod template
│       └── executor-template.yaml # Executor pod template
└── tests/
    ├── __init__.py
    ├── test_config.py             # Configuration tests
    └── test_submitter.py          # Submission tests
```

**Why this structure?** The workflow maps to a DevOps/infrastructure deployment pipeline, so the code is organized by deployment stage: prerequisites checking, Docker image building, Kubernetes configuration, application submission, and monitoring. Each stage is a separate module that can be used independently or composed through the `deploy.py` entry point. The `k8s/` directory holds Kubernetes manifests that can be applied directly with `kubectl`, separate from the Python orchestration code.

---

## Configuration

### YAML Configuration

Copy and modify `config/default.yaml` for your environment:

```yaml
kubernetes:
  api_server: "https://your-k8s-api:6443"
  namespace: "spark"
  service_account: "spark-sa"
  container_image: "myregistry.io/spark:3.5.0"

application:
  name: "my-spark-job"
  jar: "local:///opt/spark/examples/jars/spark-examples_2.12-3.5.0.jar"
  main_class: "org.apache.spark.examples.SparkPi"
  deploy_mode: "cluster"

resources:
  driver:
    memory: "2g"
    cores: 1
  executor:
    memory: "4g"
    cores: 2
    instances: 4
```

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `kubernetes.api_server` | Kubernetes API server URL | Required |
| `kubernetes.namespace` | Target namespace | `default` |
| `kubernetes.service_account` | Service account for pods | `default` |
| `kubernetes.container_image` | Spark Docker image | Required |
| `resources.executor.instances` | Number of executor pods | `2` |
| `resources.driver.memory` | Driver memory allocation | `1g` |
| `resources.executor.memory` | Executor memory allocation | `1g` |
| `application.deploy_mode` | `cluster` (driver in pod) or `client` | `cluster` |

---

## Detailed Usage

### Step-by-Step Guide

#### 1. Prerequisites Verification

Check that your cluster can run Spark:

```bash
python scripts/check_prerequisites.py \
    --namespace spark \
    --service-account spark-sa
```

This verifies: kubectl is installed, cluster is reachable, Kubernetes version is compatible, RBAC permissions are granted, DNS is configured, and Docker is available.

#### 2. Docker Image Build

Build Spark images from a Spark distribution:

```bash
# Base JVM image
python scripts/build_images.py --spark-home /opt/spark --tag 3.5.0

# With PySpark support
python scripts/build_images.py --spark-home /opt/spark --tag 3.5.0 --pyspark

# Build and push to a registry
python scripts/build_images.py --spark-home /opt/spark --tag 3.5.0 \
    --repo myregistry.io --push

# Build with minikube's Docker daemon (no push needed)
python scripts/build_images.py --spark-home /opt/spark --tag 3.5.0 --minikube
```

#### 3. RBAC Setup

Create Kubernetes resources for Spark:

```bash
# Apply directly
python scripts/setup_rbac.py --namespace spark --service-account spark-sa

# Preview YAML without applying
python scripts/setup_rbac.py --namespace spark --dry-run

# Or apply the manifest directly
kubectl apply -f k8s/spark-rbac.yaml
```

#### 4. Application Submission

Submit via CLI arguments:

```bash
python scripts/deploy.py \
    --api-server https://your-k8s-api:6443 \
    --image myregistry.io/spark:3.5.0 \
    --namespace spark \
    --service-account spark-sa \
    --app-jar local:///opt/spark/examples/jars/spark-examples_2.12-3.5.0.jar \
    --main-class org.apache.spark.examples.SparkPi \
    --executors 4 \
    --executor-memory 4g \
    --driver-memory 2g
```

Preview the `spark-submit` command without running it:

```bash
python scripts/deploy.py --config config/default.yaml --dry-run
```

#### 5. Monitoring

```bash
# List all Spark pods
python scripts/monitor.py --list --namespace spark

# Check driver pod status
python scripts/monitor.py --pod spark-pi-driver --namespace spark

# Stream logs
python scripts/monitor.py --pod spark-pi-driver --namespace spark --follow

# Access Spark UI via port-forward
python scripts/monitor.py --pod spark-pi-driver --namespace spark --port-forward

# Wait for completion
python scripts/monitor.py --pod spark-pi-driver --namespace spark --wait

# Clean up completed pods
python scripts/monitor.py --cleanup --namespace spark
```

### Advanced Options

**Custom pod templates** for node affinity or GPU scheduling:

```bash
python scripts/deploy.py --config config/default.yaml \
    --driver-template k8s/templates/driver-template.yaml \
    --executor-template k8s/templates/executor-template.yaml
```

**Client mode** (driver runs locally, executors on K8s):

```bash
python scripts/deploy.py --config config/default.yaml --deploy-mode client
```

**PySpark applications:**

```bash
python scripts/deploy.py \
    --api-server https://your-k8s-api:6443 \
    --image myregistry.io/spark-py:3.5.0 \
    --app-jar local:///opt/spark/examples/src/main/python/pi.py \
    --executors 2
```

---

## Development

### Running Tests

```bash
python tests/test_config.py
python tests/test_submitter.py
```

Or with pytest:

```bash
pip install pytest
pytest tests/
```

---

## References

- [Apache Spark - Running on Kubernetes](https://spark.apache.org/docs/latest/running-on-kubernetes.html)
- [Apache Spark Repository](https://github.com/apache/spark)
- [Kubernetes Pod Templates](https://spark.apache.org/docs/latest/running-on-kubernetes.html#pod-template)
- [Spark Docker Image Tool](https://spark.apache.org/docs/latest/running-on-kubernetes.html#docker-images)

---

## License

Apache License 2.0
