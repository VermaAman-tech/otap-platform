# 🚀 OTAP: Open Telemetry & Analytics Platform

> **Production-grade, fully open-source data engineering platform** for high-volume telemetry ingestion, real-time stream processing, lakehouse analytics, and ML feature engineering.

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)](CONTRIBUTING.md)

## 🎯 Overview

OTAP is a comprehensive data platform designed to handle telemetry from distributed devices, sensors, or edge agents at scale. It demonstrates modern data engineering best practices using only open-source technologies.

### Key Capabilities

- **Real-time CDC** from operational databases (PostgreSQL → Kafka)
- **Stream Processing** with Apache Flink (enrichment, deduplication, CEP, windowing)
- **Lakehouse Architecture** with Iceberg + MinIO (bronze/silver/gold layers)
- **OLAP Engine** with ClickHouse for sub-second analytics
- **Time-series Store** with Cassandra for high-write telemetry
- **ELT Transformations** with dbt + Trino
- **Orchestration** with Apache Airflow
- **ML Feature Store** with Feast
- **Full Observability** (Prometheus, Grafana, Loki, Jaeger)
- **GitOps CI/CD** (GitHub Actions, ArgoCD, Terraform, Helm)

## 🏗️ Architecture

```
┌─────────────┐
│  Devices    │  (IoT, Mobile, Edge)
│  /Sensors   │
└──────┬──────┘
       │ HTTP/gRPC/MQTT
       ▼
┌─────────────────┐
│  Ingest Layer   │  (API Gateway, Rate Limiting)
└────────┬────────┘
         │
         ▼
   ┌──────────┐
   │  Kafka   │  (Event Backbone + Schema Registry)
   └────┬─────┘
        │
        ├──────────────┬──────────────┬──────────────┐
        ▼              ▼              ▼              ▼
   ┌────────┐    ┌─────────┐   ┌──────────┐   ┌──────────┐
   │ Flink  │    │Debezium │   │ ksqlDB   │   │   Sink   │
   │ Jobs   │    │  CDC    │   │(optional)│   │Connectors│
   └───┬────┘    └────┬────┘   └────┬─────┘   └────┬─────┘
       │              │              │              │
       ▼              ▼              ▼              ▼
   ┌──────────────────────────────────────────────────┐
   │           Storage & Analytics Layer              │
   ├──────────────────────────────────────────────────┤
   │  MinIO (Iceberg Lakehouse)  │  Cassandra (Hot)   │
   │  ClickHouse (OLAP)          │  Redis (Cache)     │
   └────────────┬─────────────────────────────────────┘
                │
         ┌──────┴───────┬──────────────┬────────────┐
         ▼              ▼              ▼            ▼
    ┌────────┐    ┌─────────┐   ┌──────────┐  ┌─────────┐
    │ Spark  │    │  Trino  │   │   dbt    │  │  Feast  │
    │ Batch  │    │ Queries │   │Transform │  │Features │
    └───┬────┘    └────┬────┘   └────┬─────┘  └────┬────┘
        │              │              │             │
        └──────────────┴──────┬───────┴─────────────┘
                              ▼
                       ┌──────────────┐
                       │   Airflow    │  (Orchestration)
                       └──────────────┘
                              │
                ┌─────────────┴─────────────┐
                ▼                           ▼
         ┌────────────┐             ┌─────────────┐
         │  Superset  │             │  DataHub    │
         │ Dashboards │             │  Metadata   │
         └────────────┘             └─────────────┘
                              │
                ┌─────────────┴─────────────────┐
                ▼                               ▼
         ┌────────────┐                 ┌──────────────┐
         │Prometheus  │                 │   Jaeger     │
         │  Grafana   │                 │   Tracing    │
         │   Loki     │                 │              │
         └────────────┘                 └──────────────┘
```

## 🛠️ Technology Stack

| Layer | Technologies |
|-------|-------------|
| **Message Bus** | Apache Kafka, Schema Registry (Apicurio) |
| **CDC** | Debezium (Kafka Connect) |
| **Stream Processing** | Apache Flink, ksqlDB |
| **Object Storage** | MinIO (S3-compatible) |
| **Table Format** | Apache Iceberg |
| **Batch Compute** | Apache Spark |
| **Time-Series DB** | Apache Cassandra |
| **OLAP Engine** | ClickHouse, Trino |
| **Transformations** | dbt Core |
| **Orchestration** | Apache Airflow |
| **Feature Store** | Feast |
| **Metadata** | DataHub, OpenLineage, Marquez |
| **Monitoring** | Prometheus, Grafana, Loki |
| **Tracing** | Jaeger |
| **Container Orchestration** | Kubernetes (K8s) |
| **Infrastructure** | Terraform, Helm |
| **CI/CD** | GitHub Actions, ArgoCD |
| **BI** | Apache Superset |

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose v2.0+
- Kubernetes cluster (kind/k3s/minikube for local, or cloud EKS/GKE/AKS)
- kubectl v1.24+
- Helm v3.10+
- Terraform v1.5+ (optional, for cloud infra)
- 16GB+ RAM for local development

### Local Development (Docker Compose)

```bash
# Clone the repository
git clone https://github.com/yourusername/OTAP-Platform.git
cd OTAP-Platform

# Start local environment
cd infra/docker
docker-compose up -d

# Verify all services are running
docker-compose ps

# Access UIs:
# - Kafka UI: http://localhost:8080
# - MinIO Console: http://localhost:9001 (admin/password)
# - Superset: http://localhost:8088 (admin/admin)
# - Grafana: http://localhost:3000 (admin/admin)
```

### Kubernetes Deployment

```bash
# Create local cluster (or use existing)
kind create cluster --config infra/k8s/kind-config.yaml

# Install platform using Helm
cd infra/helm
helm dependency update otap-platform
helm install otap otap-platform -n otap --create-namespace

# Check deployment status
kubectl get pods -n otap

# Port-forward services for local access
kubectl port-forward -n otap svc/kafka-ui 8080:8080
kubectl port-forward -n otap svc/grafana 3000:80
```

## 📊 Data Pipelines

### 1. CDC → Lakehouse → Analytics

```
PostgreSQL (Devices) 
  → Debezium → Kafka (cdc.devices)
  → Flink (enrich, validate) 
  → Iceberg (bronze/silver/gold)
  → dbt (transformations)
  → Trino (queries)
  → Superset (dashboards)
```

### 2. Real-time Event Processing

```
Device Events (HTTP/gRPC)
  → Kafka (raw-events)
  → Flink (dedupe, CEP, windowing)
  → Cassandra (hot storage)
  → ClickHouse (real-time OLAP)
  → Superset (live dashboards)
```

### 3. ML Feature Engineering

```
Raw Events → Flink → Feature Engineering
  → Feast Offline Store (Iceberg)
  → Feast Online Store (Redis)
  → ML Training (Spark MLlib)
  → Model Registry (MLflow)
```

## 📁 Repository Structure

```
OTAP-Platform/
├── apps/                       # Application services
│   ├── producer/              # Device event producer
│   ├── consumer/              # Event consumers
│   └── api-gateway/           # Ingestion API
├── pipelines/                 # Data pipelines
│   ├── flink-jobs/           # Flink streaming jobs
│   ├── spark-jobs/           # Spark batch jobs
│   └── dbt/                  # dbt transformation models
├── platform/                  # Platform configurations
│   ├── airflow/              # Airflow DAGs
│   ├── kafka/                # Kafka topics, connectors
│   ├── databases/            # Database schemas
│   └── observability/        # Monitoring configs
├── infra/                     # Infrastructure as Code
│   ├── docker/               # Docker Compose setup
│   ├── k8s/                  # Kubernetes manifests
│   ├── helm/                 # Helm charts
│   └── terraform/            # Terraform modules
├── tests/                     # Testing
│   ├── unit/
│   ├── integration/
│   └── e2e/
├── docs/                      # Documentation
│   ├── architecture/
│   ├── runbooks/
│   └── api/
└── .github/                   # CI/CD workflows
    └── workflows/
```

## 🧪 Testing

```bash
# Unit tests
cd pipelines/flink-jobs
mvn test

# Integration tests (uses Testcontainers)
cd tests/integration
pytest -v

# End-to-end tests
cd tests/e2e
./run-e2e-tests.sh
```

## 📖 Documentation

- [Architecture Overview](docs/architecture/OVERVIEW.md)
- [Development Guide](docs/DEVELOPMENT.md)
- [Deployment Guide](docs/DEPLOYMENT.md)
- [API Documentation](docs/api/README.md)
- [Runbooks](docs/runbooks/)

## 🎯 Roadmap

See our [detailed implementation roadmap](docs/ROADMAP.md) for sprint-by-sprint breakdown.

**Current Status**: Sprint 0 - Foundation Setup

## 🤝 Contributing

We welcome contributions! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📝 License

This project is licensed under the Apache License 2.0 - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

Built with amazing open-source projects:
- Apache Software Foundation (Kafka, Flink, Spark, Iceberg, Airflow, Superset)
- ClickHouse, Cassandra, Debezium
- CNCF (Prometheus, Grafana, Jaeger)
- dbt Labs, Feast, DataHub

## 📧 Contact

Questions? Open an issue or reach out to the maintainers.

---

⭐ **Star this repo** if you find it useful! PRs and issues welcome.
