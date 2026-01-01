# OTAP Platform - Local Development Guide

## Quick Start

### Prerequisites

Ensure you have the following installed:
- Docker Desktop (Windows/Mac) or Docker Engine (Linux) - v20.10+
- Docker Compose v2.0+
- At least 16GB RAM available for Docker
- 50GB free disk space

### 1. Start Local Environment

```bash
cd infra/docker
docker-compose up -d
```

This will start:
- Kafka + Zookeeper + Schema Registry
- PostgreSQL with sample data
- MinIO (object storage)
- ClickHouse (OLAP)
- Cassandra (time-series)
- Redis (caching)
- Kafka Connect with Debezium
- Prometheus + Grafana + Loki + Jaeger
- Apache Superset

### 2. Verify Services

```bash
# Check all services are running
docker-compose ps

# Expected output: all services should show "Up" status
```

### 3. Access UIs

| Service | URL | Credentials |
|---------|-----|-------------|
| Kafka UI | http://localhost:8080 | - |
| MinIO Console | http://localhost:9001 | admin/password |
| Grafana | http://localhost:3000 | admin/admin |
| Prometheus | http://localhost:9090 | - |
| Jaeger | http://localhost:16686 | - |
| Superset | http://localhost:8088 | admin/admin |
| ClickHouse | http://localhost:8123 | - |

### 4. Create Kafka Topics

```bash
# Make script executable
chmod +x platform/kafka/topics.sh

# Create topics
./platform/kafka/topics.sh
```

### 5. Deploy Debezium CDC Connector

```bash
# Wait for Kafka Connect to be ready
curl -s http://localhost:8083/connectors

# Deploy connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @platform/kafka/debezium-postgres-connector.json
```

Verify CDC is working:
```bash
# Check connector status
curl -s http://localhost:8083/connectors/debezium-postgres-connector/status | jq

# List CDC topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 | grep cdc
```

### 6. Start Device Event Producer

```bash
cd apps/producer

# Install dependencies
pip install -r requirements.txt

# Run producer
python producer.py
```

You should see:
```
INFO - Starting OTAP Device Event Producer
INFO - Target rate: 100 events/second
INFO - Produced 1000 events (100.23 events/sec)
```

### 7. Monitor Events in Kafka

Open Kafka UI at http://localhost:8080 and navigate to:
- Topics → `raw-events` - see incoming device telemetry
- Topics → `cdc.fleet.devices` - see CDC events from PostgreSQL

## Development Workflow

### Running Flink Jobs Locally

```bash
cd pipelines/flink-jobs

# Compile
mvn clean package

# Run locally (for testing)
flink run -c com.otap.flink.streaming.EventEnrichmentJob \
  target/flink-jobs-1.0-SNAPSHOT.jar
```

### Running dbt Models

```bash
cd pipelines/dbt

# Install dbt
pip install dbt-trino

# Install dependencies
dbt deps

# Compile models
dbt compile

# Run models
dbt run --target dev

# Run tests
dbt test
```

### Testing Queries

#### Query PostgreSQL
```bash
docker exec -it postgres psql -U otap -d fleetdb

# List devices
SELECT * FROM fleet.devices;

# Update a device (triggers CDC)
UPDATE fleet.devices SET status = 'maintenance' WHERE device_id = 'DEV-001';
```

#### Query ClickHouse
```bash
docker exec -it clickhouse clickhouse-client

# Check if events are flowing
SELECT count(*) FROM otap.device_events;

# Top devices by event count
SELECT device_id, count(*) as events
FROM otap.device_events
GROUP BY device_id
ORDER BY events DESC
LIMIT 10;
```

#### Query MinIO/Iceberg (via Trino)
```bash
# Start Trino CLI (once Trino is deployed)
docker exec -it trino trino

# List Iceberg tables
SHOW TABLES FROM iceberg.bronze;

# Query bronze events
SELECT * FROM iceberg.bronze.bronze_events LIMIT 10;
```

## Troubleshooting

### Services won't start

```bash
# Check logs
docker-compose logs -f [service-name]

# Common issues:
# 1. Port conflicts - stop other services using ports 3000, 5432, 8080, 9092
# 2. Insufficient memory - increase Docker memory to 16GB
# 3. Disk space - ensure 50GB free space
```

### Kafka Connect connector fails

```bash
# Check connector logs
docker-compose logs -f kafka-connect

# Delete and recreate
curl -X DELETE http://localhost:8083/connectors/debezium-postgres-connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @platform/kafka/debezium-postgres-connector.json
```

### PostgreSQL WAL issues

```bash
# Check PostgreSQL logs
docker-compose logs -f postgres

# Verify WAL level
docker exec postgres psql -U otap -d fleetdb -c "SHOW wal_level;"
# Should show: logical

# If not, restart PostgreSQL
docker-compose restart postgres
```

### Reset Everything

```bash
# Stop and remove all containers and volumes
docker-compose down -v

# Start fresh
docker-compose up -d
```

## Next Steps

1. **Deploy Flink to Kubernetes** - See `docs/DEPLOYMENT.md`
2. **Set up Airflow orchestration** - Configure DAGs in `platform/airflow/dags/`
3. **Build dashboards** - Create Superset dashboards
4. **Add monitoring** - Configure Grafana dashboards from `platform/observability/grafana/`

## Useful Commands

```bash
# View all topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Consume from a topic
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic raw-events \
  --from-beginning \
  --max-messages 10

# Check MinIO buckets
docker exec minio-init mc ls myminio/

# PostgreSQL shell
docker exec -it postgres psql -U otap -d fleetdb

# Redis CLI
docker exec -it redis redis-cli

# Check Prometheus targets
curl -s http://localhost:9090/api/v1/targets | jq
```
