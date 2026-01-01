# OTAP Platform - Windows Quick Start Guide

## Prerequisites Check

Before starting, ensure you have:
- ✅ **Docker Desktop for Windows** installed and running
- ✅ At least **16GB RAM** allocated to Docker (Settings → Resources → Memory)
- ✅ **50GB free disk space**
- ✅ **Python 3.11+** installed
- ✅ **PowerShell 5.0+** (comes with Windows 10/11)

### Verify Docker Installation

```powershell
docker --version
docker-compose --version
```

## Step-by-Step Setup

### 1. Start Docker Compose Stack

Open PowerShell and navigate to the project:

```powershell
cd "C:\Users\Aman Verma\Downloads\OTAP-Platform\infra\docker"

# Start all services
docker-compose up -d
```

This will start:
- Kafka + Zookeeper + Schema Registry
- PostgreSQL with device data
- MinIO (object storage)
- ClickHouse (OLAP)
- Cassandra (time-series)
- Redis (caching)
- Kafka Connect + Debezium
- Prometheus, Grafana, Loki, Jaeger
- Apache Superset

**Expected output:**
```
Creating network "otap-network" ...
Creating zookeeper ... done
Creating postgres  ... done
Creating kafka     ... done
Creating minio     ... done
...
```

### 2. Verify All Services Are Running

```powershell
# Check status of all containers
docker-compose ps

# Should show all services as "Up"
```

### 3. Wait for Services to Initialize

```powershell
# Wait about 60 seconds for all services to fully start
Write-Host "Waiting for services to initialize..." -ForegroundColor Yellow
Start-Sleep -Seconds 60
```

### 4. Verify Kafka is Ready

```powershell
# Test Kafka connection
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

**Expected output:** Should list some internal Kafka topics (may be empty initially)

### 5. Create Kafka Topics

```powershell
# Navigate to project root
cd "C:\Users\Aman Verma\Downloads\OTAP-Platform"

# Create topics using Docker
docker exec kafka kafka-topics --create --if-not-exists `
  --bootstrap-server localhost:9092 `
  --topic raw-events `
  --partitions 6 `
  --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists `
  --bootstrap-server localhost:9092 `
  --topic enriched-events `
  --partitions 6 `
  --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists `
  --bootstrap-server localhost:9092 `
  --topic deduped-events `
  --partitions 6 `
  --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists `
  --bootstrap-server localhost:9092 `
  --topic device-metrics-1min `
  --partitions 6 `
  --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists `
  --bootstrap-server localhost:9092 `
  --topic anomalies `
  --partitions 3 `
  --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists `
  --bootstrap-server localhost:9092 `
  --topic device-metadata `
  --partitions 3 `
  --replication-factor 1 `
  --config cleanup.policy=compact

docker exec kafka kafka-topics --create --if-not-exists `
  --bootstrap-server localhost:9092 `
  --topic dlq-invalid-events `
  --partitions 3 `
  --replication-factor 1
```

### 6. Verify Topics Created

```powershell
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

**Expected output:**
```
anomalies
deduped-events
device-metadata
device-metrics-1min
dlq-invalid-events
enriched-events
raw-events
```

### 7. Deploy Debezium CDC Connector

```powershell
# Wait for Kafka Connect to be ready
Start-Sleep -Seconds 10

# Deploy the connector
Invoke-RestMethod -Uri "http://localhost:8083/connectors" `
  -Method POST `
  -ContentType "application/json" `
  -InFile "platform\kafka\debezium-postgres-connector.json"
```

### 8. Verify CDC Connector Status

```powershell
# Check connector status
Invoke-RestMethod -Uri "http://localhost:8083/connectors/debezium-postgres-connector/status" | ConvertTo-Json -Depth 10
```

**Expected output:** Should show `"state": "RUNNING"`

### 9. Start the Device Event Producer

Open a **new PowerShell window**:

```powershell
cd "C:\Users\Aman Verma\Downloads\OTAP-Platform\apps\producer"

# Install Python dependencies
pip install -r requirements.txt

# Run the producer
python producer.py
```

**Expected output:**
```
INFO - Starting OTAP Device Event Producer
INFO - Target rate: 100 events/second
INFO - Device count: 50
INFO - Kafka brokers: localhost:9092
INFO - Produced 1000 events (100.23 events/sec)
```

Keep this running in the background!

## Testing & Verification

### Test 1: Access Web UIs

Open these URLs in your browser:

| Service | URL | Credentials |
|---------|-----|-------------|
| **Kafka UI** | http://localhost:8080 | None |
| **MinIO Console** | http://localhost:9001 | admin / password |
| **Grafana** | http://localhost:3000 | admin / admin |
| **Prometheus** | http://localhost:9090 | None |
| **Jaeger** | http://localhost:16686 | None |
| **Superset** | http://localhost:8088 | admin / admin |

### Test 2: View Events in Kafka UI

1. Open http://localhost:8080
2. Click on **Topics**
3. Click on `raw-events`
4. Click **Messages** - you should see device events streaming in!

### Test 3: Query PostgreSQL

```powershell
# Connect to PostgreSQL
docker exec -it postgres psql -U otap -d fleetdb

# Inside PostgreSQL shell:
# List all devices
SELECT * FROM fleet.devices;

# Update a device (this will trigger CDC)
UPDATE fleet.devices SET status = 'maintenance' WHERE device_id = 'DEV-001';

# Exit
\q
```

### Test 4: Check CDC Topics

```powershell
# List CDC topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 | Select-String "cdc"

# Consume CDC messages
docker exec kafka kafka-console-consumer `
  --bootstrap-server localhost:9092 `
  --topic cdc.fleet.devices `
  --from-beginning `
  --max-messages 5
```

### Test 5: Query ClickHouse

```powershell
# Connect to ClickHouse
docker exec -it clickhouse clickhouse-client

# Inside ClickHouse shell:
# Show databases
SHOW DATABASES;

# Create test table (if not exists)
CREATE DATABASE IF NOT EXISTS otap;

# Count events (once Flink is running)
SELECT count(*) FROM otap.device_events;

# Exit
exit;
```

### Test 6: Check MinIO Buckets

```powershell
# List MinIO buckets
docker exec minio-init mc ls myminio/

# Should show: bronze, silver, gold, checkpoints
```

### Test 7: Monitor with Prometheus

1. Open http://localhost:9090
2. Go to **Status → Targets**
3. Verify all targets are **UP**
4. Try a query: `kafka_server_BrokerTopicMetrics_Count`

### Test 8: View Metrics in Grafana

1. Open http://localhost:3000
2. Login with admin/admin
3. Go to **Dashboards**
4. Explore available dashboards

## Monitoring Commands

### View Docker Logs

```powershell
# View all logs
docker-compose -f infra\docker\docker-compose.yml logs -f

# View specific service logs
docker-compose -f infra\docker\docker-compose.yml logs -f kafka
docker-compose -f infra\docker\docker-compose.yml logs -f postgres
docker-compose -f infra\docker\docker-compose.yml logs -f kafka-connect
```

### Check Resource Usage

```powershell
# See container resource usage
docker stats
```

### Check Kafka Consumer Lag

```powershell
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list

docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group flink-enrichment-consumer
```

## Troubleshooting

### Problem: Services Won't Start

```powershell
# Check Docker Desktop is running
# Increase memory: Docker Desktop → Settings → Resources → Memory (16GB)

# Check ports are available
netstat -ano | findstr "9092"   # Kafka
netstat -ano | findstr "5432"   # PostgreSQL
netstat -ano | findstr "8080"   # Kafka UI

# If ports are in use, stop conflicting services or modify docker-compose.yml
```

### Problem: Kafka Connect Fails

```powershell
# Check Kafka Connect logs
docker logs kafka-connect -f

# Restart Kafka Connect
docker restart kafka-connect

# Wait 30 seconds, then redeploy connector
Start-Sleep -Seconds 30
Invoke-RestMethod -Uri "http://localhost:8083/connectors" `
  -Method POST `
  -ContentType "application/json" `
  -InFile "platform\kafka\debezium-postgres-connector.json"
```

### Problem: Producer Can't Connect

```powershell
# Verify Kafka is accessible
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092

# Check producer logs for connection errors
# Ensure KAFKA_BOOTSTRAP_SERVERS in producer.py is 'localhost:9092'
```

### Reset Everything

```powershell
cd "C:\Users\Aman Verma\Downloads\OTAP-Platform\infra\docker"

# Stop and remove all containers and volumes
docker-compose down -v

# Start fresh
docker-compose up -d
```

## What's Working So Far

✅ **Infrastructure Layer**
- All 15+ services running in Docker
- Kafka cluster with Schema Registry
- PostgreSQL with sample device data
- Object storage (MinIO) with buckets
- Observability stack (Prometheus, Grafana, Loki, Jaeger)

✅ **Data Ingestion**
- Python producer generating 100 events/sec
- Events flowing to Kafka `raw-events` topic
- Debezium CDC capturing PostgreSQL changes

✅ **Monitoring**
- Kafka UI showing real-time topics
- Prometheus collecting metrics
- Grafana ready for dashboards

## Next Steps (Not Yet Running)

⏳ **Stream Processing** - Flink jobs need to be deployed to Kubernetes or run locally

⏳ **Transformations** - dbt models need Trino/Spark to be set up

⏳ **Analytics** - Superset dashboards need data sources configured

⏳ **Orchestration** - Airflow DAGs ready but need deployment

These require either:
1. Kubernetes deployment (see docs/DEPLOYMENT.md - to be created)
2. Running Flink jobs locally with `flink run`
3. Setting up Trino for dbt

## Quick Commands Reference

```powershell
# Start platform
cd "C:\Users\Aman Verma\Downloads\OTAP-Platform\infra\docker"
docker-compose up -d

# Stop platform
docker-compose down

# View logs
docker-compose logs -f

# Check status
docker-compose ps

# Start producer
cd "C:\Users\Aman Verma\Downloads\OTAP-Platform\apps\producer"
python producer.py

# Access PostgreSQL
docker exec -it postgres psql -U otap -d fleetdb

# Access ClickHouse
docker exec -it clickhouse clickhouse-client

# List Kafka topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Consume from topic
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic raw-events --from-beginning --max-messages 10
```

## Performance Tips

- **Docker Desktop Memory**: Allocate at least 16GB
- **Disk Space**: Monitor with `docker system df`
- **Clean Up**: Run `docker system prune` periodically
- **Logs**: Limit with `docker-compose logs --tail=100`

---

**🎉 You now have a production-grade data platform running locally!**
