#!/bin/bash
# Quick start script for OTAP platform

set -e

echo "🚀 OTAP Platform - Quick Start"
echo "=============================="
echo ""

# Check prerequisites
echo "Checking prerequisites..."
command -v docker >/dev/null 2>&1 || { echo "❌ Docker is required but not installed. Aborting." >&2; exit 1; }
command -v docker-compose >/dev/null 2>&1 || { echo "❌ Docker Compose is required but not installed. Aborting." >&2; exit 1; }

echo "✅ Prerequisites met"
echo ""

# Start services
echo "Starting services..."
cd infra/docker
docker-compose up -d

echo ""
echo "⏳ Waiting for services to be ready..."
sleep 30

# Wait for Kafka
echo "Waiting for Kafka..."
timeout 120 bash -c 'until docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 2>/dev/null; do sleep 2; done' || {
    echo "❌ Kafka failed to start"
    exit 1
}
echo "✅ Kafka is ready"

 # Wait for PostgreSQL
echo "Waiting for PostgreSQL..."
timeout 60 bash -c 'until docker exec postgres pg_isready -U otap 2>/dev/null; do sleep 2; done' || {
    echo "❌ PostgreSQL failed to start"
    exit 1
}
echo "✅ PostgreSQL is ready"

# Create Kafka topics
echo ""
echo "Creating Kafka topics..."
cd ../..
bash platform/kafka/topics.sh

# Deploy Debezium connector
echo ""
echo "Deploying Debezium CDC connector..."
sleep 10  # Wait for Kafka Connect
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @platform/kafka/debezium-postgres-connector.json \
  2>/dev/null || echo "⚠️  Connector may already exist or Connect not ready yet"

echo ""
echo "✅ OTAP Platform is ready!"
echo ""
echo "📊 Access the following UIs:"
echo "  - Kafka UI:        http://localhost:8080"
echo "  - MinIO Console:   http://localhost:9001 (admin/password)"
echo "  - Grafana:         http://localhost:3000 (admin/admin)"
echo "  - Prometheus:      http://localhost:9090"
echo "  - Jaeger:          http://localhost:16686"
echo "  - Superset:        http://localhost:8088 (admin/admin)"
echo ""
echo "🔧 Next steps:"
echo "  1. Start the producer: cd apps/producer && python producer.py"
echo "  2. View events in Kafka UI: http://localhost:8080"
echo "  3. Check out docs/DEVELOPMENT.md for more details"
echo ""
