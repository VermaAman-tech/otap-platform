#!/bin/bash
# Create Kafka topics for OTAP platform

KAFKA_BROKER="localhost:9092"

echo "Creating Kafka topics..."

# Raw telemetry events from devices
kafka-topics --create --if-not-exists \
  --bootstrap-server $KAFKA_BROKER \
  --topic raw-events \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=604800000 \
  --config compression.type=snappy

# Enriched events after stream processing
kafka-topics --create --if-not-exists \
  --bootstrap-server $KAFKA_BROKER \
  --topic enriched-events \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=604800000 \
  --config compression.type=snappy

# Deduplicated events
kafka-topics --create --if-not-exists \
  --bootstrap-server $KAFKA_BROKER \
  --topic deduped-events \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=604800000

# Aggregated metrics (windowed)
kafka-topics --create --if-not-exists \
  --bootstrap-server $KAFKA_BROKER \
  --topic device-metrics-1min \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=86400000 \
  --config cleanup.policy=compact,delete

kafka-topics --create --if-not-exists \
  --bootstrap-server $KAFKA_BROKER \
  --topic device-metrics-5min \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=259200000 \
  --config cleanup.policy=compact,delete

kafka-topics --create --if-not-exists \
  --bootstrap-server $KAFKA_BROKER \
  --topic device-metrics-1hour \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=2592000000 \
  --config cleanup.policy=compact,delete

# Anomalies detected by Flink CEP
kafka-topics --create --if-not-exists \
  --bootstrap-server $KAFKA_BROKER \
  --topic anomalies \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=2592000000

# Device metadata (compacted topic for joins)
kafka-topics --create --if-not-exists \
  --bootstrap-server $KAFKA_BROKER \
  --topic device-metadata \
  --partitions 3 \
  --replication-factor 1 \
  --config cleanup.policy=compact \
  --config min.compaction.lag.ms=100

# Dead letter queue
kafka-topics --create --if-not-exists \
  --bootstrap-server $KAFKA_BROKER \
  --topic dlq-invalid-events \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=604800000

echo "Topics created successfully!"
echo ""
echo "Listing all topics:"
kafka-topics --list --bootstrap-server $KAFKA_BROKER
