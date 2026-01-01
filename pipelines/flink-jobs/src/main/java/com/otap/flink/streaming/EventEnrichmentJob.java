package com.otap.flink.streaming;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.Table;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.time.Duration;

/**
 * Flink streaming job for event enrichment and deduplication
 * 
 * Pipeline:
 * 1. Read from raw-events topic
 * 2. Parse and validate JSON events
 * 3. Deduplicate based on event_id
 * 4. Enrich with device metadata from compacted topic
 * 5. Write to enriched-events topic
 */
public class EventEnrichmentJob {

    private static final String KAFKA_BOOTSTRAP_SERVERS = "kafka:29092";
    private static final String SCHEMA_REGISTRY_URL = "http://schema-registry:8081";
    private static final String RAW_EVENTS_TOPIC = "raw-events";
    private static final String ENRICHED_EVENTS_TOPIC = "enriched-events";
    private static final String DEVICE_METADATA_TOPIC = "device-metadata";

    public static void main(String[] args) throws Exception {
        // Set up the streaming execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Enable checkpointing for exactly-once semantics
        env.enableCheckpointing(60000); // checkpoint every minute
        env.getCheckpointConfig().setCheckpointTimeout(180000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);

        // Kafka source for raw events
        KafkaSource<String> rawEventsSource = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
                .setTopics(RAW_EVENTS_TOPIC)
                .setGroupId("flink-enrichment-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // Kafka source for device metadata (compacted topic)
        KafkaSource<String> metadataSource = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
                .setTopics(DEVICE_METADATA_TOPIC)
                .setGroupId("flink-metadata-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // Create data streams
        DataStream<String> rawEvents = env.fromSource(
                rawEventsSource,
                WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(20))
                        .withTimestampAssigner((event, timestamp) -> extractTimestamp(event)),
                "Kafka Raw Events Source");

        DataStream<String> deviceMetadata = env.fromSource(
                metadataSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka Device Metadata Source");

        // Parse and validate events
        DataStream<DeviceEvent> parsedEvents = rawEvents
                .map(new EventParser())
                .filter(event -> event != null);

        // Deduplicate events based on event_id (using keyed state)
        DataStream<DeviceEvent> dedupedEvents = parsedEvents
                .keyBy(DeviceEvent::getEventId)
                .process(new DeduplicationFunction());

        // Parse device metadata
        DataStream<DeviceMetadata> parsedMetadata = deviceMetadata
                .map(new MetadataParser())
                .filter(metadata -> metadata != null);

        // Enrich events with device metadata (using broadcast state)
        DataStream<EnrichedEvent> enrichedEvents = dedupedEvents
                .keyBy(DeviceEvent::getDeviceId)
                .connect(parsedMetadata.broadcast())
                .process(new EnrichmentFunction());

        // Convert to JSON and write to Kafka
        DataStream<String> enrichedJson = enrichedEvents.map(new EnrichedEventSerializer());

        KafkaSink<String> enrichedSink = KafkaSink.<String>builder()
                .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(ENRICHED_EVENTS_TOPIC)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();

        enrichedJson.sinkTo(enrichedSink);

        // Execute the Flink job
        env.execute("OTAP Event Enrichment Job");
    }

    private static long extractTimestamp(String json) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            JsonNode node = mapper.readTree(json);
            return node.get("ts").asLong();
        } catch (Exception e) {
            return System.currentTimeMillis();
        }
    }

    // Event parser function
    static class EventParser implements MapFunction<String, DeviceEvent> {
        private final ObjectMapper mapper = new ObjectMapper();

        @Override
        public DeviceEvent map(String value) {
            try {
                JsonNode node = mapper.readTree(value);
                return new DeviceEvent(
                        node.get("event_id").asText(),
                        node.get("device_id").asText(),
                        node.get("ts").asLong(),
                        node.get("latitude").asDouble(),
                        node.get("longitude").asDouble(),
                        node.has("speed") ? node.get("speed").asDouble() : 0.0,
                        node.get("event_type").asText(),
                        node.get("payload").toString());
            } catch (Exception e) {
                // Log error and return null (will be filtered out)
                System.err.println("Failed to parse event: " + e.getMessage());
                return null;
            }
        }
    }

    // Metadata parser function
    static class MetadataParser implements MapFunction<String, DeviceMetadata> {
        private final ObjectMapper mapper = new ObjectMapper();

        @Override
        public DeviceMetadata map(String value) {
            try {
                JsonNode node = mapper.readTree(value);
                return new DeviceMetadata(
                        node.get("device_id").asText(),
                        node.get("device_type").asText(),
                        node.get("manufacturer").asText(),
                        node.get("model").asText());
            } catch (Exception e) {
                return null;
            }
        }
    }

    // Serializer for enriched events
    static class EnrichedEventSerializer implements MapFunction<EnrichedEvent, String> {
        private final ObjectMapper mapper = new ObjectMapper();

        @Override
        public String map(EnrichedEvent event) {
            try {
                ObjectNode node = mapper.createObjectNode();
                node.put("event_id", event.getEventId());
                node.put("device_id", event.getDeviceId());
                node.put("ts", event.getTimestamp());
                node.put("latitude", event.getLatitude());
                node.put("longitude", event.getLongitude());
                node.put("speed", event.getSpeed());
                node.put("event_type", event.getEventType());
                node.put("device_type", event.getDeviceType());
                node.put("manufacturer", event.getManufacturer());
                node.put("model", event.getModel());
                node.set("payload", mapper.readTree(event.getPayload()));
                return mapper.writeValueAsString(node);
            } catch (Exception e) {
                return "{}";
            }
        }
    }
}
