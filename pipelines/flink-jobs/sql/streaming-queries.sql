-- Flink SQL DDL for creating tables and views

-- ===========================================
-- SOURCE TABLES (Kafka Topics)
-- ===========================================

-- Raw events from devices
CREATE TABLE raw_events (
    event_id STRING,
    device_id STRING,
    ts BIGINT,
    latitude DOUBLE,
    longitude DOUBLE,
    speed DOUBLE,
    event_type STRING,
    payload MAP<STRING, STRING>,
    event_time AS TO_TIMESTAMP_LTZ(ts, 3),
    WATERMARK FOR event_time AS event_time - INTERVAL '20' SECONDS
) WITH (
    'connector' = 'kafka',
    'topic' = 'raw-events',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-sql-consumer',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'true'
);

-- Device metadata (compacted topic)
CREATE TABLE device_metadata (
    device_id STRING PRIMARY KEY NOT ENFORCED,
    device_type STRING,
    manufacturer STRING,
    model STRING,
    firmware_version STRING,
    status STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'device-metadata',
    'properties.bootstrap.servers' = 'kafka:29092',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

-- ===========================================
-- SINK TABLES
-- ===========================================

-- Enriched events sink
CREATE TABLE enriched_events (
    event_id STRING,
    device_id STRING,
    ts BIGINT,
    latitude DOUBLE,
    longitude DOUBLE,
    speed DOUBLE,
    event_type STRING,
    device_type STRING,
    manufacturer STRING,
    model STRING,
    payload MAP<STRING, STRING>,
    PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'enriched-events',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false'
);

-- Deduped events (using deduplication)
CREATE TABLE deduped_events (
    event_id STRING,
    device_id STRING,
    ts BIGINT,
    latitude DOUBLE,
    longitude DOUBLE,
    speed DOUBLE,
    event_type STRING,
    payload MAP<STRING, STRING>,
    event_time TIMESTAMP_LTZ(3),
    PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'deduped-events',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json'
);

-- 1-minute windowed aggregates
CREATE TABLE device_metrics_1min (
    device_id STRING,
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    avg_speed DOUBLE,
    max_speed DOUBLE,
    min_speed DOUBLE,
    event_count BIGINT,
    avg_latitude DOUBLE,
    avg_longitude DOUBLE,
    PRIMARY KEY (device_id, window_start) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'device-metrics-1min',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json'
);

-- Anomalies detected by CEP
CREATE TABLE anomalies (
    anomaly_id STRING,
    device_id STRING,
    anomaly_type STRING,
    severity STRING,
    detected_at TIMESTAMP(3),
    details MAP<STRING, STRING>,
    PRIMARY KEY (anomaly_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'anomalies',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json'
);

-- ClickHouse sink for real-time analytics
CREATE TABLE clickhouse_events (
    event_id STRING,
    device_id STRING,
    ts BIGINT,
    latitude DOUBLE,
    longitude DOUBLE,
    speed DOUBLE,
    event_type STRING,
    device_type STRING,
    event_date DATE
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:clickhouse://clickhouse:8123/otap',
    'table-name' = 'device_events',
    'username' = 'otap',
    'password' = 'otap_password',
    'driver' = 'com.clickhouse.jdbc.ClickHouseDriver'
);

-- ===========================================
-- CONTINUOUS QUERIES (INSERT INTO)
-- ===========================================

-- Deduplication query: Keep only the latest event per event_id
INSERT INTO deduped_events
SELECT 
    event_id,
    device_id,
    ts,
    latitude,
    longitude,
    speed,
    event_type,
    payload,
    event_time
FROM (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY event_id 
            ORDER BY event_time DESC
        ) AS rn
    FROM raw_events
)
WHERE rn = 1;

-- Enrichment query: Join with device metadata
INSERT INTO enriched_events
SELECT 
    r.event_id,
    r.device_id,
    r.ts,
    r.latitude,
    r.longitude,
    r.speed,
    r.event_type,
    COALESCE(m.device_type, 'unknown') AS device_type,
    COALESCE(m.manufacturer, 'unknown') AS manufacturer,
    COALESCE(m.model, 'unknown') AS model,
    r.payload
FROM raw_events r
LEFT JOIN device_metadata FOR SYSTEM_TIME AS OF r.event_time AS m
ON r.device_id = m.device_id;

-- 1-minute tumbling window aggregates
INSERT INTO device_metrics_1min
SELECT 
    device_id,
    TUMBLE_START(event_time, INTERVAL '1' MINUTE) AS window_start,
    TUMBLE_END(event_time, INTERVAL '1' MINUTE) AS window_end,
    AVG(speed) AS avg_speed,
    MAX(speed) AS max_speed,
    MIN(speed) AS min_speed,
    COUNT(*) AS event_count,
    AVG(latitude) AS avg_latitude,
    AVG(longitude) AS avg_longitude
FROM raw_events
GROUP BY 
    device_id,
    TUMBLE(event_time, INTERVAL '1' MINUTE);

-- Anomaly detection: High speed alert
INSERT INTO anomalies
SELECT 
    CAST(UUID() AS STRING) AS anomaly_id,
    device_id,
    'high_speed' AS anomaly_type,
    CASE 
        WHEN speed > 150 THEN 'critical'
        WHEN speed > 120 THEN 'warning'
        ELSE 'info'
    END AS severity,
    event_time AS detected_at,
    MAP['speed', CAST(speed AS STRING), 'threshold', '120'] AS details
FROM raw_events
WHERE speed > 120;

-- Sink enriched events to ClickHouse
INSERT INTO clickhouse_events
SELECT 
    event_id,
    device_id,
    ts,
    latitude,
    longitude,
    speed,
    event_type,
    device_type,
    CAST(TO_TIMESTAMP_LTZ(ts, 3) AS DATE) AS event_date
FROM enriched_events;
