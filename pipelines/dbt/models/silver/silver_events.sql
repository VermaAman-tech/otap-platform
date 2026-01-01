{{ config(
    materialized='incremental',
    unique_key='event_id',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
) }}

/*
Silver layer: Cleaned and validated device events
- Deduplicates events by event_id
- Validates data quality
- Adds derived fields
- Filters out invalid records
*/

WITH source AS (
    SELECT *
    FROM {{ source('iceberg', 'bronze_events') }}
    {% if is_incremental() %}
        WHERE ts > (SELECT COALESCE(MAX(ts), 0) FROM {{ this }})
    {% endif %}
),

cleaned AS (
    SELECT
        event_id,
        device_id,
        ts,
        latitude,
        longitude,
        speed,
        event_type,
        payload,
        -- Derived fields
        CAST(FROM_UNIXTIME(ts / 1000) AS TIMESTAMP) AS event_timestamp,
        DATE(FROM_UNIXTIME(ts / 1000)) AS event_date,
        HOUR(FROM_UNIXTIME(ts / 1000)) AS event_hour,
        
        -- Data quality flags
        CASE
            WHEN latitude IS NOT NULL 
                AND longitude IS NOT NULL
                AND latitude BETWEEN -90 AND 90
                AND longitude BETWEEN -180 AND 180
            THEN TRUE
            ELSE FALSE
        END AS has_valid_location,
        
        CASE
            WHEN speed >= 0 AND speed < 200 THEN TRUE
            ELSE FALSE
        END AS has_valid_speed,
        
        -- Current timestamp for tracking
        CURRENT_TIMESTAMP AS processed_at
        
    FROM source
    WHERE event_id IS NOT NULL
        AND device_id IS NOT NULL
        AND ts IS NOT NULL
),

-- Deduplicate by keeping the latest event per event_id
deduped AS (
    SELECT *
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY event_id 
                ORDER BY ts DESC
            ) AS rn
        FROM cleaned
    )
    WHERE rn = 1
)

SELECT
    event_id,
    device_id,
    ts,
    latitude,
    longitude,
    speed,
    event_type,
    payload,
    event_timestamp,
    event_date,
    event_hour,
    has_valid_location,
    has_valid_speed,
    processed_at
FROM deduped
WHERE has_valid_location = TRUE
    AND has_valid_speed = TRUE
