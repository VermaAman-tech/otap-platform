{{ config(
    materialized='table',
    tags=['gold', 'analytics', 'daily']
) }}

/*
Gold layer: Daily device analytics
Aggregates device metrics by device and day
Ready for BI dashboards and reporting
*/

WITH silver_events AS (
    SELECT *
    FROM {{ ref('silver_events') }}
),

daily_aggregates AS (
    SELECT
        device_id,
        event_date,
        
        -- Count metrics
        COUNT(DISTINCT event_id) AS total_events,
        COUNT(DISTINCT event_hour) AS active_hours,
        
        -- Speed metrics
        AVG(speed) AS avg_speed,
        MIN(speed) AS min_speed,
        MAX(speed) AS max_speed,
        STDDEV(speed) AS stddev_speed,
        APPROX_PERCENTILE(speed, 0.50) AS median_speed,
        APPROX_PERCENTILE(speed, 0.95) AS p95_speed,
        
        -- Distance estimation (simplified)
        SUM(speed / 3600) AS estimated_distance_km,
        
        -- Location metrics
        AVG(latitude) AS avg_latitude,
        AVG(longitude) AS avg_longitude,
        MIN(latitude) AS min_latitude,
        MAX(latitude) AS max_latitude,
        MIN(longitude) AS min_longitude,
        MAX(longitude) AS max_longitude,
        
        -- Event type distribution
        SUM(CASE WHEN event_type = 'telemetry' THEN 1 ELSE 0 END) AS telemetry_count,
        SUM(CASE WHEN event_type = 'alert' THEN 1 ELSE 0 END) AS alert_count,
        SUM(CASE WHEN event_type = 'status' THEN 1 ELSE 0 END) AS status_count,
        SUM(CASE WHEN event_type = 'diagnostic' THEN 1 ELSE 0 END) AS diagnostic_count,
        
        -- Temporal metrics
        MIN(event_timestamp) AS first_event_time,
        MAX(event_timestamp) AS last_event_time,
        
        -- Current timestamp
        CURRENT_TIMESTAMP AS calculated_at
        
    FROM silver_events
    GROUP BY device_id, event_date
)

SELECT
    *,
    -- Derived metrics
    CAST((TIMESTAMP_DIFF('second', last_event_time, first_event_time) / 3600.0) AS DOUBLE) AS active_duration_hours,
    CASE
        WHEN total_events > 1000 THEN 'high_activity'
        WHEN total_events > 100 THEN 'medium_activity'
        ELSE 'low_activity'
    END AS activity_level,
    CASE
        WHEN avg_speed > 80 THEN 'high_speed'
        WHEN avg_speed > 40 THEN 'medium_speed'
        ELSE 'low_speed'
    END AS speed_category
FROM daily_aggregates
