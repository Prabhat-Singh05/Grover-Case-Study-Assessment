-- Use the existing role, warehouse and create the destination if needed.
USE ROLE AIRFLOW;
USE WAREHOUSE INGESTION;
CREATE DATABASE IF NOT EXISTS RAW;
CREATE SCHEMA IF NOT EXISTS RAW.ECOMMERCE_DATA;
USE SCHEMA RAW.ECOMMERCE_DATA;

-- Airflow uploads pending S3 files here before copying them into RAW_EVENTS.
CREATE STAGE IF NOT EXISTS EVENTS_INTERNAL_STAGE;

-- Keep each original event alongside its S3 key, revision and row number.
CREATE TABLE IF NOT EXISTS RAW_EVENTS (
    payload VARIANT,
    source_file VARCHAR,
    source_etag VARCHAR,
    source_last_modified TIMESTAMP_TZ,
    file_row_number NUMBER,
    ingested_at TIMESTAMP_LTZ
) CHANGE_TRACKING = TRUE;

-- Snowflake refreshes this typed event table with a one-hour freshness target.
CREATE DYNAMIC TABLE IF NOT EXISTS DT_EVENTS
    TARGET_LAG = '1 hours'
    WAREHOUSE = INGESTION
    REFRESH_MODE = INCREMENTAL
AS
WITH typed AS (
    SELECT
        NULLIF(TRIM(STRIP_NULL_VALUE(payload:event_id)::VARCHAR), '') AS event_id,
        payload:event_type::VARCHAR AS event_type,
        TRY_TO_TIMESTAMP_TZ(STRIP_NULL_VALUE(payload:event_timestamp)::VARCHAR) AS event_timestamp,
        TRY_TO_TIMESTAMP_TZ(STRIP_NULL_VALUE(payload:event_updated_at)::VARCHAR) AS event_updated_at,
        payload:customer_id::VARCHAR AS customer_id,
        payload:order_id::VARCHAR AS order_id,
        payload:product_id::VARCHAR AS product_id,
        payload:country::VARCHAR AS country,
        payload:currency::VARCHAR AS currency,
        TRY_TO_DECIMAL(payload:amount::VARCHAR, 18, 2) AS amount,
        TRY_TO_NUMBER(payload:schema_version::VARCHAR) AS schema_version,
        payload:attributes AS attributes,
        ingested_at, source_file, source_etag, file_row_number
    FROM RAW_EVENTS
)
SELECT event_id, event_type, event_timestamp, event_updated_at, customer_id,
       order_id, product_id, country, currency, amount, schema_version, attributes
FROM typed
-- Publish only events with an ID and valid business timestamps.
WHERE event_id IS NOT NULL AND event_timestamp IS NOT NULL AND event_updated_at IS NOT NULL
-- Keep the latest update per event_id.
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY event_id
    ORDER BY event_updated_at DESC, ingested_at DESC, source_file DESC,
             source_etag DESC, file_row_number DESC
) = 1;
