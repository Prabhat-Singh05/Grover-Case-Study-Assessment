-- Read-only access to published events for data champions.
-- Run after tables_ddl.sql. Edit the names if yours differ.

-- 1. Descriptions (run as the owner of DT_EVENTS).
USE ROLE AIRFLOW;
USE SCHEMA RAW.ECOMMERCE_DATA;

COMMENT ON DYNAMIC TABLE DT_EVENTS IS 'Rental events, one row per event_id (latest update wins). Refreshed with a one-hour target lag.';
COMMENT ON COLUMN DT_EVENTS.event_id IS 'Unique business event ID';
COMMENT ON COLUMN DT_EVENTS.event_type IS 'rental_started, rental_renewed or rental_returned';
COMMENT ON COLUMN DT_EVENTS.event_timestamp IS 'When the event happened';
COMMENT ON COLUMN DT_EVENTS.event_updated_at IS 'When this version of the event was recorded';
COMMENT ON COLUMN DT_EVENTS.customer_id IS 'Customer identifier';
COMMENT ON COLUMN DT_EVENTS.order_id IS 'Order identifier';
COMMENT ON COLUMN DT_EVENTS.product_id IS 'Product identifier';
COMMENT ON COLUMN DT_EVENTS.country IS 'Two-letter country code';
COMMENT ON COLUMN DT_EVENTS.currency IS 'Currency of amount';
COMMENT ON COLUMN DT_EVENTS.amount IS 'Amount in currency, or NULL if the source value was invalid';
COMMENT ON COLUMN DT_EVENTS.schema_version IS 'Version of the source event schema';
COMMENT ON COLUMN DT_EVENTS.attributes IS 'Optional extra details, such as the reason for a correction';

-- 2. Read-only role (needs CREATE ROLE and MANAGE GRANTS).
USE ROLE SECURITYADMIN;

CREATE ROLE IF NOT EXISTS EVENTS_ANALYST;
GRANT ROLE EVENTS_ANALYST TO ROLE SYSADMIN;
GRANT USAGE ON WAREHOUSE INGESTION TO ROLE EVENTS_ANALYST;  -- use a separate warehouse in production
GRANT USAGE ON DATABASE RAW TO ROLE EVENTS_ANALYST;
GRANT USAGE ON SCHEMA RAW.ECOMMERCE_DATA TO ROLE EVENTS_ANALYST;
GRANT SELECT ON DYNAMIC TABLE RAW.ECOMMERCE_DATA.DT_EVENTS TO ROLE EVENTS_ANALYST;
-- Grant to each data champion: GRANT ROLE EVENTS_ANALYST TO USER <user_name>;

-- 3. Health checks (run as the owner).
USE ROLE AIRFLOW;
USE SCHEMA RAW.ECOMMERCE_DATA;

-- Minutes since a file was last loaded.
SELECT MAX(ingested_at) AS last_load,
       DATEDIFF('minute', MAX(ingested_at), CURRENT_TIMESTAMP()) AS minutes_ago
FROM RAW_EVENTS;

-- Recent dynamic table refreshes that did not succeed.
SELECT name, state, state_message, refresh_start_time
FROM TABLE(INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
    NAME => 'RAW.ECOMMERCE_DATA.DT_EVENTS'))
WHERE state IN ('FAILED', 'UPSTREAM_FAILED', 'CANCELLED')
ORDER BY refresh_start_time DESC;
