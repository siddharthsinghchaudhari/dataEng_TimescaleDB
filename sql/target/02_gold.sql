-- =============================================================================
-- TARGET DB - GOLD LAYER (continuous aggregates + cross-source views)
--
-- Continuous aggregates refresh INCREMENTALLY (only new data),
-- unlike traditional Postgres MVs which rebuild fully each time.
-- =============================================================================

CREATE MATERIALIZED VIEW gold.orders_per_tenant_monthly
WITH (timescaledb.continuous) AS
SELECT
    db_source,
    tenant,
    time_bucket('1 month', cdc_ts) AS bucket,
    COUNT(*)                                              AS cdc_events,
    COUNT(DISTINCT order_id)                              AS distinct_orders,
    COUNT(*) FILTER (WHERE order_status = 'pending')      AS pending_events,
    COUNT(*) FILTER (WHERE order_status = 'closed')       AS closed_events,
    SUM(order_amount)                                     AS gross_amount
FROM bronze.order_header
GROUP BY db_source, tenant, bucket
WITH NO DATA;

SELECT add_continuous_aggregate_policy('gold.orders_per_tenant_monthly',
    start_offset      => INTERVAL '6 months',
    end_offset        => INTERVAL '1 hour',
    schedule_interval => INTERVAL '15 minutes');

CREATE MATERIALIZED VIEW gold.activity_per_region_monthly
WITH (timescaledb.continuous) AS
SELECT
    db_source,
    region,
    branch_code,
    time_bucket('1 month', cdc_ts) AS bucket,
    COUNT(DISTINCT record_id)                             AS distinct_records,
    COUNT(*) FILTER (WHERE activity_status = 'open')      AS open_events,
    COUNT(*) FILTER (WHERE activity_status = 'closed')    AS closed_events,
    SUM(amount_quoted)                                    AS total_quoted,
    SUM(amount_recovered)                                 AS total_recovered
FROM bronze.activity_record
GROUP BY db_source, region, branch_code, bucket
WITH NO DATA;

SELECT add_continuous_aggregate_policy('gold.activity_per_region_monthly',
    start_offset      => INTERVAL '6 months',
    end_offset        => INTERVAL '1 hour',
    schedule_interval => INTERVAL '15 minutes');

CREATE MATERIALIZED VIEW gold.txns_per_branch_daily
WITH (timescaledb.continuous) AS
SELECT
    db_source,
    branch_code,
    txn_type,
    time_bucket('1 day', cdc_ts) AS bucket,
    COUNT(*)               AS txn_count,
    SUM(txn_amount)        AS total_value,
    AVG(txn_amount)        AS avg_value
FROM bronze.transaction_log
GROUP BY db_source, branch_code, txn_type, bucket
WITH NO DATA;

SELECT add_continuous_aggregate_policy('gold.txns_per_branch_daily',
    start_offset      => INTERVAL '3 months',
    end_offset        => INTERVAL '30 minutes',
    schedule_interval => INTERVAL '10 minutes');

-- Cross-source consolidated view (the "impossible-with-source-MVs" case)
CREATE OR REPLACE VIEW gold.unified_activity AS
WITH a AS (
    SELECT 'source_a' AS source, tenant AS unit,
           COUNT(DISTINCT order_id) AS items,
           SUM(order_amount)        AS amount
    FROM bronze.order_header GROUP BY tenant
),
b AS (
    SELECT 'source_b' AS source, region AS unit,
           COUNT(DISTINCT record_id) AS items,
           SUM(amount_quoted)        AS amount
    FROM bronze.activity_record GROUP BY region
),
c AS (
    SELECT 'source_c' AS source, branch_code AS unit,
           COUNT(*)            AS items,
           SUM(txn_amount)     AS amount
    FROM bronze.transaction_log GROUP BY branch_code
)
SELECT * FROM a
UNION ALL SELECT * FROM b
UNION ALL SELECT * FROM c;

GRANT SELECT ON gold.unified_activity TO dashboard_reader;
