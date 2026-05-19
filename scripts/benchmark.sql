-- =============================================================================
-- benchmark.sql
-- Dashboard-style queries. Run with timing on.
-- =============================================================================
\timing on

\echo ''
\echo '=== Q1: Per-tenant order summary (consolidated across all sources) ==='
SELECT db_source, tenant,
       COUNT(DISTINCT order_id) AS distinct_orders,
       COUNT(*) FILTER (WHERE order_status = 'pending') AS pending,
       COUNT(*) FILTER (WHERE order_status = 'closed')  AS closed,
       SUM(order_amount) AS gross
FROM bronze.order_header
GROUP BY db_source, tenant
ORDER BY db_source, tenant;

\echo ''
\echo '=== Q2: Single-tenant filtered view ==='
SELECT order_status, COUNT(*) AS events,
       COUNT(DISTINCT order_id) AS distinct_orders
FROM bronze.order_header
WHERE db_source = 'source_a' AND tenant = 'tenant_x'
GROUP BY order_status
ORDER BY events DESC;

\echo ''
\echo '=== Q3: Activity rollup by region ==='
SELECT region,
       COUNT(DISTINCT record_id) AS records,
       SUM(amount_quoted) AS quoted,
       SUM(amount_recovered) AS recovered
FROM bronze.activity_record
GROUP BY region
ORDER BY records DESC;

\echo ''
\echo '=== Q4: Cross-source consolidated view (impossible-with-source-MVs) ==='
SELECT * FROM gold.unified_activity ORDER BY items DESC LIMIT 20;

\echo ''
\echo '=== Q5: Time-series - registrations per month per source ==='
SELECT db_source,
       date_trunc('month', order_date) AS month,
       COUNT(DISTINCT order_id) AS orders
FROM bronze.order_header
WHERE order_date >= CURRENT_DATE - INTERVAL '1 year'
GROUP BY db_source, month
ORDER BY month, db_source;

\echo ''
\echo '=== Q6: Continuous aggregate read ==='
SELECT db_source, tenant,
       SUM(distinct_orders) AS total_distinct,
       SUM(pending_events)  AS total_pending,
       SUM(gross_amount)    AS total_gross
FROM gold.orders_per_tenant_monthly
GROUP BY db_source, tenant
ORDER BY total_gross DESC NULLS LAST;

\echo ''
\echo '=== Q7: Bronze table sizes ==='
SELECT 'bronze.order_header' AS tbl, count(*) AS rows,
       pg_size_pretty(pg_total_relation_size('bronze.order_header')) AS size
FROM bronze.order_header
UNION ALL SELECT 'bronze.order_line', count(*),
       pg_size_pretty(pg_total_relation_size('bronze.order_line'))
FROM bronze.order_line
UNION ALL SELECT 'bronze.activity_record', count(*),
       pg_size_pretty(pg_total_relation_size('bronze.activity_record'))
FROM bronze.activity_record
UNION ALL SELECT 'bronze.transaction_log', count(*),
       pg_size_pretty(pg_total_relation_size('bronze.transaction_log'))
FROM bronze.transaction_log
UNION ALL SELECT 'bronze.entity_directory', count(*),
       pg_size_pretty(pg_total_relation_size('bronze.entity_directory'))
FROM bronze.entity_directory;
