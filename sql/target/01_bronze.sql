-- =============================================================================
-- TARGET DB - BRONZE LAYER
-- Receives CDC data from all 3 sources. Each table has a `db_source` column
-- that identifies origin - the consolidation key. Hypertables provide time
-- partitioning and columnar compression.
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

CREATE SCHEMA bronze;
CREATE SCHEMA gold;

-- -----------------------------------------------------------------------------
-- Bronze tables for source_a (multi-tenant pattern)
-- -----------------------------------------------------------------------------
CREATE TABLE bronze.order_header (
    db_source       TEXT NOT NULL,
    tenant          TEXT NOT NULL,
    order_id        TEXT NOT NULL,
    customer_id     TEXT,
    order_status    TEXT,
    order_date      DATE,
    order_type      TEXT,
    order_amount    NUMERIC(12,2),
    cdc_op          CHAR(1),
    cdc_ts          TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (db_source, tenant, order_id, cdc_ts)
);
SELECT create_hypertable('bronze.order_header', 'cdc_ts',
    chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
CREATE INDEX idx_bronze_oh_lookup
    ON bronze.order_header (db_source, tenant, order_status, order_date);

CREATE TABLE bronze.order_line (
    db_source       TEXT NOT NULL,
    tenant          TEXT NOT NULL,
    line_id         BIGINT NOT NULL,
    order_id        TEXT,
    product_code    TEXT,
    quantity        INT,
    unit_price      NUMERIC(10,2),
    line_amount     NUMERIC(12,2),
    cdc_op          CHAR(1),
    cdc_ts          TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (db_source, tenant, line_id, cdc_ts)
);
SELECT create_hypertable('bronze.order_line', 'cdc_ts',
    chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);

CREATE TABLE bronze.customer (
    db_source       TEXT NOT NULL,
    tenant          TEXT NOT NULL,
    customer_id     TEXT NOT NULL,
    customer_name   TEXT,
    customer_type   TEXT,
    region          TEXT,
    cdc_op          CHAR(1),
    cdc_ts          TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (db_source, tenant, customer_id, cdc_ts)
);
SELECT create_hypertable('bronze.customer', 'cdc_ts',
    chunk_time_interval => INTERVAL '30 days', if_not_exists => TRUE);

-- -----------------------------------------------------------------------------
-- Bronze tables for source_b (single wide flat table)
-- -----------------------------------------------------------------------------
CREATE TABLE bronze.activity_record (
    db_source           TEXT NOT NULL,
    record_id           BIGINT NOT NULL,
    external_ref        TEXT,
    activity_type       TEXT,
    activity_status     TEXT,
    region              TEXT,
    branch_code         TEXT,
    started_on          DATE,
    completed_on        DATE,
    duration_days       INT,
    primary_actor       TEXT,
    secondary_actor     TEXT,
    actor_category      TEXT,
    amount_quoted       NUMERIC(15,2),
    amount_actual       NUMERIC(15,2),
    amount_recovered    NUMERIC(15,2),
    last_event_date     DATE,
    next_event_date     DATE,
    event_count         INT,
    record_category     TEXT,
    cdc_op              CHAR(1),
    cdc_ts              TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (db_source, record_id, cdc_ts)
);
SELECT create_hypertable('bronze.activity_record', 'cdc_ts',
    chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
CREATE INDEX idx_bronze_ar_lookup
    ON bronze.activity_record (region, branch_code, activity_status, started_on);

-- -----------------------------------------------------------------------------
-- Bronze tables for source_c (transactional)
-- -----------------------------------------------------------------------------
CREATE TABLE bronze.transaction_log (
    db_source           TEXT NOT NULL,
    txn_id              BIGINT NOT NULL,
    reference_id        TEXT,
    branch_code         TEXT,
    txn_type            TEXT,
    txn_amount          NUMERIC(14,2),
    txn_date            DATE,
    txn_channel         TEXT,
    txn_reference       TEXT,
    cdc_op              CHAR(1),
    cdc_ts              TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (db_source, txn_id, cdc_ts)
);
SELECT create_hypertable('bronze.transaction_log', 'cdc_ts',
    chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
CREATE INDEX idx_bronze_tl_lookup
    ON bronze.transaction_log (branch_code, txn_type, txn_date);

CREATE TABLE bronze.entity_directory (
    db_source           TEXT NOT NULL,
    entity_id           BIGINT NOT NULL,
    reference_id        TEXT,
    branch_code         TEXT,
    entity_role         TEXT,
    entity_name         TEXT,
    cdc_op              CHAR(1),
    cdc_ts              TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (db_source, entity_id, cdc_ts)
);
SELECT create_hypertable('bronze.entity_directory', 'cdc_ts',
    chunk_time_interval => INTERVAL '30 days', if_not_exists => TRUE);

-- -----------------------------------------------------------------------------
-- Compression policies: chunks older than 7 days get compressed
-- -----------------------------------------------------------------------------
ALTER TABLE bronze.order_header SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'db_source, tenant',
    timescaledb.compress_orderby = 'cdc_ts DESC'
);
ALTER TABLE bronze.order_line SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'db_source, tenant',
    timescaledb.compress_orderby = 'cdc_ts DESC'
);
ALTER TABLE bronze.activity_record SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'db_source, region',
    timescaledb.compress_orderby = 'cdc_ts DESC'
);
ALTER TABLE bronze.transaction_log SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'db_source, branch_code',
    timescaledb.compress_orderby = 'cdc_ts DESC'
);

SELECT add_compression_policy('bronze.order_header',     INTERVAL '7 days');
SELECT add_compression_policy('bronze.order_line',       INTERVAL '7 days');
SELECT add_compression_policy('bronze.activity_record',  INTERVAL '7 days');
SELECT add_compression_policy('bronze.transaction_log',  INTERVAL '7 days');

-- -----------------------------------------------------------------------------
-- Read-only role for dashboard / BI access
-- -----------------------------------------------------------------------------
CREATE ROLE dashboard_reader LOGIN PASSWORD 'reader';
GRANT CONNECT ON DATABASE analytics TO dashboard_reader;
GRANT USAGE ON SCHEMA bronze, gold TO dashboard_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA bronze TO dashboard_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO dashboard_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA bronze GRANT SELECT ON TABLES TO dashboard_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA gold   GRANT SELECT ON TABLES TO dashboard_reader;
