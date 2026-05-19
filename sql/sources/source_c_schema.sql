-- =============================================================================
-- SOURCE C: transactional / ledger Postgres pattern
--
-- Represents an OLTP system that emits high-frequency, narrow transaction rows.
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

CREATE ROLE cdc_user WITH REPLICATION LOGIN PASSWORD 'cdc_user';
GRANT CONNECT ON DATABASE source_c TO cdc_user;
GRANT CREATE  ON DATABASE source_c TO cdc_user;

CREATE TABLE public.transaction_log (
    txn_id              BIGSERIAL PRIMARY KEY,
    reference_id        VARCHAR(60),
    branch_code         VARCHAR(40),
    txn_type            VARCHAR(30),
    txn_amount          NUMERIC(14,2),
    txn_date            DATE,
    txn_channel         VARCHAR(20),
    txn_reference       VARCHAR(60),
    posted_at           TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE public.entity_directory (
    entity_id           BIGSERIAL PRIMARY KEY,
    reference_id        VARCHAR(60),
    branch_code         VARCHAR(40),
    entity_role         VARCHAR(20),
    entity_name         VARCHAR(200),
    entity_address      VARCHAR(500),
    entity_phone        VARCHAR(20)
);

CREATE INDEX idx_txn_ref_branch ON public.transaction_log (reference_id, branch_code);
CREATE INDEX idx_txn_date ON public.transaction_log (txn_date);
CREATE INDEX idx_entity_ref ON public.entity_directory (reference_id, branch_code);

GRANT USAGE ON SCHEMA public TO cdc_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO cdc_user;

ALTER TABLE public.transaction_log REPLICA IDENTITY FULL;
ALTER TABLE public.entity_directory REPLICA IDENTITY FULL;
