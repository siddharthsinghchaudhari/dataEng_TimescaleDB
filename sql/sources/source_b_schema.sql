-- =============================================================================
-- SOURCE B: single wide flat-table Postgres pattern
--
-- Represents a database where a denormalized analytical / reporting table
-- holds many columns, often built upstream by an ETL job or another MV.
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

CREATE ROLE cdc_user WITH REPLICATION LOGIN PASSWORD 'cdc_user';
GRANT CONNECT ON DATABASE source_b TO cdc_user;
GRANT CREATE  ON DATABASE source_b TO cdc_user;

CREATE TABLE public.activity_record (
    record_id           BIGSERIAL PRIMARY KEY,
    external_ref        VARCHAR(60) UNIQUE,
    activity_type       VARCHAR(40),
    activity_status     VARCHAR(20),
    region              VARCHAR(50),
    branch_code         VARCHAR(40),
    started_on          DATE,
    completed_on        DATE,
    duration_days       INT,
    primary_actor       VARCHAR(120),
    secondary_actor     VARCHAR(120),
    actor_category      VARCHAR(40),
    amount_quoted       NUMERIC(15,2),
    amount_actual       NUMERIC(15,2),
    amount_recovered    NUMERIC(15,2),
    last_event_date     DATE,
    next_event_date     DATE,
    event_count         INT,
    record_category     VARCHAR(50),
    created_at          TIMESTAMPTZ DEFAULT NOW(),
    updated_at          TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_activity_status_region ON public.activity_record (activity_status, region);
CREATE INDEX idx_activity_started ON public.activity_record (started_on);
CREATE INDEX idx_activity_branch ON public.activity_record (branch_code);

GRANT USAGE ON SCHEMA public TO cdc_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO cdc_user;

ALTER TABLE public.activity_record REPLICA IDENTITY FULL;
