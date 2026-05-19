-- =============================================================================
-- SOURCE A: multi-schema / multi-tenant Postgres pattern
--
-- Represents a database where many "tenants" each live in their own schema
-- with the same table layout. Aggregating across them today requires UNION ALL
-- across all schemas - exactly the pain point this POC addresses.
--
-- POC uses 3 tenants: tenant_x, tenant_y, tenant_z.
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- Replication user for the CDC engine.
-- Debezium needs:
--   * REPLICATION (login + read WAL via logical decoding)
--   * CONNECT on the database
--   * CREATE on the database (to auto-create publications)
--   * USAGE on every schema being replicated
--   * SELECT on every table being replicated
CREATE ROLE cdc_user WITH REPLICATION LOGIN PASSWORD 'cdc_user';
GRANT CONNECT ON DATABASE source_a TO cdc_user;
GRANT CREATE  ON DATABASE source_a TO cdc_user;

-- Three tenant schemas
CREATE SCHEMA tenant_x;
CREATE SCHEMA tenant_y;
CREATE SCHEMA tenant_z;

-- Generic loop: same 3 tables in each tenant schema
DO $$
DECLARE
    tenant TEXT;
BEGIN
    FOREACH tenant IN ARRAY ARRAY['tenant_x', 'tenant_y', 'tenant_z'] LOOP

        -- order_header: top-level entity per tenant
        EXECUTE format($f$
            CREATE TABLE %I.order_header (
                order_id        VARCHAR(40) PRIMARY KEY,
                customer_id     VARCHAR(40),
                order_status    VARCHAR(20),
                order_date      DATE,
                order_type      VARCHAR(20),
                order_amount    NUMERIC(12,2),
                created_at      TIMESTAMPTZ DEFAULT NOW(),
                updated_at      TIMESTAMPTZ DEFAULT NOW()
            )
        $f$, tenant);

        -- order_line: child rows
        EXECUTE format($f$
            CREATE TABLE %I.order_line (
                line_id         BIGSERIAL PRIMARY KEY,
                order_id        VARCHAR(40),
                product_code    VARCHAR(40),
                quantity        INT,
                unit_price      NUMERIC(10,2),
                line_amount     NUMERIC(12,2)
            )
        $f$, tenant);

        -- customer: dimension table per tenant
        EXECUTE format($f$
            CREATE TABLE %I.customer (
                customer_id     VARCHAR(40) PRIMARY KEY,
                customer_name   VARCHAR(200),
                customer_type   VARCHAR(20),
                region          VARCHAR(50)
            )
        $f$, tenant);

        -- Indexes
        EXECUTE format($f$
            CREATE INDEX idx_%s_oh_status ON %I.order_header (order_status, order_date)
        $f$, tenant, tenant);
        EXECUTE format($f$
            CREATE INDEX idx_%s_ol_order ON %I.order_line (order_id)
        $f$, tenant, tenant);

        -- Grants for CDC user
        EXECUTE format('GRANT USAGE ON SCHEMA %I TO cdc_user', tenant);
        EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO cdc_user', tenant);
        EXECUTE format('GRANT SELECT ON ALL SEQUENCES IN SCHEMA %I TO cdc_user', tenant);

    END LOOP;
END $$;

-- Reference table shared across tenants
CREATE TABLE public.product_catalog (
    product_code    VARCHAR(40) PRIMARY KEY,
    product_name    VARCHAR(200),
    category        VARCHAR(50),
    unit_price      NUMERIC(10,2)
);

GRANT USAGE ON SCHEMA public TO cdc_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;

-- REPLICA IDENTITY FULL: ensures CDC captures full row contents on UPDATE/DELETE
DO $$
DECLARE r RECORD;
BEGIN
    FOR r IN
        SELECT schemaname, tablename FROM pg_tables
        WHERE schemaname IN ('tenant_x', 'tenant_y', 'tenant_z', 'public')
          AND tablename NOT LIKE 'pg_%'
    LOOP
        EXECUTE format('ALTER TABLE %I.%I REPLICA IDENTITY FULL', r.schemaname, r.tablename);
    END LOOP;
END $$;
