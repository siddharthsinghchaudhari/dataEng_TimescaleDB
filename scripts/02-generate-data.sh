#!/usr/bin/env bash
# =============================================================================
# 02-generate-data.sh
# Generates dummy data into the three source databases.
# Configurable via env vars: ROWS_A_ORDERS, ROWS_B_ACTIVITIES, ROWS_C_TXNS, etc.
# Re-running adds more rows (uses ON CONFLICT DO NOTHING).
# =============================================================================
set -euo pipefail

ROWS_A_ORDERS=${ROWS_A_ORDERS:-5000}
ROWS_A_CUSTOMERS=${ROWS_A_CUSTOMERS:-500}
ROWS_A_PRODUCTS=${ROWS_A_PRODUCTS:-200}
ROWS_B_ACTIVITIES=${ROWS_B_ACTIVITIES:-20000}
ROWS_C_TXNS=${ROWS_C_TXNS:-50000}
ROWS_C_ENTITIES=${ROWS_C_ENTITIES:-15000}

echo "=============================================================================="
echo "  source_a: $ROWS_A_PRODUCTS products + ($ROWS_A_CUSTOMERS customers + $ROWS_A_ORDERS orders) per tenant × 3"
echo "  source_b: $ROWS_B_ACTIVITIES activity_record rows"
echo "  source_c: $ROWS_C_TXNS transactions + $ROWS_C_ENTITIES entities"
echo "=============================================================================="

run_sql() {
    local container=$1
    local db=$2
    local sql=$3
    podman exec -i "$container" psql -U postgres -d "$db" -v ON_ERROR_STOP=1 -q <<< "$sql"
}

# source_a: products
echo ">>> source_a: products ($ROWS_A_PRODUCTS rows)..."
run_sql source_a source_a "
    INSERT INTO public.product_catalog (product_code, product_name, category, unit_price)
    SELECT 'PROD-' || LPAD(g::text, 6, '0'),
           'Product ' || g,
           (ARRAY['electronics','services','consumables','equipment','licenses'])[1 + (g % 5)],
           (random() * 5000 + 100)::numeric(10,2)
    FROM generate_series(1, $ROWS_A_PRODUCTS) g
    ON CONFLICT (product_code) DO NOTHING;
"

for tenant in tenant_x tenant_y tenant_z; do
    echo ">>> source_a/$tenant: customers ($ROWS_A_CUSTOMERS)..."
    run_sql source_a source_a "
        INSERT INTO ${tenant}.customer (customer_id, customer_name, customer_type, region)
        SELECT '${tenant}-CUST-' || LPAD(g::text, 6, '0'),
               'Customer ${tenant} ' || g,
               (ARRAY['retail','enterprise','government','sme','partner'])[1 + (g % 5)],
               (ARRAY['north','south','east','west','central'])[1 + (g % 5)]
        FROM generate_series(1, $ROWS_A_CUSTOMERS) g
        ON CONFLICT (customer_id) DO NOTHING;
    "

    echo ">>> source_a/$tenant: orders + lines ($ROWS_A_ORDERS orders)..."
    run_sql source_a source_a "
        WITH new_orders AS (
            INSERT INTO ${tenant}.order_header
                (order_id, customer_id, order_status, order_date, order_type, order_amount)
            SELECT '${tenant}-ORD-' || LPAD(g::text, 8, '0'),
                   '${tenant}-CUST-' || LPAD(((g % $ROWS_A_CUSTOMERS) + 1)::text, 6, '0'),
                   (ARRAY['pending','pending','approved','approved','shipped','closed','cancelled'])[1 + (g % 7)],
                   CURRENT_DATE - ((random() * 1095)::int),
                   (ARRAY['standard','express','bulk','recurring'])[1 + (g % 4)],
                   (random() * 100000 + 500)::numeric(12,2)
            FROM generate_series(1, $ROWS_A_ORDERS) g
            ON CONFLICT (order_id) DO NOTHING
            RETURNING order_id, order_amount
        )
        INSERT INTO ${tenant}.order_line (order_id, product_code, quantity, unit_price, line_amount)
        SELECT no.order_id,
               'PROD-' || LPAD((1 + ((random() * $ROWS_A_PRODUCTS)::int % $ROWS_A_PRODUCTS))::text, 6, '0'),
               (random() * 10 + 1)::int,
               (random() * 5000 + 100)::numeric(10,2),
               no.order_amount / (1 + (random() * 3)::int)
        FROM new_orders no, generate_series(1, 1 + (random() * 3)::int);
    "
done

echo ">>> source_b: activity_record ($ROWS_B_ACTIVITIES)..."
run_sql source_b source_b "
    INSERT INTO public.activity_record (
        external_ref, activity_type, activity_status, region, branch_code,
        started_on, completed_on, duration_days,
        primary_actor, secondary_actor, actor_category,
        amount_quoted, amount_actual, amount_recovered,
        last_event_date, next_event_date, event_count, record_category
    )
    SELECT 'EXT-' || LPAD(g::text, 8, '0'),
           (ARRAY['type_alpha','type_beta','type_gamma','type_delta','type_epsilon','type_zeta'])[1 + (g % 6)],
           (ARRAY['open','open','in_progress','in_progress','closed','closed','escalated'])[1 + (g % 7)],
           (ARRAY['north','south','east','west','central'])[1 + (g % 5)],
           'BR-' || LPAD(((g % 50) + 1)::text, 4, '0'),
           CURRENT_DATE - ((random() * 1825)::int),
           CASE WHEN (g % 7) >= 4 THEN CURRENT_DATE - ((random() * 100)::int) ELSE NULL END,
           (random() * 365 + 1)::int,
           'Actor Primary ' || g,
           'Actor Secondary ' || g,
           (ARRAY['cat_a','cat_b','cat_c','cat_d'])[1 + (g % 4)],
           (random() * 10000000 + 10000)::numeric(15,2),
           (random() * 8000000 + 5000)::numeric(15,2),
           (random() * 5000000)::numeric(15,2),
           CURRENT_DATE - ((random() * 30)::int),
           CURRENT_DATE + ((random() * 60)::int),
           (random() * 30 + 1)::int,
           (ARRAY['banking','recovery','dispute','compliance','review'])[1 + (g % 5)]
    FROM generate_series(1, $ROWS_B_ACTIVITIES) g
    ON CONFLICT (external_ref) DO NOTHING;
"

echo ">>> source_c: transaction_log ($ROWS_C_TXNS)..."
run_sql source_c source_c "
    INSERT INTO public.transaction_log (
        reference_id, branch_code, txn_type, txn_amount, txn_date, txn_channel, txn_reference
    )
    SELECT 'REF-' || LPAD((1 + (g % 10000))::text, 8, '0'),
           'BR-' || LPAD(((g % 50) + 1)::text, 4, '0'),
           (ARRAY['payment','refund','adjustment','fee','transfer'])[1 + (g % 5)],
           (random() * 100000 + 100)::numeric(14,2),
           CURRENT_DATE - ((random() * 1095)::int),
           (ARRAY['online','branch','mobile','partner','batch'])[1 + (g % 5)],
           'TXN-' || LPAD(g::text, 10, '0')
    FROM generate_series(1, $ROWS_C_TXNS) g;
"

echo ">>> source_c: entity_directory ($ROWS_C_ENTITIES)..."
run_sql source_c source_c "
    INSERT INTO public.entity_directory (
        reference_id, branch_code, entity_role, entity_name, entity_address, entity_phone
    )
    SELECT 'REF-' || LPAD((1 + (g % 10000))::text, 8, '0'),
           'BR-' || LPAD(((g % 50) + 1)::text, 4, '0'),
           (ARRAY['primary','secondary','observer'])[1 + (g % 3)],
           'Entity ' || g,
           'Address line ' || g || ', City ' || (g % 100),
           '+0-' || (1000000000 + (random() * 999999999)::bigint)::text
    FROM generate_series(1, $ROWS_C_ENTITIES) g;
"

echo ""
echo ">>> ANALYZE..."
podman exec source_a psql -U postgres -d source_a -c "ANALYZE;" >/dev/null
podman exec source_b psql -U postgres -d source_b -c "ANALYZE;" >/dev/null
podman exec source_c psql -U postgres -d source_c -c "ANALYZE;" >/dev/null

echo ""
echo "=============================================================================="
echo " Generated row counts"
echo "=============================================================================="
echo "source_a:"
podman exec source_a psql -U postgres -d source_a -c "
SELECT 'public.product_catalog'         AS tbl, count(*) FROM public.product_catalog
UNION ALL SELECT 'tenant_x.customer',     count(*) FROM tenant_x.customer
UNION ALL SELECT 'tenant_x.order_header', count(*) FROM tenant_x.order_header
UNION ALL SELECT 'tenant_x.order_line',   count(*) FROM tenant_x.order_line
UNION ALL SELECT 'tenant_y.order_header', count(*) FROM tenant_y.order_header
UNION ALL SELECT 'tenant_z.order_header', count(*) FROM tenant_z.order_header
ORDER BY tbl;
"

echo "source_b:"
podman exec source_b psql -U postgres -d source_b -c "
SELECT 'activity_record' AS tbl, count(*) FROM public.activity_record;
"

echo "source_c:"
podman exec source_c psql -U postgres -d source_c -c "
SELECT 'transaction_log' AS tbl, count(*) FROM public.transaction_log
UNION ALL SELECT 'entity_directory', count(*) FROM public.entity_directory;
"

echo ""
echo "Next: ./scripts/03-register-cdc.sh"
