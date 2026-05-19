#!/usr/bin/env bash
# =============================================================================
# 07-generate-traffic.sh
# Generates ongoing INSERT/UPDATE traffic on sources to validate CDC freshness.
# =============================================================================
set -euo pipefail

echo "Generating live traffic (Ctrl-C to stop)..."
i=900000

while true; do
    tenant=$(shuf -e tenant_x tenant_y tenant_z -n 1)

    podman exec source_a psql -U postgres -d source_a -q -c "
        INSERT INTO ${tenant}.order_header
            (order_id, customer_id, order_status, order_date, order_type, order_amount)
        VALUES
            ('${tenant}-ORD-LIVE-$(printf '%08d' $i)',
             '${tenant}-CUST-000001', 'pending', CURRENT_DATE, 'standard',
             $((RANDOM % 50000 + 1000)).00);" 2>/dev/null || true

    podman exec source_a psql -U postgres -d source_a -q -c "
        UPDATE ${tenant}.order_header SET order_status = 'closed', updated_at = NOW()
        WHERE order_id = '${tenant}-ORD-$(printf '%08d' $((i % 5000 + 1)))';" 2>/dev/null || true

    podman exec source_b psql -U postgres -d source_b -q -c "
        INSERT INTO public.activity_record
            (external_ref, activity_type, activity_status, region, branch_code,
             started_on, primary_actor, secondary_actor, actor_category,
             amount_quoted, amount_actual, event_count, record_category)
        VALUES
            ('EXT-LIVE-$(printf '%08d' $i)',
             'type_alpha', 'open', 'north', 'BR-0001',
             CURRENT_DATE, 'Live primary $i', 'Live secondary $i', 'cat_a',
             10000.00, 9000.00, 1, 'banking');" 2>/dev/null || true

    podman exec source_c psql -U postgres -d source_c -q -c "
        INSERT INTO public.transaction_log
            (reference_id, branch_code, txn_type, txn_amount, txn_date, txn_channel, txn_reference)
        VALUES
            ('REF-LIVE-$(printf '%08d' $i)', 'BR-0001', 'payment',
             5000.00, CURRENT_DATE, 'online',
             'TXN-LIVE-$(printf '%010d' $i)');" 2>/dev/null || true

    echo "[$(date +%H:%M:%S)] generated 4 events (i=$i, tenant=$tenant)"
    i=$((i + 1))
    sleep 3
done
