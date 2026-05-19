#!/usr/bin/env bash
# =============================================================================
# 06-verify.sh
# Health check across all components.
# =============================================================================
set -euo pipefail

CONNECT_URL="http://localhost:8083"

echo "=== Container status ==="
podman ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

echo ""
echo "=== Source DB row counts ==="
echo "source_a:"
podman exec source_a psql -U postgres -d source_a -tAc "
    SELECT 'tenant_x.order_header: ' || count(*) FROM tenant_x.order_header
    UNION ALL SELECT 'tenant_y.order_header: ' || count(*) FROM tenant_y.order_header
    UNION ALL SELECT 'tenant_z.order_header: ' || count(*) FROM tenant_z.order_header;
" | sed 's/^/  /'

echo "source_b:"
podman exec source_b psql -U postgres -d source_b -tAc "
    SELECT 'activity_record: ' || count(*) FROM public.activity_record;
" | sed 's/^/  /'

echo "source_c:"
podman exec source_c psql -U postgres -d source_c -tAc "
    SELECT 'transaction_log: '   || count(*) FROM public.transaction_log
    UNION ALL SELECT 'entity_directory: ' || count(*) FROM public.entity_directory;
" | sed 's/^/  /'

echo ""
echo "=== CDC connector + task status ==="
for name in cdc-source-a cdc-source-b cdc-source-c; do
    json=$(curl -fsS "$CONNECT_URL/connectors/$name/status" 2>/dev/null || echo '{}')
    conn_state=$(echo "$json" | python3 -c 'import sys, json; d=json.load(sys.stdin); print(d.get("connector",{}).get("state","UNKNOWN"))' 2>/dev/null || echo "NOT_FOUND")
    task_state=$(echo "$json" | python3 -c 'import sys, json; d=json.load(sys.stdin); ts=d.get("tasks",[]); print(ts[0].get("state","NO_TASK") if ts else "NO_TASK")' 2>/dev/null || echo "NO_TASK")
    printf "  %-20s connector=%-10s task=%-10s\n" "$name:" "$conn_state" "$task_state"
done

echo ""
echo "=== Replication slots ==="
for src in source_a source_b source_c; do
    echo "  $src:"
    podman exec "$src" psql -U postgres -d "$src" -tAc "
        SELECT '    ' || slot_name || ' active=' || active || ' plugin=' || plugin
        FROM pg_replication_slots;" 2>/dev/null
done

echo ""
echo "=== Topic message counts ==="
podman exec broker rpk topic list 2>/dev/null \
    | awk '/^src\./{printf "  %-50s msgs=%s\n", $1, $3}'

echo ""
echo "=== Bronze table row counts ==="
podman exec target_db psql -U postgres -d analytics -c "
SELECT 'bronze.order_header'    AS tbl, count(*) FROM bronze.order_header
UNION ALL SELECT 'bronze.order_line',     count(*) FROM bronze.order_line
UNION ALL SELECT 'bronze.customer',       count(*) FROM bronze.customer
UNION ALL SELECT 'bronze.activity_record', count(*) FROM bronze.activity_record
UNION ALL SELECT 'bronze.transaction_log', count(*) FROM bronze.transaction_log
UNION ALL SELECT 'bronze.entity_directory', count(*) FROM bronze.entity_directory
ORDER BY tbl;
"
