#!/usr/bin/env bash
# =============================================================================
# 98-nuke-cdc.sh
# Resets the entire CDC pipeline state WITHOUT dropping containers or volumes.
# Use this when:
#   - Connector configs changed and you need a fresh snapshot
#   - Replication slots are stuck or corrupt
#   - Bronze tables got polluted with bad data
#   - You want to re-run the snapshot from scratch
#
# Clears, in order:
#   1. Kafka Connect connectors (connector definitions in _connect_configs)
#   2. Kafka Connect offsets (so 'snapshot.mode=initial' would re-snapshot)
#   3. Postgres replication slots and publications
#   4. Source-prefix Kafka topics (so old in-flight messages are gone)
#   5. Consumer group offsets (so the sink re-reads from the start)
#   6. Bronze tables (so target starts clean)
#
# After running, do: ./scripts/03-register-cdc.sh   (and start sink)
# =============================================================================
set -euo pipefail

CONNECT_URL="http://localhost:8083"

echo "WARNING: This wipes all CDC state, broker topics under 'src.*',"
echo "         Connect offsets, and bronze tables in target_db."
echo "         Source DB data is NOT touched."
read -p "Continue? [y/N] " ans
[[ "$ans" =~ ^[Yy]$ ]] || { echo "Aborted."; exit 0; }

echo ""
echo ">>> 1. Deleting connectors..."
for c in cdc-source-a cdc-source-b cdc-source-c; do
    echo "    DELETE $c"
    curl -s -X DELETE "$CONNECT_URL/connectors/$c" >/dev/null 2>&1 || true
done

echo ""
echo ">>> 2. Stopping cdc_engine to release Connect internal topics..."
podman stop cdc_engine >/dev/null 2>&1 || true

echo ""
echo ">>> 3. Deleting Connect internal topics (offsets, configs, status)..."
for t in _connect_offsets _connect_configs _connect_status; do
    echo "    DELETE $t"
    podman exec broker rpk topic delete "$t" 2>/dev/null || echo "    ($t didn't exist or already deleted)"
done

echo ""
echo ">>> 4. Dropping replication slots and publications on sources..."
for src in source_a source_b source_c; do
    echo "    $src:"
    podman exec "$src" psql -U postgres -d "$src" -c "
        SELECT pg_drop_replication_slot(slot_name)
        FROM pg_replication_slots WHERE slot_name LIKE 'cdc_%';
    " 2>&1 | grep -v "^$" | sed 's/^/      /' || true
    podman exec "$src" psql -U postgres -d "$src" -c "
        DROP PUBLICATION IF EXISTS dbz_publication;
    " 2>&1 | grep -v "^$" | sed 's/^/      /' || true
done

echo ""
echo ">>> 5. Deleting source-prefixed broker topics..."
for topic in $(podman exec broker rpk topic list 2>/dev/null | awk '/^src\./{print $1}'); do
    echo "    DELETE $topic"
    podman exec broker rpk topic delete "$topic" >/dev/null 2>&1 || true
done

echo ""
echo ">>> 6. Deleting consumer group..."
podman exec broker rpk group delete poc-sink 2>&1 | sed 's/^/    /' || true

echo ""
echo ">>> 7. Truncating bronze tables in target_db..."
podman exec target_db psql -U postgres -d analytics -c "
    TRUNCATE bronze.order_header, bronze.order_line, bronze.customer,
             bronze.activity_record, bronze.transaction_log, bronze.entity_directory;
" 2>&1 | sed 's/^/    /'

echo ""
echo ">>> 8. Restarting cdc_engine..."
podman start cdc_engine >/dev/null

echo ">>> Waiting for cdc_engine to come back up..."
for i in $(seq 1 30); do
    if curl -fsS "$CONNECT_URL/" >/dev/null 2>&1; then
        echo "    cdc_engine: ready"
        break
    fi
    sleep 2
done

echo ""
echo "=============================================================================="
echo " CDC state nuked. Next steps:"
echo "   1. ./scripts/03-register-cdc.sh   (re-register connectors, snapshot starts)"
echo "   2. python scripts/04-sink.py      (in another terminal, leave running)"
echo "   3. ./scripts/06-verify.sh         (check everything is healthy)"
echo "=============================================================================="
