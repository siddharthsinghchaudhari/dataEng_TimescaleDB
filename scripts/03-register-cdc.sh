#!/usr/bin/env bash
# =============================================================================
# 03-register-cdc.sh
# Registers Debezium connectors. Idempotent: deletes existing first.
# Checks BOTH connector state AND task state (the task is what matters).
# =============================================================================
set -euo pipefail

CONNECT_URL="http://localhost:8083"
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
POC_ROOT="$( cd "$SCRIPT_DIR/.." && pwd )"

echo ">>> Waiting for cdc_engine to be ready..."
for i in $(seq 1 60); do
    if curl -fsS "$CONNECT_URL/" >/dev/null 2>&1; then echo "    cdc_engine: ready"; break; fi
    sleep 5
done

if ! curl -fsS "$CONNECT_URL/" >/dev/null 2>&1; then
    echo "ERROR: cdc_engine did not become ready."
    echo "       Check: podman logs cdc_engine"
    exit 1
fi

echo ""
echo ">>> Registering connectors..."
for cfg in "$POC_ROOT"/configs/cdc-source-*.json; do
    name=$(basename "$cfg" .json)
    curl -fsS -X DELETE "$CONNECT_URL/connectors/$name" >/dev/null 2>&1 || true
    echo "    Registering $name..."
    curl -fsS -X POST -H "Content-Type: application/json" \
         --data "@$cfg" "$CONNECT_URL/connectors" \
         | python3 -m json.tool 2>/dev/null \
         || echo "    (response was not JSON)"
done

echo ""
echo ">>> Waiting 15 seconds for connectors to start and snapshot to begin..."
sleep 15

echo ""
echo ">>> Connector + task status:"
echo "    (BOTH must be RUNNING for the connector to actually be doing work)"
all_ok=true
for name in cdc-source-a cdc-source-b cdc-source-c; do
    json=$(curl -fsS "$CONNECT_URL/connectors/$name/status" 2>/dev/null || echo '{}')
    conn_state=$(echo "$json" | python3 -c 'import sys, json; d=json.load(sys.stdin); print(d.get("connector",{}).get("state","UNKNOWN"))' 2>/dev/null)
    task_state=$(echo "$json" | python3 -c 'import sys, json; d=json.load(sys.stdin); ts=d.get("tasks",[]); print(ts[0].get("state","NO_TASK") if ts else "NO_TASK")' 2>/dev/null)
    printf "    %-20s connector=%-10s task=%-10s\n" "$name:" "$conn_state" "$task_state"

    if [ "$task_state" = "FAILED" ]; then
        all_ok=false
        echo "      ERROR trace:"
        echo "$json" | python3 -c 'import sys, json; d=json.load(sys.stdin); ts=d.get("tasks",[]); print(ts[0].get("trace","")[:600] if ts else "")' 2>/dev/null | sed 's/^/        /'
    elif [ "$task_state" != "RUNNING" ]; then
        all_ok=false
    fi
done

echo ""
if $all_ok; then
    echo ">>> All connectors+tasks are RUNNING. Topics will populate over the next minute."
    echo ""
    echo ">>> Topics on broker:"
    podman exec broker rpk topic list 2>/dev/null | grep -E '^(NAME|src\.)' | sed 's/^/    /'
    echo ""
    echo "Next: pip install kafka-python psycopg2-binary && python scripts/04-sink.py"
else
    echo ">>> SOMETHING FAILED. See trace above."
    exit 1
fi
