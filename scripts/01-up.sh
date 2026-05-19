#!/usr/bin/env bash
# =============================================================================
# 01-up.sh
# Brings up the entire POC stack using plain `podman` commands (no compose).
# =============================================================================
set -euo pipefail

NETWORK="poc-net"

# Image versions
PG_IMAGE="docker.io/library/postgres:16"
TIMESCALE_IMAGE="docker.io/timescale/timescaledb:latest-pg16"
REDPANDA_IMAGE="docker.redpanda.com/redpandadata/redpanda:v24.2.7"
CONSOLE_IMAGE="docker.redpanda.com/redpandadata/console:v2.7.2"
CONNECT_IMAGE="docker.io/debezium/connect:2.7.3.Final"

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
POC_ROOT="$( cd "$SCRIPT_DIR/.." && pwd )"

# Auto-detect SELinux: append :Z to volume mounts on SELinux-enforcing systems.
# (No-op on macOS / non-SELinux Linux.)
SEL=""
if command -v getenforce >/dev/null 2>&1 && [ "$(getenforce 2>/dev/null)" = "Enforcing" ]; then
    SEL=":Z"
fi

echo ">>> POC root: $POC_ROOT"
echo ">>> SELinux flag: '$SEL' (empty = not needed)"

# Network
podman network exists "$NETWORK" || podman network create "$NETWORK"

# Volumes
for vol in src_a_data src_b_data src_c_data target_data broker_data connect_data; do
    podman volume exists "$vol" || podman volume create "$vol"
done

# -----------------------------------------------------------------------------
# SOURCES
# -----------------------------------------------------------------------------
echo ">>> Starting source_a (Postgres - multi-tenant pattern)..."
podman run -d \
    --name source_a --hostname source_a --network "$NETWORK" \
    -p 5441:5432 \
    -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=source_a \
    -v src_a_data:/var/lib/postgresql/data \
    -v "$POC_ROOT/sql/sources/source_a_schema.sql:/docker-entrypoint-initdb.d/01-schema.sql:ro$SEL" \
    "$PG_IMAGE" \
    postgres -c wal_level=logical -c max_wal_senders=10 -c max_replication_slots=10 \
             -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.track=all

echo ">>> Starting source_b (Postgres - flat-table pattern)..."
podman run -d \
    --name source_b --hostname source_b --network "$NETWORK" \
    -p 5442:5432 \
    -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=source_b \
    -v src_b_data:/var/lib/postgresql/data \
    -v "$POC_ROOT/sql/sources/source_b_schema.sql:/docker-entrypoint-initdb.d/01-schema.sql:ro$SEL" \
    "$PG_IMAGE" \
    postgres -c wal_level=logical -c max_wal_senders=10 -c max_replication_slots=10 \
             -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.track=all

echo ">>> Starting source_c (Postgres - transactional pattern)..."
podman run -d \
    --name source_c --hostname source_c --network "$NETWORK" \
    -p 5443:5432 \
    -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=source_c \
    -v src_c_data:/var/lib/postgresql/data \
    -v "$POC_ROOT/sql/sources/source_c_schema.sql:/docker-entrypoint-initdb.d/01-schema.sql:ro$SEL" \
    "$PG_IMAGE" \
    postgres -c wal_level=logical -c max_wal_senders=10 -c max_replication_slots=10 \
             -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.track=all

# -----------------------------------------------------------------------------
# TARGET
# -----------------------------------------------------------------------------
echo ">>> Starting target_db (TimescaleDB)..."
podman run -d \
    --name target_db --hostname target_db --network "$NETWORK" \
    -p 5450:5432 \
    -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=analytics \
    -v target_data:/var/lib/postgresql/data \
    -v "$POC_ROOT/sql/target/01_bronze.sql:/docker-entrypoint-initdb.d/01_bronze.sql:ro$SEL" \
    -v "$POC_ROOT/sql/target/02_gold.sql:/docker-entrypoint-initdb.d/02_gold.sql:ro$SEL" \
    "$TIMESCALE_IMAGE" \
    postgres -c shared_preload_libraries=timescaledb,pg_stat_statements \
             -c pg_stat_statements.track=all -c max_connections=200

# -----------------------------------------------------------------------------
# BROKER (Redpanda)
# -----------------------------------------------------------------------------
echo ">>> Starting broker (Redpanda)..."
podman run -d \
    --name broker --hostname broker --network "$NETWORK" \
    -p 19092:19092 -p 18081:18081 -p 18082:18082 -p 9644:9644 \
    -v broker_data:/var/lib/redpanda/data \
    "$REDPANDA_IMAGE" \
    redpanda start \
        --kafka-addr internal://0.0.0.0:9092,external://0.0.0.0:19092 \
        --advertise-kafka-addr internal://broker:9092,external://localhost:19092 \
        --pandaproxy-addr internal://0.0.0.0:8082,external://0.0.0.0:18082 \
        --advertise-pandaproxy-addr internal://broker:8082,external://localhost:18082 \
        --schema-registry-addr internal://0.0.0.0:8081,external://0.0.0.0:18081 \
        --rpc-addr broker:33145 --advertise-rpc-addr broker:33145 \
        --mode dev-container --smp 1 --default-log-level=info

# -----------------------------------------------------------------------------
# Wait for prerequisites
# -----------------------------------------------------------------------------
echo ">>> Waiting for source DBs and target DB..."
for c in source_a source_b source_c target_db; do
    for i in $(seq 1 30); do
        if podman exec "$c" pg_isready -U postgres >/dev/null 2>&1; then
            echo "    $c: ready"; break
        fi
        sleep 2
    done
done

echo ">>> Waiting for broker..."
for i in $(seq 1 30); do
    if podman exec broker rpk cluster health 2>/dev/null | grep -q 'Healthy:.*true'; then
        echo "    broker: healthy"; break
    fi
    sleep 2
done

# -----------------------------------------------------------------------------
# CDC ENGINE
# -----------------------------------------------------------------------------
echo ">>> Starting cdc_engine (Debezium Connect)..."
podman run -d \
    --name cdc_engine --hostname cdc_engine --network "$NETWORK" \
    -p 8083:8083 \
    -e BOOTSTRAP_SERVERS=broker:9092 \
    -e GROUP_ID=cdc-cluster \
    -e CONFIG_STORAGE_TOPIC=_connect_configs \
    -e OFFSET_STORAGE_TOPIC=_connect_offsets \
    -e STATUS_STORAGE_TOPIC=_connect_status \
    -e CONFIG_STORAGE_REPLICATION_FACTOR=1 \
    -e OFFSET_STORAGE_REPLICATION_FACTOR=1 \
    -e STATUS_STORAGE_REPLICATION_FACTOR=1 \
    -e KEY_CONVERTER=org.apache.kafka.connect.json.JsonConverter \
    -e VALUE_CONVERTER=org.apache.kafka.connect.json.JsonConverter \
    -e KEY_CONVERTER_SCHEMAS_ENABLE=false \
    -e VALUE_CONVERTER_SCHEMAS_ENABLE=false \
    -v connect_data:/kafka/data \
    "$CONNECT_IMAGE"

# -----------------------------------------------------------------------------
# CONSOLE
# -----------------------------------------------------------------------------
echo ">>> Starting console (Redpanda Console)..."
podman run -d \
    --name console --hostname console --network "$NETWORK" \
    -p 8080:8080 \
    -e KAFKA_BROKERS=broker:9092 \
    -e KAFKA_SCHEMAREGISTRY_ENABLED=true \
    -e KAFKA_SCHEMAREGISTRY_URLS=http://broker:8081 \
    -e CONNECT_ENABLED=true \
    -e CONNECT_CLUSTERS_NAME=debezium \
    -e CONNECT_CLUSTERS_URL=http://cdc_engine:8083 \
    "$CONSOLE_IMAGE"

echo ""
echo "=============================================================================="
podman ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
echo "=============================================================================="
echo "  source_a:    localhost:5441    user=postgres pass=postgres"
echo "  source_b:    localhost:5442    user=postgres pass=postgres"
echo "  source_c:    localhost:5443    user=postgres pass=postgres"
echo "  target_db:   localhost:5450    user=postgres pass=postgres   db=analytics"
echo "    read-only: localhost:5450    user=dashboard_reader pass=reader"
echo "  broker:      localhost:19092"
echo "  cdc_engine:  http://localhost:8083"
echo "  console:     http://localhost:8080"
echo "=============================================================================="
echo ""
echo "Next: ./scripts/02-generate-data.sh"
