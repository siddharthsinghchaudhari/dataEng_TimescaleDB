#!/usr/bin/env bash
# =============================================================================
# 99-down.sh
# Stop and remove all containers. Pass --volumes to also delete data.
# =============================================================================
set -euo pipefail

CONTAINERS=(console cdc_engine broker target_db source_a source_b source_c)
VOLUMES=(src_a_data src_b_data src_c_data target_data broker_data connect_data)
NETWORK="poc-net"

WIPE_VOLS=false
WIPE_NET=false
for arg in "$@"; do
    case "$arg" in
        --volumes|-v) WIPE_VOLS=true ;;
        --network)    WIPE_NET=true ;;
        --all)        WIPE_VOLS=true; WIPE_NET=true ;;
    esac
done

echo ">>> Stopping and removing containers..."
for c in "${CONTAINERS[@]}"; do
    if podman container exists "$c"; then
        podman stop "$c" >/dev/null 2>&1 || true
        podman rm   "$c" >/dev/null 2>&1 || true
        echo "    removed: $c"
    fi
done

if $WIPE_VOLS; then
    echo ">>> Removing volumes..."
    for v in "${VOLUMES[@]}"; do
        if podman volume exists "$v"; then
            podman volume rm "$v" >/dev/null 2>&1 || true
            echo "    removed: $v"
        fi
    done
fi

if $WIPE_NET; then
    echo ">>> Removing network..."
    podman network exists "$NETWORK" && podman network rm "$NETWORK" >/dev/null 2>&1 || true
fi

echo ""
echo "Done."
echo "  --volumes  also delete persisted data"
echo "  --all      also delete the network"
