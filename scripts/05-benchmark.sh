#!/usr/bin/env bash
# =============================================================================
# 05-benchmark.sh
# Run dashboard-style queries with timing.
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
POC_ROOT="$( cd "$SCRIPT_DIR/.." && pwd )"

PGPASSWORD=reader psql \
    -h localhost -p 5450 \
    -U dashboard_reader \
    -d analytics \
    -f "$POC_ROOT/scripts/benchmark.sql"
