# POC: Multi-Postgres CDC Consolidation into TimescaleDB via Redpanda

A self-contained POC demonstrating consolidation of multiple Postgres source
databases into a single read-only analytics store via Change Data Capture.
Built with plain `podman` commands (no compose).

This is v4 — incorporates all fixes from earlier iterations:
- `cdc_user` has `CREATE` privilege so Debezium can auto-create publications
- `time.precision.mode=connect` so DATE columns flow as ISO strings, not int days
- `decimal.handling.mode=double` so NUMERIC columns flow as numbers, not base64
- `snapshot.mode=always` so re-registering the connector always re-snapshots
- Python sink uses manual offset commits and row-by-row fallback on flush errors
- `nuke-cdc.sh` cleanly resets all CDC state (including Connect's hidden offsets)

---

## Architecture

```
┌────────────┐  ┌────────────┐  ┌────────────┐
│  source_a  │  │  source_b  │  │  source_c  │
│ (multi-    │  │ (wide flat │  │ (txn log)  │
│  tenant)   │  │  table)    │  │            │
└─────┬──────┘  └─────┬──────┘  └─────┬──────┘
      │ Debezium PG connectors (pgoutput logical replication)
      └───────────────┼───────────────┘
                      ▼
              ┌──────────────┐
              │   broker     │  Redpanda (Kafka API)
              └──────┬───────┘
                     │ Python sink (scripts/04-sink.py)
                     ▼
              ┌──────────────────────┐
              │   target_db          │  TimescaleDB
              │  ├── bronze.*  raw   │
              │  └── gold.*  CAGGs   │
              └──────────────────────┘
                     │
                     ▼
              dashboard_reader (read-only)
```

---

## Prerequisites

- Podman
- Python 3.9+ with pip
- curl
- ~6 GB RAM
- Free ports: 5441, 5442, 5443, 5450, 8080, 8083, 18081, 18082, 19092, 9644

---

## Run from scratch

```bash
unzip poc-podman-v4.zip
cd poc
chmod +x scripts/*.sh

# 1. Bring up containers
./scripts/01-up.sh

# 2. Generate dummy data
./scripts/02-generate-data.sh

# 3. Register CDC connectors (snapshot starts immediately)
./scripts/03-register-cdc.sh

# 4. Install Python deps + start sink (LEAVE RUNNING)
pip install kafka-python psycopg2-binary
python scripts/04-sink.py
```

In another terminal:
```bash
./scripts/06-verify.sh        # health check
./scripts/05-benchmark.sh     # dashboard query timings
./scripts/07-generate-traffic.sh   # live updates (optional)
```

---

## Customizing data volume

```bash
ROWS_A_ORDERS=20000 \
ROWS_B_ACTIVITIES=100000 \
ROWS_C_TXNS=200000 \
./scripts/02-generate-data.sh
```

---

## Endpoints

| Component             | Endpoint                | Credentials                |
|-----------------------|-------------------------|----------------------------|
| source_a              | localhost:5441          | postgres / postgres        |
| source_b              | localhost:5442          | postgres / postgres        |
| source_c              | localhost:5443          | postgres / postgres        |
| target_db (Timescale) | localhost:5450          | postgres / postgres        |
|   read-only role      | localhost:5450          | dashboard_reader / reader  |
| broker (Redpanda)     | localhost:19092         | (no auth in dev mode)      |
| cdc_engine (Connect)  | http://localhost:8083   | (no auth)                  |
| console (Web UI)      | http://localhost:8080   | (no auth)                  |

---

## When things go wrong: nuke and start over

If the CDC pipeline gets into a bad state (stuck connectors, polluted data, etc.),
**don't waste time troubleshooting** — just nuke and re-run:

```bash
./scripts/98-nuke-cdc.sh        # wipes ALL CDC state, keeps containers + source data
./scripts/03-register-cdc.sh    # re-register, snapshot starts fresh
python scripts/04-sink.py        # restart sink
```

This wipes:
- Kafka Connect connectors AND their hidden offsets in `_connect_offsets`
- Postgres replication slots and publications
- Source-prefixed Kafka topics (so old in-flight messages are gone)
- Consumer group offsets
- Bronze tables in target

Source DB data is **not** touched — you don't need to regenerate.

---

## Validating the POC

| Check                                      | How                                           |
|--------------------------------------------|-----------------------------------------------|
| Containers all up                          | `podman ps`                                   |
| Snapshot moved data into bronze            | `./scripts/06-verify.sh` (counts match)       |
| INSERT propagates source → bronze in <5s   | `./scripts/07-generate-traffic.sh`            |
| Cross-source query works                   | Q4 in `benchmark.sql`                         |
| Read-only role cannot write                | INSERT as `dashboard_reader` → permission err |
| Continuous aggregate refreshes incrementally| `CALL refresh_continuous_aggregate(...)`     |

---

## Layout

```
poc/
├── README.md
├── configs/
│   ├── cdc-source-a.json
│   ├── cdc-source-b.json
│   └── cdc-source-c.json
├── sql/
│   ├── sources/
│   │   ├── source_a_schema.sql
│   │   ├── source_b_schema.sql
│   │   └── source_c_schema.sql
│   └── target/
│       ├── 01_bronze.sql
│       └── 02_gold.sql
└── scripts/
    ├── 01-up.sh                 # start the stack
    ├── 02-generate-data.sh      # populate sources
    ├── 03-register-cdc.sh       # register Debezium connectors
    ├── 04-sink.py               # broker → target sink (LEAVE RUNNING)
    ├── 05-benchmark.sh          # benchmark queries
    ├── 06-verify.sh             # health check
    ├── 07-generate-traffic.sh   # live updates (optional)
    ├── 98-nuke-cdc.sh           # reset CDC state, keep containers
    ├── 99-down.sh               # stop containers
    └── benchmark.sql
```

---

## CDC state — what lives where (the lesson)

When troubleshooting, remember these layers exist independently:

| Layer                | Lives in                              |
|----------------------|---------------------------------------|
| Connector definition | broker topic `_connect_configs`       |
| **Connector offsets**| broker topic `_connect_offsets` ← key |
| Replication state    | Postgres `pg_replication_slots` + pubs|
| In-flight events     | broker topics `src.*`                 |
| Consumer position    | broker consumer groups                |
| Final data           | target_db `bronze.*` tables           |

`./scripts/98-nuke-cdc.sh` clears all six in the right order.
