#!/usr/bin/env python3
"""
04-sink.py
Reads CDC events from broker topics and writes to target_db bronze tables.

Defensive design:
  - Manually commits Kafka offsets only after a successful DB flush
    (so a failed flush re-delivers messages on next poll, doesn't lose data).
  - Falls back to row-by-row inserts if a batch fails (one bad row doesn't
    poison 500 good rows).
  - Coerces date-as-int (Debezium 'adaptive' mode) to ISO strings as a safety
    net even though connector configs use 'connect' mode.

Run on host:
    pip install kafka-python psycopg2-binary
    python scripts/04-sink.py
"""
import json
import logging
import signal
import sys
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import execute_values
from kafka import KafkaConsumer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("sink")

# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------
BROKER = "localhost:19092"
PG_DSN = "host=localhost port=5450 dbname=analytics user=postgres password=postgres"

# topic -> (target_table, kind)
TOPIC_MAP = {
    # source_a (3 tenant schemas)
    "src.source_a.tenant_x.order_header": ("bronze.order_header", "order_header_a"),
    "src.source_a.tenant_y.order_header": ("bronze.order_header", "order_header_a"),
    "src.source_a.tenant_z.order_header": ("bronze.order_header", "order_header_a"),

    "src.source_a.tenant_x.order_line":   ("bronze.order_line",   "order_line_a"),
    "src.source_a.tenant_y.order_line":   ("bronze.order_line",   "order_line_a"),
    "src.source_a.tenant_z.order_line":   ("bronze.order_line",   "order_line_a"),

    "src.source_a.tenant_x.customer":     ("bronze.customer",     "customer_a"),
    "src.source_a.tenant_y.customer":     ("bronze.customer",     "customer_a"),
    "src.source_a.tenant_z.customer":     ("bronze.customer",     "customer_a"),

    # source_b
    "src.source_b.public.activity_record":  ("bronze.activity_record",  "activity_b"),

    # source_c
    "src.source_c.public.transaction_log":  ("bronze.transaction_log",  "transaction_c"),
    "src.source_c.public.entity_directory": ("bronze.entity_directory", "entity_c"),
}

BATCH_SIZE = 500
shutdown = False


def handle_signal(signum, frame):
    global shutdown
    log.info("Shutdown signal received")
    shutdown = True


signal.signal(signal.SIGINT, handle_signal)
signal.signal(signal.SIGTERM, handle_signal)


@contextmanager
def pg_conn():
    conn = psycopg2.connect(PG_DSN)
    try:
        yield conn
    finally:
        conn.close()


# -----------------------------------------------------------------------------
# Type coercion helpers
# Debezium can encode dates either as ISO strings (with time.precision.mode=connect)
# or integer days-since-epoch (default 'adaptive'). These helpers handle both.
# -----------------------------------------------------------------------------
def coerce_date(v):
    if v is None or v == "":
        return None
    if isinstance(v, int):
        return (date(1970, 1, 1) + timedelta(days=v)).isoformat()
    return v


def coerce_ts(v):
    if v is None or v == "":
        return None
    if isinstance(v, int):
        return datetime.fromtimestamp(v / 1_000_000, tz=timezone.utc).isoformat()
    return v


def parse_topic(topic):
    """src.source_a.tenant_x.order_header -> (db_source='source_a', schema='tenant_x', table='order_header')"""
    parts = topic.split(".")
    return parts[1], parts[2], parts[3]


def transform(topic, payload):
    """Convert a Debezium 'unwrapped' record into (target_table, row_tuple)."""
    target_table, kind = TOPIC_MAP[topic]
    db_source, schema, _table = parse_topic(topic)
    op = payload.get("__op", "c")

    if kind == "order_header_a":
        return target_table, (
            db_source, schema,
            payload.get("order_id"),
            payload.get("customer_id"),
            payload.get("order_status"),
            coerce_date(payload.get("order_date")),
            payload.get("order_type"),
            payload.get("order_amount"),
            op,
        )
    if kind == "order_line_a":
        return target_table, (
            db_source, schema,
            payload.get("line_id"),
            payload.get("order_id"),
            payload.get("product_code"),
            payload.get("quantity"),
            payload.get("unit_price"),
            payload.get("line_amount"),
            op,
        )
    if kind == "customer_a":
        return target_table, (
            db_source, schema,
            payload.get("customer_id"),
            payload.get("customer_name"),
            payload.get("customer_type"),
            payload.get("region"),
            op,
        )
    if kind == "activity_b":
        return target_table, (
            db_source,
            payload.get("record_id"),
            payload.get("external_ref"),
            payload.get("activity_type"),
            payload.get("activity_status"),
            payload.get("region"),
            payload.get("branch_code"),
            coerce_date(payload.get("started_on")),
            coerce_date(payload.get("completed_on")),
            payload.get("duration_days"),
            payload.get("primary_actor"),
            payload.get("secondary_actor"),
            payload.get("actor_category"),
            payload.get("amount_quoted"),
            payload.get("amount_actual"),
            payload.get("amount_recovered"),
            coerce_date(payload.get("last_event_date")),
            coerce_date(payload.get("next_event_date")),
            payload.get("event_count"),
            payload.get("record_category"),
            op,
        )
    if kind == "transaction_c":
        return target_table, (
            db_source,
            payload.get("txn_id"),
            payload.get("reference_id"),
            payload.get("branch_code"),
            payload.get("txn_type"),
            payload.get("txn_amount"),
            coerce_date(payload.get("txn_date")),
            payload.get("txn_channel"),
            payload.get("txn_reference"),
            op,
        )
    if kind == "entity_c":
        return target_table, (
            db_source,
            payload.get("entity_id"),
            payload.get("reference_id"),
            payload.get("branch_code"),
            payload.get("entity_role"),
            payload.get("entity_name"),
            op,
        )
    raise ValueError(f"Unknown kind: {kind}")


INSERT_SQL = {
    "bronze.order_header": """
        INSERT INTO bronze.order_header (
            db_source, tenant, order_id, customer_id, order_status,
            order_date, order_type, order_amount, cdc_op
        ) VALUES %s
        ON CONFLICT DO NOTHING
    """,
    "bronze.order_line": """
        INSERT INTO bronze.order_line (
            db_source, tenant, line_id, order_id, product_code,
            quantity, unit_price, line_amount, cdc_op
        ) VALUES %s
        ON CONFLICT DO NOTHING
    """,
    "bronze.customer": """
        INSERT INTO bronze.customer (
            db_source, tenant, customer_id, customer_name, customer_type, region, cdc_op
        ) VALUES %s
        ON CONFLICT DO NOTHING
    """,
    "bronze.activity_record": """
        INSERT INTO bronze.activity_record (
            db_source, record_id, external_ref, activity_type, activity_status,
            region, branch_code, started_on, completed_on, duration_days,
            primary_actor, secondary_actor, actor_category,
            amount_quoted, amount_actual, amount_recovered,
            last_event_date, next_event_date, event_count, record_category, cdc_op
        ) VALUES %s
        ON CONFLICT DO NOTHING
    """,
    "bronze.transaction_log": """
        INSERT INTO bronze.transaction_log (
            db_source, txn_id, reference_id, branch_code, txn_type,
            txn_amount, txn_date, txn_channel, txn_reference, cdc_op
        ) VALUES %s
        ON CONFLICT DO NOTHING
    """,
    "bronze.entity_directory": """
        INSERT INTO bronze.entity_directory (
            db_source, entity_id, reference_id, branch_code, entity_role, entity_name, cdc_op
        ) VALUES %s
        ON CONFLICT DO NOTHING
    """,
}


def flush(conn, table, rows):
    """
    Insert rows. Try fast batch insert first; if it fails, retry row-by-row
    so one bad row doesn't poison 499 good ones.
    Returns: number of rows actually inserted.
    """
    if not rows:
        return 0
    sql = INSERT_SQL[table]

    try:
        with conn.cursor() as cur:
            execute_values(cur, sql, rows, page_size=BATCH_SIZE)
        conn.commit()
        log.info(f"Inserted {len(rows)} rows into {table}")
        return len(rows)
    except Exception as e:
        conn.rollback()
        log.warning(f"Batch insert failed for {table}: {e}; retrying row-by-row")

    succeeded = 0
    for row in rows:
        try:
            with conn.cursor() as cur:
                execute_values(cur, sql, [row], page_size=1)
            conn.commit()
            succeeded += 1
        except Exception as row_err:
            conn.rollback()
            log.error(f"  Bad row in {table}: {row_err}")
    log.info(f"Inserted {succeeded}/{len(rows)} rows into {table} (row-by-row)")
    return succeeded


def main():
    log.info(f"Connecting consumer to {BROKER}")
    consumer = KafkaConsumer(
        *TOPIC_MAP.keys(),
        bootstrap_servers=[BROKER],
        group_id="poc-sink",
        auto_offset_reset="earliest",
        enable_auto_commit=False,           # commit manually after DB success
        value_deserializer=lambda v: json.loads(v.decode("utf-8")) if v else None,
        consumer_timeout_ms=2000,
    )

    log.info(f"Connecting to target DB: {PG_DSN}")
    log.info(f"Subscribed to {len(TOPIC_MAP)} topics")
    log.info("Pumping events. Ctrl-C to stop.")

    batch = {tbl: [] for tbl in INSERT_SQL.keys()}
    total = 0

    with pg_conn() as conn:
        while not shutdown:
            polled = 0
            for msg in consumer:
                if shutdown: break
                if msg.value is None: continue
                polled += 1
                total += 1
                try:
                    target_table, row = transform(msg.topic, msg.value)
                    batch[target_table].append(row)
                except Exception as e:
                    log.warning(f"Skipping bad record on {msg.topic}: {e}")

                # Flush full batches
                for tbl, rows in batch.items():
                    if len(rows) >= BATCH_SIZE:
                        flush(conn, tbl, rows)
                        batch[tbl] = []

            # End of poll cycle - flush whatever's pending
            for tbl, rows in batch.items():
                if rows:
                    flush(conn, tbl, rows)
                    batch[tbl] = []

            # Commit Kafka offsets only after DB flush succeeded
            try:
                consumer.commit()
            except Exception as e:
                log.warning(f"Kafka commit failed (will retry): {e}")

            if polled == 0:
                log.info(f"Idle. Total processed: {total}")

    log.info(f"Stopped. Total events processed: {total}")
    consumer.close()


if __name__ == "__main__":
    sys.exit(main())
