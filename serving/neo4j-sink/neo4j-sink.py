#!/usr/bin/env python3
# serving/neo4j-sink/neo4j_sink.py
"""
Neo4j sink with Prometheus metrics.

Ingests from Kafka (txn.payments.v1) and/or Postgres and upserts a compact graph:
  (:Account {account_id})-[:MADE]->(:Transaction {id})
  (:Account)-[:USES_DEVICE]->(:Device {device_id})
  (:Account)-[:SEEN_AT_IP]->(:Ip {addr})
Transaction props: ts (ISO UTC), amount, currency, score, decision

Metrics (scrape with Prometheus):
  - neo4jsink_events_ingested_total{source=kafka|postgres}
  - neo4jsink_kafka_messages_total{status=ok|err|skip}
  - neo4jsink_pg_batches_total{status=ok|empty|err}
  - neo4jsink_pg_rows_total
  - neo4jsink_upserts_total{status=ok|err}
  - neo4jsink_upsert_latency_seconds
  - neo4jsink_last_event_ts_seconds
  - neo4jsink_running
  - neo4jsink_health

NOTE: start_http_server() serves metrics at path "/".
"""

import os
import time
import json
import threading
import logging
import signal
from datetime import datetime, timezone
from typing import Optional, Dict, Any, Tuple, List

import psycopg2
from psycopg2.extras import RealDictCursor
from neo4j import GraphDatabase
from confluent_kafka import Consumer

# Prometheus
from prometheus_client import (
    Counter, Histogram, Gauge, start_http_server
)

# =========================
# Env helpers
# =========================
def env_str(name: str, default: str) -> str:
    v = os.getenv(name)
    return default if v is None or v.strip() == "" else v

def env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except Exception:
        return default

def env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except Exception:
        return default

# =========================
# Config
# =========================
LOG_LEVEL   = env_str("LOG_LEVEL", "INFO").upper()
SOURCE_MODE = env_str("SOURCE_MODE", "kafka").lower()           # kafka | postgres | both

# Kafka
KAFKA_BOOTSTRAP   = env_str("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_GROUP_ID    = env_str("KAFKA_GROUP_ID", "neo4j-sink.v1")
KAFKA_TOPICS      = env_str("KAFKA_TOPICS", "txn.payments.v1")  # comma separated
KAFKA_AUTO_OFFSET = env_str("AUTO_OFFSET_RESET", "earliest")    # earliest|latest

# Neo4j
NEO4J_URI       = env_str("NEO4J_URI", "bolt://neo4j:7687")
NEO4J_USER      = env_str("NEO4J_USER", "neo4j")
NEO4J_PASSWORD  = env_str("NEO4J_PASSWORD", "neo4j")
NEO4J_DATABASE  = env_str("NEO4J_DATABASE", "neo4j")

# Postgres
PG_DSN             = env_str("PG_DSN", "postgresql://fraud:fraudpass@postgres:5432/frauddb")
PG_POLL_INTERVAL_S = env_float("PG_POLL_INTERVAL_S", 5.0)
PG_BATCH_LIMIT     = env_int("PG_BATCH_LIMIT", 500)

# Metrics server
METRICS_ADDR = env_str("METRICS_ADDR", "0.0.0.0")
METRICS_PORT = env_int("METRICS_PORT", 8000)

# =========================
# Logging
# =========================
logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("neo4j_sink")

# =========================
# Metrics
# =========================
EVENTS_INGESTED = Counter(
    "neo4jsink_events_ingested_total", "Events ingested", ["source"]
)
KAFKA_MESSAGES = Counter(
    "neo4jsink_kafka_messages_total", "Kafka messages processed", ["status"]
)  # status: ok|err|skip
PG_BATCHES = Counter(
    "neo4jsink_pg_batches_total", "Postgres poll batches", ["status"]
)  # status: ok|empty|err
PG_ROWS = Counter(
    "neo4jsink_pg_rows_total", "Rows fetched from Postgres"
)
UPSERTS = Counter(
    "neo4jsink_upserts_total", "Neo4j upserts", ["status"]
)  # status: ok|err
UPSERT_LAT = Histogram(
    "neo4jsink_upsert_latency_seconds", "Neo4j upsert latency (s)"
)
LAST_EVENT_TS = Gauge(
    "neo4jsink_last_event_ts_seconds", "Timestamp of last ingested event (epoch seconds)"
)
RUNNING = Gauge(
    "neo4jsink_running", "1 if main loop running else 0"
)
HEALTH = Gauge(
    "neo4jsink_health", "1 if last Neo4j write ok else 0"
)

# =========================
# Utilities
# =========================
def to_utc_dt(v) -> datetime:
    """Coerce epoch ms/s or ISO string to aware UTC datetime; now() if missing/bad."""
    if v is None:
        return datetime.now(timezone.utc)
    if isinstance(v, (int, float)):
        return datetime.fromtimestamp(v / (1000.0 if v > 1e11 else 1.0), tz=timezone.utc)
    if isinstance(v, str):
        try:
            return datetime.fromisoformat(v.replace("Z", "+00:00"))
        except Exception:
            try:
                f = float(v)
                return to_utc_dt(f)
            except Exception:
                return datetime.now(timezone.utc)
    return datetime.now(timezone.utc)

def safe_float(x, default: float = 0.0) -> float:
    try:
        return float(x)
    except Exception:
        return default

# =========================
# Neo4j
# =========================
def get_driver():
    return GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))

# Use property names the UI expects (account_id & device_id)
CYPHER_CONSTRAINTS = [
    "CREATE CONSTRAINT account_id_unique IF NOT EXISTS FOR (a:Account) REQUIRE a.account_id IS UNIQUE",
    "CREATE CONSTRAINT txn_id_unique IF NOT EXISTS FOR (t:Transaction) REQUIRE t.id IS UNIQUE",
    "CREATE CONSTRAINT device_id_unique IF NOT EXISTS FOR (d:Device) REQUIRE d.device_id IS UNIQUE",
    "CREATE CONSTRAINT ip_addr_unique IF NOT EXISTS FOR (i:Ip) REQUIRE i.addr IS UNIQUE",
]

def init_constraints(drv):
    with drv.session(database=NEO4J_DATABASE) as s:
        for stmt in CYPHER_CONSTRAINTS:
            try:
                s.run(stmt)
                log.info("[neo4j] ensured: %s", stmt)
            except Exception as e:
                log.warning("[neo4j] constraint issue: %s", e)

CYPHER_UPSERT = """
MERGE (a:Account {account_id:$account_id})

MERGE (t:Transaction {id:$event_id})
  ON CREATE SET
    t.ts = $ts,
    t.amount = $amount,
    t.currency = $currency,
    t.score = $risk_score,
    t.decision = $decision
  ON MATCH SET
    t.ts       = COALESCE($ts, t.ts),
    t.amount   = COALESCE($amount, t.amount),
    t.currency = COALESCE($currency, t.currency),
    t.score    = COALESCE($risk_score, t.score),
    t.decision = COALESCE($decision, t.decision)

MERGE (a)-[:MADE]->(t)

FOREACH (_ IN CASE WHEN $device_id IS NULL THEN [] ELSE [1] END |
  MERGE (d:Device {device_id:$device_id})
  MERGE (a)-[:USES_DEVICE]->(d)
)

FOREACH (_ IN CASE WHEN $ip IS NULL THEN [] ELSE [1] END |
  MERGE (ip:Ip {addr:$ip})
  MERGE (a)-[:SEEN_AT_IP]->(ip)
)
"""

def upsert_event(drv, evt: Dict[str, Any]):
    """
    Accepts a flexible event payload (Kafka or PG row) and upserts to Neo4j.
    Updates metrics (UPSERTS, LAST_EVENT_TS, HEALTH).
    """
    # Extract with fallbacks
    account_id = evt.get("account_id") or evt.get("acct") or evt.get("account")
    event_id   = evt.get("event_id") or evt.get("txn_id") or evt.get("id")
    ts_val     = evt.get("event_ts") or evt.get("txn_ts")
    ts_dt      = to_utc_dt(ts_val)
    ts_iso     = ts_dt.isoformat()

    # Pull device/ip both from top-level or nested "features" dict
    features   = evt.get("features") or {}
    device_id  = evt.get("device_id") or features.get("device_id")
    ip_addr    = evt.get("ip") or features.get("ip")

    amount     = safe_float(evt.get("amount"), 0.0)
    currency   = (evt.get("currency") or "INR").upper()

    risk_score = evt.get("risk_score")
    if risk_score is None:
        model = evt.get("model") or {}
        risk_score = model.get("score")
    risk_score = None if risk_score is None else float(risk_score)

    decision   = evt.get("decision")

    if not account_id or not event_id:
        log.debug("[skip] missing account_id or event_id: %s", evt)
        UPSERTS.labels("err").inc()
        return

    params = {
        "account_id": account_id,
        "event_id": event_id,
        "ts": ts_iso,
        "amount": amount,
        "currency": currency,
        "risk_score": risk_score,
        "decision": decision,
        "device_id": device_id,
        "ip": ip_addr,
    }

    t0 = time.perf_counter()
    try:
        with drv.session(database=NEO4J_DATABASE) as s:
            s.run(CYPHER_UPSERT, **params)
        UPSERTS.labels("ok").inc()
        HEALTH.set(1)
        LAST_EVENT_TS.set(ts_dt.timestamp())
    except Exception as e:
        UPSERTS.labels("err").inc()
        HEALTH.set(0)
        log.exception("[neo4j] upsert failed for %s | err=%s", event_id, e)
    finally:
        UPSERT_LAT.observe(time.perf_counter() - t0)

# =========================
# Postgres poller
# =========================
DDL_SINK_STATE = """
CREATE TABLE IF NOT EXISTS neo4j_sink_state (
  id SMALLINT PRIMARY KEY DEFAULT 1,
  last_event_ts TIMESTAMPTZ,
  last_event_id TEXT
);
INSERT INTO neo4j_sink_state(id) VALUES (1)
ON CONFLICT (id) DO NOTHING;
"""

SQL_FETCH_EVENTS = """
SELECT
  event_id,
  event_ts,
  account_id,
  amount,
  currency,
  risk_score,
  decision,
  features->>'device_id' AS device_id,
  features->>'ip'        AS ip
FROM edd_exception_event
WHERE event_ts > COALESCE(%s, '1970-01-01'::timestamptz)
ORDER BY event_ts ASC
LIMIT %s;
"""

def pg_conn():
    return psycopg2.connect(PG_DSN)

def pg_init_state():
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute(DDL_SINK_STATE)
        conn.commit()

def pg_read_state() -> Tuple[Optional[datetime], Optional[str]]:
    with pg_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT last_event_ts, last_event_id FROM neo4j_sink_state WHERE id=1")
        row = cur.fetchone() or {}
        return row.get("last_event_ts"), row.get("last_event_id")

def pg_write_state(last_ts, last_id):
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE neo4j_sink_state SET last_event_ts=%s, last_event_id=%s WHERE id=1",
            (last_ts, last_id)
        )
        conn.commit()

def pg_loop(drv, stop: threading.Event):
    log.info("[pg] poller starting (interval=%.1fs, batch=%d)", PG_POLL_INTERVAL_S, PG_BATCH_LIMIT)
    pg_init_state()
    last_ts, _ = pg_read_state()

    while not stop.is_set():
        try:
            with pg_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(SQL_FETCH_EVENTS, (last_ts, PG_BATCH_LIMIT))
                rows: List[Dict[str, Any]] = cur.fetchall() or []

            if not rows:
                PG_BATCHES.labels("empty").inc()
                time.sleep(PG_POLL_INTERVAL_S)
                continue

            PG_BATCHES.labels("ok").inc()
            PG_ROWS.inc(len(rows))

            for r in rows:
                evt = dict(r)
                evt["event_ts"] = r.get("event_ts").isoformat() if r.get("event_ts") else None
                upsert_event(drv, evt)
                EVENTS_INGESTED.labels("postgres").inc()
                last_ts = r.get("event_ts")
                last_id = r.get("event_id")

            pg_write_state(last_ts, last_id)
            log.info("[pg] synced %d rows (last_ts=%s)", len(rows), last_ts)
        except Exception as e:
            PG_BATCHES.labels("err").inc()
            log.exception("[pg] poller error: %s", e)
            time.sleep(2.0)

# =========================
# Kafka consumer
# =========================
def kafka_consumer():
    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": KAFKA_GROUP_ID,
        "auto.offset.reset": KAFKA_AUTO_OFFSET,
        "enable.auto.commit": True,
    })

def kafka_loop(drv, stop: threading.Event):
    topics = [t.strip() for t in KAFKA_TOPICS.split(",") if t.strip()]
    c = kafka_consumer()
    c.subscribe(topics)
    log.info("[kafka] subscribed -> %s", topics)

    while not stop.is_set():
        try:
            msg = c.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                KAFKA_MESSAGES.labels("err").inc()
                log.warning("[kafka] %s", msg.error())
                continue

            raw = msg.value()
            try:
                evt = json.loads(raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else raw)
            except Exception:
                KAFKA_MESSAGES.labels("skip").inc()
                log.warning("[kafka] non-JSON payload; skipping")
                continue

            upsert_event(drv, evt)
            EVENTS_INGESTED.labels("kafka").inc()
            KAFKA_MESSAGES.labels("ok").inc()
        except Exception as e:
            KAFKA_MESSAGES.labels("err").inc()
            log.exception("[kafka] loop error: %s", e)
            time.sleep(0.5)

    try:
        c.close()
    except Exception:
        pass
    log.info("[kafka] loop stopped")

# =========================
# Main
# =========================
def main():
    stop = threading.Event()

    def _sig(*_):
        stop.set()

    signal.signal(signal.SIGINT, _sig)
    signal.signal(signal.SIGTERM, _sig)

    # Start metrics server
    start_http_server(METRICS_PORT, addr=METRICS_ADDR)
    log.info("Prometheus metrics on http://%s:%d/ (path '/')", METRICS_ADDR, METRICS_PORT)
    RUNNING.set(1)

    log.info("Starting neo4j-sink | mode=%s | topics=%s", SOURCE_MODE, KAFKA_TOPICS)
    drv = get_driver()
    # Connectivity check
    with drv.session(database=NEO4J_DATABASE) as s:
        s.run("RETURN 1")
    log.info("Connected to Neo4j")
    init_constraints(drv)

    threads: list[threading.Thread] = []

    if SOURCE_MODE in ("postgres", "both"):
        t = threading.Thread(target=pg_loop, args=(drv, stop), daemon=True)
        t.start()
        threads.append(t)

    if SOURCE_MODE in ("kafka", "both"):
        t = threading.Thread(target=kafka_loop, args=(drv, stop), daemon=True)
        t.start()
        threads.append(t)

    if not threads:
        log.error("No ingestion threads started. Set SOURCE_MODE to kafka|postgres|both.")
        RUNNING.set(0)
        return

    try:
        while not stop.is_set():
            time.sleep(0.5)
    finally:
        RUNNING.set(0)
        log.info("Stopping neo4j-sink...")

if __name__ == "__main__":
    main()
