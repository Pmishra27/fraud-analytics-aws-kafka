#!/usr/bin/env python3
# serving/risk_orchestrator/app.py
from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, PlainTextResponse

from datetime import datetime, timezone
import os, json, time, threading, logging, signal
import yaml
import redis
import psycopg2
from psycopg2.pool import ThreadedConnectionPool
from psycopg2.extras import Json
from confluent_kafka import Consumer, Producer, KafkaException
import requests

# Prometheus
from prometheus_client import (
    Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
)

# =============================
# Config (env)
# =============================
BOOT = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TXN_TOPIC = os.getenv("TXN_TOPIC", "txn.payments.v1")
ALERTS_TOPIC = os.getenv("ALERTS_TOPIC", "alerts.v1")
DECISIONS_TOPIC = os.getenv("DECISIONS_TOPIC", "decisions.v1")

GROUP_ID = os.getenv("KAFKA_GROUP_ID", "risk-orch-dev-2")
AUTO_OFFSET_RESET = os.getenv("AUTO_OFFSET_RESET", "earliest")  # earliest|latest

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB_RULES = int(os.getenv("REDIS_DB_RULES", "1"))
PG_DSN = os.getenv("PG_DSN", "postgresql://fraud:fraudpass@postgres:5432/frauddb")

# --- Model scoring / decision combiner ---
# accept MODEL_SERVER_BASE as an alias for MODEL_SERVER_URL
MODEL_SERVER_URL = os.getenv("MODEL_SERVER_URL") or os.getenv("MODEL_SERVER_BASE", "http://model_server:9004")

# Normalise "decision" -> "live"
USE_MODEL_RAW = os.getenv("USE_MODEL", "shadow").lower()  # off|shadow|live|decision
USE_MODEL = "live" if USE_MODEL_RAW in ("live", "decision") else USE_MODEL_RAW

# Kill-switch: if false => rules-only even in live
DECISION_ENABLE_MODEL = os.getenv("DECISION_ENABLE_MODEL", "true").lower() == "true"

MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "0.8"))
# Champion threshold: default from MODEL_THRESHOLD if set, else 0.5
CHAMPION_THRESHOLD = float(os.getenv("CHAMPION_THRESHOLD", os.getenv("MODEL_THRESHOLD", "0.5")))
MIDDLE_BAND_LOW  = float(os.getenv("MIDDLE_BAND_LOW", "0.30"))
MIDDLE_BAND_HIGH = float(os.getenv("MIDDLE_BAND_HIGH", "0.50"))

# Hard env rules
RULE_HARD_MAX_AMOUNT = float(os.getenv("RULE_HARD_MAX_AMOUNT", "7500"))
RULE_BLOCKED_COUNTRIES = {
    c.strip().upper() for c in os.getenv("RULE_BLOCKED_COUNTRIES", "").split(",") if c.strip()
}

# API / misc
ENABLE_CORS = os.getenv("ENABLE_CORS", "1") == "1"
API_TITLE = "Risk Orchestrator"
API_VERSION = "2.2.0"
API_LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
API_DEFAULT_LIMIT = int(os.getenv("API_DEFAULT_LIMIT", "200"))  # reserved for future list APIs

# =============================
# Logging
# =============================
logging.basicConfig(
    level=API_LOG_LEVEL,
    format="%(asctime)s %(levelname)s %(name)s | %(message)s",
)
log = logging.getLogger("risk_orchestrator")

# =============================
# FastAPI
# =============================
app = FastAPI(title=API_TITLE, version=API_VERSION)

if ENABLE_CORS:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
        allow_credentials=True,
    )

# =============================
# Prometheus metrics
# =============================
REQ_TOTAL = Counter("riskorch_request_total", "HTTP requests", ["method", "endpoint", "http_status"])
REQ_LAT = Histogram("riskorch_request_latency_seconds", "HTTP request latency (s)", ["endpoint"])

MSG_TOTAL = Counter("riskorch_messages_total", "Messages processed", ["result"])  # alerted|pass|error
DB_WRITES = Counter("riskorch_db_writes_total", "DB writes to edd_exception_event", ["status"])  # ok|err
KAFKA_COMMITS = Counter("riskorch_kafka_commits_total", "Kafka commits", ["status"])  # ok|err
PROC_LAT = Histogram("riskorch_processing_latency_seconds", "End-to-end processing latency (s)")
LAST_EVT_TS = Gauge("riskorch_last_event_ts_seconds", "Last event timestamp (epoch seconds)")
HEALTH = Gauge("riskorch_health_status", "1 if healthy else 0")
RUNNING = Gauge("riskorch_running", "1 if consumer running else 0")

# Model/decision metrics
MODEL_CALLS = Counter("riskorch_model_calls_total", "Model calls", ["result"])  # ok|timeout|error|off
MODEL_SCORES = Histogram("riskorch_model_score", "Model score (0..1)")
DECISIONS = Counter("riskorch_decisions_total", "Final decisions", ["mode", "decision"])  # rules|shadow|hybrid

@app.middleware("http")
async def _metrics_mw(request: Request, call_next):
    start = time.perf_counter()
    status = 500
    try:
        resp = await call_next(request)
        status = getattr(resp, "status_code", 200)
        return resp
    finally:
        dur = time.perf_counter() - start
        REQ_TOTAL.labels(request.method, request.url.path, str(status)).inc()
        REQ_LAT.labels(request.url.path).observe(dur)

# =============================
# External clients
# =============================
R = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB_RULES, decode_responses=True)

# Kafka (global producer; consumer created below)
C = Consumer({
    "bootstrap.servers": BOOT,
    "group.id": GROUP_ID,
    "auto.offset.reset": AUTO_OFFSET_RESET,
    "enable.auto.commit": False,
})
P = Producer({"bootstrap.servers": BOOT})

# =============================
# Rules helper
# =============================
RULES_KEY = "rules:current"

def rules() -> dict:
    """
    Read YAML rules from Redis, return as dict with sensible defaults.
    """
    defaults = {
        "version": 1,
        "thresholds": {
            "amount_min": 40000.0,
            "z_amount": 3.0,
            "geo_velocity_kmph": 800.0,
            "device_change_ratio_7d": 0.4,
        },
        "weights": {
            "z_amount": 0.35,
            "geo_velocity": 0.25,
            "device_change": 0.15,
            "surge_5m": 0.25,
        },
        "cutoffs": {
            "alert": 0.70,
            "soft_block": 0.85,
            "hard_block": 0.93,
        },
        "dampening_min": 10,
    }
    try:
        raw = R.get(RULES_KEY)
        if not raw:
            return defaults
        out = yaml.safe_load(raw) or {}
        for k, v in defaults.items():
            out.setdefault(k, v)
        return out
    except Exception as e:
        log.exception("Failed to parse rules YAML; using defaults. Error: %s", e)
        return defaults

# =============================
# DB schema & persistence
# =============================
DDL_DIM_ACCOUNT = """
CREATE TABLE IF NOT EXISTS dim_account (
  account_id TEXT PRIMARY KEY,
  customer_id TEXT,
  branch_code TEXT,
  created_at TIMESTAMPTZ DEFAULT NOW()
);
"""

DDL_EDD_EVENT = """
CREATE TABLE IF NOT EXISTS edd_exception_event (
  event_id TEXT PRIMARY KEY,
  event_ts TIMESTAMPTZ NOT NULL,
  account_id TEXT REFERENCES dim_account(account_id),
  amount NUMERIC(18,2),
  currency TEXT,
  geo_velocity_kmph DOUBLE PRECISION,
  geo_velocity_flag BOOLEAN,
  device_change_ratio_7d DOUBLE PRECISION,
  device_change_flag BOOLEAN,
  risk_score DOUBLE PRECISION,
  rule_hits JSONB,
  features JSONB,
  decision TEXT,
  reason_codes TEXT[]
);
"""

DDL_DECISIONS_VIEW = """
CREATE OR REPLACE VIEW decisions AS
SELECT
   COALESCE(NULLIF(event_id, ''), to_char(event_ts, 'YYYYMMDDHH24MISSMS')) AS txn_id,
   account_id,
   COALESCE(decision,'PASS') AS action,
   COALESCE(risk_score,0.0) AS score,
   event_ts AS decision_ts
 FROM edd_exception_event;
 """
DDL_INDEXES = """
CREATE INDEX IF NOT EXISTS edd_exception_event_ts_idx ON edd_exception_event (event_ts DESC);
CREATE INDEX IF NOT EXISTS edd_exception_event_acct_ts_idx ON edd_exception_event (account_id, event_ts DESC);
"""

def _exec_multi(cur, sql_block: str):
    # Execute multi-statement SQL reliably
    for stmt in sql_block.split(";\n"):
        s = stmt.strip()
        if s:
            cur.execute(s + ";")

PG_POOL: ThreadedConnectionPool | None = None

def ensure_schema():
    if not PG_POOL:
        with psycopg2.connect(PG_DSN) as conn, conn.cursor() as cur:
            _exec_multi(cur, DDL_DIM_ACCOUNT)
            _exec_multi(cur, DDL_EDD_EVENT)
            _exec_multi(cur, DDL_DECISIONS_VIEW)
            _exec_multi(cur, DDL_INDEXES)
            conn.commit()
    else:
        conn = None
        try:
            conn = PG_POOL.getconn()
            with conn.cursor() as cur:
                _exec_multi(cur, DDL_DIM_ACCOUNT)
                _exec_multi(cur, DDL_EDD_EVENT)
                _exec_multi(cur, DDL_DECISIONS_VIEW)
                _exec_multi(cur, DDL_INDEXES)
                conn.commit()
        finally:
            if conn:
                PG_POOL.putconn(conn)
    log.info("Schema ensured (dim_account, edd_exception_event, decisions view).")

def persist_event(evt: dict):
    """Insert account (idempotent) + event (idempotent)."""
    conn = None
    try:
        conn = PG_POOL.getconn() if PG_POOL else psycopg2.connect(PG_DSN)
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO dim_account(account_id) VALUES(%s) ON CONFLICT DO NOTHING",
                (evt["account_id"],)
            )
            cur.execute(
                """
                INSERT INTO edd_exception_event(
                  event_id,event_ts,account_id,amount,currency,
                  geo_velocity_kmph,geo_velocity_flag,
                  device_change_ratio_7d,device_change_flag,
                  risk_score,rule_hits,features,decision,reason_codes
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT DO NOTHING
                """,
                (
                    evt["event_id"], evt["event_ts"], evt["account_id"], evt["amount"], evt["currency"],
                    evt["geo_velocity_kmph"], evt["geo_velocity_flag"],
                    evt["device_change_ratio_7d"], evt["device_change_flag"],
                    evt["risk_score"], Json(evt["rule_hits"]), Json(evt["features"]),
                    evt["decision"], evt["reason_codes"],
                ),
            )
            conn.commit()
        DB_WRITES.labels("ok").inc()
    except Exception:
        DB_WRITES.labels("err").inc()
        raise
    finally:
        if PG_POOL and conn:
            PG_POOL.putconn(conn)

# =============================
# Event normalization
# =============================
def _to_event_dt(ts_val):
    """Accept epoch ms/s or ISO8601; return aware UTC datetime."""
    if ts_val is None:
        return datetime.now(timezone.utc)
    if isinstance(ts_val, (int, float)):
        return datetime.fromtimestamp((ts_val/1000.0) if ts_val > 1e11 else ts_val, tz=timezone.utc)
    if isinstance(ts_val, str):
        try:
            return datetime.fromisoformat(ts_val.replace("Z", "+00:00"))
        except Exception:
            try:
                f = float(ts_val)
                return _to_event_dt(f)
            except Exception:
                return datetime.now(timezone.utc)
    return datetime.now(timezone.utc)

def normalize_txn(txn: dict) -> dict:
    """
    Normalize incoming events so downstream always have:
      txn_id, event_id, event_ts (datetime UTC), account_id, amount, currency
    """
    txn_id = txn.get("txn_id") or txn.get("id") or txn.get("event_id")
    event_ts = _to_event_dt(txn.get("event_ts") or txn.get("txn_ts"))
    out = dict(txn)
    out["txn_id"] = txn_id
    out["event_id"] = txn.get("event_id") or txn_id or f"{int(time.time()*1000)}"
    out["event_ts"] = event_ts
    out["account_id"] = txn.get("account_id")
    out["amount"] = float(txn.get("amount", 0) or 0)
    out["currency"] = (txn.get("currency") or "INR").upper()
    out["geo_velocity_kmph"] = float(txn.get("geo_velocity_kmph", 0) or 0)
    out["device_change_ratio_7d"] = float(txn.get("device_change_ratio_7d", 0) or 0)
    return out

# =============================
# Feature hook (stub for Feast)
# =============================
def fetch_online_features(account_id: str) -> dict:
    """
    Hook: fetch features from Feast Online store (Redis) if needed.
    Currently returns {} — your Feature Updater already writes facts to Redis.
    """
    return {}

# =============================
# Model scoring helpers
# =============================
def _build_model_features(txn: dict, feats: dict | None) -> dict:
    """Align with model_server FEATURE_LIST schema."""
    feats = feats or {}
    return {
        "amount": float(txn.get("amount") or 0.0),
        "txn_count_1h": int(txn.get("txn_count_1h") or feats.get("txn_count_1h") or 0),
        "txn_sum_1h": float(txn.get("txn_sum_1h") or feats.get("txn_sum_1h") or txn.get("amount") or 0.0),
        "zscore_amount": float(txn.get("zscore_amount") or feats.get("zscore_amount") or 0.0),
        "acct_age_days": int(txn.get("acct_age_days") or feats.get("acct_age_days") or 0),
        "device_diversity_7d": int(txn.get("device_diversity_7d") or feats.get("device_diversity_7d") or 0),
    }

def model_score(txn: dict, online_feats: dict) -> dict | None:
    """
    Returns {"score": float} or None. Respects USE_MODEL & DECISION_ENABLE_MODEL.
    Uses /v1/score_ab (champion) with fallback to /v1/score.
    """
    if USE_MODEL in ("off", "shadow") or not DECISION_ENABLE_MODEL:
        MODEL_CALLS.labels("off").inc()
        return None

    payload = {"records": [_build_model_features(txn, online_feats)]}
    try:
        # Prefer /v1/score_ab to get champion when A/B is enabled
        r = requests.post(f"{MODEL_SERVER_URL}/v1/score_ab", json=payload, timeout=MODEL_TIMEOUT_S)
        if r.status_code == 404:
            r = requests.post(f"{MODEL_SERVER_URL}/v1/score", json=payload, timeout=MODEL_TIMEOUT_S)
        r.raise_for_status()
        data = r.json() or {}

        if "champion" in data:
            scores = (data["champion"] or {}).get("scores") or [0.0]
            score = float(scores[0])
        else:
            scores = data.get("scores") or [0.0]
            score = float(scores[0])

        MODEL_SCORES.observe(score)
        MODEL_CALLS.labels("ok").inc()
        return {"score": score}
    except requests.Timeout:
        MODEL_CALLS.labels("timeout").inc()
        return None
    except Exception:
        MODEL_CALLS.labels("error").inc()
        return None

# =============================
# Rules-only evaluator (YAML in Redis)
# =============================
def evaluate(txn: dict) -> dict | None:
    """
    Weighted risk based on rules in Redis.
    Signals:
      - AMOUNT_HIGH (amount >= amount_min) -> weight z_amount
      - GEO_VELOCITY (geo_velocity_kmph >= threshold) -> weight geo_velocity
      - DEVICE_CHANGE (device_change_ratio_7d >= threshold) -> weight device_change
    """
    cfg = rules()
    th = cfg.get("thresholds", {})
    w  = cfg.get("weights", {})
    co = cfg.get("cutoffs", {})

    amount_min = float(th.get("amount_min", 40000.0))
    gv_thresh  = float(th.get("geo_velocity_kmph", 800.0))
    dev_thresh = float(th.get("device_change_ratio_7d", 0.4))

    amt = float(txn.get("amount", 0.0))
    gv  = float(txn.get("geo_velocity_kmph", 0.0))
    dv  = float(txn.get("device_change_ratio_7d", 0.0))

    gv_flag = gv >= gv_thresh
    dv_flag = dv >= dev_thresh
    amt_flag = amt >= amount_min

    risk = 0.0
    rule_hits, reason_codes = [], []

    if amt_flag:
        risk += float(w.get("z_amount", 0.35))
        rule_hits.append("AMOUNT_HIGH")
        reason_codes.append("AMOUNT_HIGH")
    if gv_flag:
        risk += float(w.get("geo_velocity", 0.25))
        rule_hits.append("GEO_VELOCITY")
        reason_codes.append("GEO_VELOCITY")
    if dv_flag:
        risk += float(w.get("device_change", 0.15))
        rule_hits.append("DEVICE_CHANGE")
        reason_codes.append("DEVICE_CHANGE")

    if risk <= 0:
        return None

    risk = max(0.0, min(1.0, risk))

    hard_cut  = float(co.get("hard_block", 0.93))
    soft_cut  = float(co.get("soft_block", 0.85))
    alert_cut = float(co.get("alert", 0.70))

    if   risk >= hard_cut: decision = "HARD_BLOCK"
    elif risk >= soft_cut: decision = "SOFT_BLOCK"
    elif risk >= alert_cut: decision = "ALERT"
    else: decision = "ALERT"  # at least one rule fired

    return {
        "event_id": txn.get("event_id"),
        "event_ts": txn["event_ts"],
        "account_id": txn["account_id"],
        "amount": amt,
        "currency": txn.get("currency", "INR"),
        "geo_velocity_kmph": gv,
        "geo_velocity_flag": gv_flag,
        "device_change_ratio_7d": dv,
        "device_change_flag": dv_flag,
        "risk_score": risk,
        "rule_hits": rule_hits,
        "features": {},
        "decision": decision,
        "reason_codes": reason_codes,
    }

# =============================
# Decision combiner
# =============================
def combine_decision(txn: dict, rule_evt: dict | None, model_out: dict | None) -> dict | None:
    """
    Priority:
      1) If rules already HARD/SOFT block -> keep rules (safety).
      2) If USE_MODEL == shadow or model disabled -> keep rules but attach model_score if present.
      3) If USE_MODEL == live and model_out -> apply threshold banding:
           - score >= CHAMPION_THRESHOLD -> SOFT_BLOCK
           - MIDDLE_BAND_LOW <= score < MIDDLE_BAND_HIGH -> SOFT_BLOCK (step-up)
           - else -> PASS
    Always attach model_score (if present) to features.model_score.
    """
    if not rule_evt and not model_out:
        return None

    base = rule_evt.copy() if rule_evt else {
        "event_id": txn.get("event_id"),
        "event_ts": txn["event_ts"],
        "account_id": txn["account_id"],
        "amount": float(txn.get("amount", 0.0)),
        "currency": txn.get("currency", "INR"),
        "geo_velocity_kmph": float(txn.get("geo_velocity_kmph", 0.0)),
        "geo_velocity_flag": False,
        "device_change_ratio_7d": float(txn.get("device_change_ratio_7d", 0.0)),
        "device_change_flag": False,
        "risk_score": 0.0,
        "rule_hits": [],
        "features": {},
        "decision": "PASS",
        "reason_codes": [],
    }

    # attach model score as shadow feature if exists
    if model_out:
        base.setdefault("features", {})
        base["features"]["model_score"] = float(model_out.get("score", 0.0))

    # rules stay if already blocking
    if base["decision"] in ("HARD_BLOCK", "SOFT_BLOCK"):
        DECISIONS.labels("rules", base["decision"]).inc()
        return base

    # shadow/off => keep rules decision (usually PASS), just record model score
    if USE_MODEL in ("off", "shadow") or not DECISION_ENABLE_MODEL:
        DECISIONS.labels("shadow" if USE_MODEL == "shadow" else "rules", base["decision"]).inc()
        return base

    # live: use score thresholds to escalate
    if model_out:
        score = float(model_out.get("score", 0.0))
        if score >= CHAMPION_THRESHOLD:
            base["decision"] = "SOFT_BLOCK"
            base["risk_score"] = max(base.get("risk_score", 0.0), score)
            base["reason_codes"].append("MODEL_HIGH")
        elif MIDDLE_BAND_LOW <= score < MIDDLE_BAND_HIGH:
            base["decision"] = "SOFT_BLOCK"  # maps to step-up in this simplified flow
            base["risk_score"] = max(base.get("risk_score", 0.0), score)
            base["reason_codes"].append("MODEL_STEPUP")
        else:
            base["decision"] = "PASS"
            base["risk_score"] = max(base.get("risk_score", 0.0), score)

    DECISIONS.labels("hybrid", base["decision"]).inc()
    return base

# =============================
# Alert publisher
# =============================
def publish_alert(evt: dict):
    payload = {
        "alert_id": evt["event_id"],
        "account_id": evt["account_id"],
        "severity": "HIGH" if evt["decision"] == "HARD_BLOCK"
                    else ("MEDIUM" if evt["decision"] == "SOFT_BLOCK" else "LOW"),
        "title": "Risk decision",
        "message": f"Decision={evt['decision']} Risk={evt['risk_score']:.2f} Amount={int(evt['amount'])}",
        "state_after": "RESTRICTED" if evt["decision"] in ("SOFT_BLOCK","HARD_BLOCK") else "ALLOW",
        "event_ts": evt["event_ts"].isoformat(),
        "reason_codes": evt.get("reason_codes", []),
    }
    try:
        P.produce(ALERTS_TOPIC, json.dumps(payload).encode("utf-8"))
    except Exception as e:
        log.warning("Failed to publish alert: %s", e)

# =============================
# Kafka loop
# =============================
_stop = threading.Event()

def consumer_loop():
    RUNNING.set(1)
    log.info("Subscribing to topic: %s (group=%s, offset_reset=%s)", TXN_TOPIC, GROUP_ID, AUTO_OFFSET_RESET)
    C.subscribe([TXN_TOPIC])
    while not _stop.is_set():
        try:
            msg = C.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                log.warning("Kafka consumer error: %s", msg.error())
                continue

            t0 = time.perf_counter()

            raw = msg.value()
            txn = json.loads(raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else raw)
            txn = normalize_txn(txn)

            # ---- hard rules short-circuit (env based) ----
            amt = float(txn.get("amount") or 0.0)
            country = (txn.get("country") or txn.get("country_code") or txn.get("origin_country") or "").upper()
            if amt >= RULE_HARD_MAX_AMOUNT or (country and country in RULE_BLOCKED_COUNTRIES):
                final_evt = {
                    "event_id": txn.get("event_id"),
                    "event_ts": txn["event_ts"],
                    "account_id": txn["account_id"],
                    "amount": amt,
                    "currency": txn.get("currency", "INR"),
                    "geo_velocity_kmph": float(txn.get("geo_velocity_kmph", 0.0)),
                    "geo_velocity_flag": False,
                    "device_change_ratio_7d": float(txn.get("device_change_ratio_7d", 0.0)),
                    "device_change_flag": False,
                    "risk_score": 1.0,
                    "rule_hits": ["HARD_RULE"],
                    "features": {},
                    "decision": "HARD_BLOCK",
                    "reason_codes": [
                        *(["MAX_AMOUNT"] if amt >= RULE_HARD_MAX_AMOUNT else []),
                        *(["BLOCKED_COUNTRY"] if country and country in RULE_BLOCKED_COUNTRIES else []),
                    ],
                }
                persist_event(final_evt)
                publish_alert(final_evt)
                try:
                    P.produce(DECISIONS_TOPIC, json.dumps({
                        "txn_id": final_evt["event_id"],
                        "account_id": final_evt["account_id"],
                        "decision": final_evt["decision"],
                        "score": float(final_evt.get("risk_score", 0.0)),
                        "ts": final_evt["event_ts"].isoformat(),
                        "reason_codes": final_evt.get("reason_codes", []),
                        "model_score": 0.0,
                    }).encode("utf-8"))
                    P.flush(0.5)
                except Exception:
                    pass

                LAST_EVT_TS.set(final_evt["event_ts"].timestamp())
                MSG_TOTAL.labels("alerted").inc()
                try:
                    C.commit(message=msg, asynchronous=False)
                    KAFKA_COMMITS.labels("ok").inc()
                except KafkaException as ke:
                    KAFKA_COMMITS.labels("err").inc()
                    log.warning("Commit failed: %s", ke)

                log.info("[decision] acct=%s amt=%.2f action=HARD_BLOCK reason=hard_rule", final_evt["account_id"], amt)
                continue
            # ---- end hard rules ----

            # 1) Rules
            rule_evt = evaluate(txn)

            # 2) Online features (stub — wire Feast later)
            feats = fetch_online_features(txn.get("account_id"))

            # 3) Model (off|shadow|live; kill-switch respected inside)
            mdl = model_score(txn, feats)

            # 4) Combine to final event
            final_evt = combine_decision(txn, rule_evt, mdl)

            if final_evt:
                persist_event(final_evt)
                publish_alert(final_evt)
                # publish to decisions topic for consumers
                try:
                    P.produce(DECISIONS_TOPIC, json.dumps({
                        "txn_id": final_evt["event_id"],
                        "account_id": final_evt["account_id"],
                        "decision": final_evt["decision"],
                        "score": float(final_evt.get("risk_score", 0.0)),
                        "ts": final_evt["event_ts"].isoformat(),
                        "reason_codes": final_evt.get("reason_codes", []),
                        "model_score": float(final_evt.get("features", {}).get("model_score", 0.0)),
                    }).encode("utf-8"))
                except Exception:
                    pass

                try:
                    P.flush(1.0)
                except Exception:
                    pass

                LAST_EVT_TS.set(final_evt["event_ts"].timestamp())
                if final_evt["decision"] != "PASS":
                    MSG_TOTAL.labels("alerted").inc()
                else:
                    MSG_TOTAL.labels("pass").inc()

                log.info(
                    "[persisted] acct=%s amt=%.2f decision=%s score=%.4f mode=%s",
                    final_evt["account_id"], final_evt["amount"], final_evt["decision"],
                    float(final_evt.get("risk_score", 0.0)), USE_MODEL
                )
            else:
                MSG_TOTAL.labels("pass").inc()
                log.info("[pass] acct=%s amt=%.2f (no rule/model trigger)",
                         txn.get("account_id"), txn.get("amount", 0.0))

            try:
                C.commit(message=msg, asynchronous=False)
                KAFKA_COMMITS.labels("ok").inc()
            except KafkaException as ke:
                KAFKA_COMMITS.labels("err").inc()
                log.warning("Commit failed: %s", ke)

            PROC_LAT.observe(time.perf_counter() - t0)

        except psycopg2.Error as db_err:
            MSG_TOTAL.labels("error").inc()
            log.exception("DB error; NOT committing offset: %s", db_err)
            time.sleep(0.5)
        except Exception as e:
            MSG_TOTAL.labels("error").inc()
            log.exception("Processing error; will retry: %s", e)
            time.sleep(0.5)

    log.info("Shutting down consumer loop...")
    try:
        C.close()
    except Exception:
        pass
    RUNNING.set(0)

# =============================
# FastAPI endpoints
# =============================
@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.get("/health")
def health():
    ok_pg = False
    ok_redis = False
    # DB ping
    try:
        conn = PG_POOL.getconn() if PG_POOL else psycopg2.connect(PG_DSN)
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            _ = cur.fetchone()
        ok_pg = True
    except Exception:
        ok_pg = False
    finally:
        if PG_POOL and 'conn' in locals() and conn:
            PG_POOL.putconn(conn)

    # Redis ping
    try:
        R.ping()
        ok_redis = True
    except Exception:
        ok_redis = False

    healthy = ok_pg and ok_redis
    HEALTH.set(1 if healthy else 0)

    return {
        "ok": healthy,
        "ts": datetime.utcnow().isoformat() + "Z",
        "kafka_bootstrap": BOOT,
        "group": GROUP_ID,
        "topic": TXN_TOPIC,
        "postgres": "ok" if ok_pg else "err",
        "redis": "ok" if ok_redis else "err",
        "use_model": USE_MODEL,
        "decision_enable_model": DECISION_ENABLE_MODEL,
        "model_server": MODEL_SERVER_URL,
        "thresholds": {
            "champion": CHAMPION_THRESHOLD,
            "middle_low": MIDDLE_BAND_LOW,
            "middle_high": MIDDLE_BAND_HIGH,
        },
        "hard_rules": {
            "max_amount": RULE_HARD_MAX_AMOUNT,
            "blocked_countries": sorted(RULE_BLOCKED_COUNTRIES),
        },
    }

@app.get("/healthz")
def healthz():
    h = health()
    return JSONResponse(status_code=200 if h["ok"] else 503, content={"status": "ok" if h["ok"] else "degraded"})

@app.post("/reload-rules")
def reload_rules():
    try:
        _ = rules()
        return {"ok": True, "reloaded": True}
    except Exception as e:
        return {"ok": False, "error": str(e)}

# =============================
# Lifecycle
# =============================
@app.on_event("startup")
def on_startup():
    global PG_POOL
    log.info("Starting risk_orchestrator (USE_MODEL=%s)...", USE_MODEL)
    # init DB pool first
    PG_POOL = ThreadedConnectionPool(minconn=1, maxconn=10, dsn=PG_DSN)
    ensure_schema()
    # start consumer
    t = threading.Thread(target=consumer_loop, daemon=True, name="kafka-consumer")
    t.start()

def _handle_sig(sig, frame):
    log.info("Signal %s received, stopping...", sig)
    _stop.set()

signal.signal(signal.SIGINT, _handle_sig)
signal.signal(signal.SIGTERM, _handle_sig)
