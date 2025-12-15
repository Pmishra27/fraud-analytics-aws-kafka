#!/usr/bin/env python3
# streaming/feature_updator.py
"""
Feature Updator (enriched):
- Consumes txn.payments.v1 from Kafka
- Updates online features in Redis (minute buckets, Welford z-score, device diversity HLL)
- Detects short-term surge via 5m window
- Computes centralized risk_score + decision using rules stored as YAML in Redis DB=1
- Writes serving features JSON for read APIs/UIs
- Optionally pushes features to Feast (online/offline)
- Sinks enriched raw events (decision/risk_score included) to S3 or local gz NDJSON
- Exposes Prometheus metrics (optional)

Redis keys (DB=features):
  acct:{account_id}:b:{YYYYMMDDHHMM}  -> hash {"count": int, "sum": float}      (TTL 3h)
  acct:{account_id}:welf              -> hash {"n": int, "mean": float, "m2": float} (TTL 8d)
  acct:{account_id}:first_seen        -> string ts_ms                            (no TTL)
  acct:{account_id}:devhll7d          -> HLL (PFADD/PFCOUNT)                     (TTL 8d)
  account_txn_stats:{account_id}      -> JSON serving features                   (TTL configurable)
  seen:{txn_id}                       -> idempotency key                         (TTL configurable)

Rules (DB=1, managed by rules_api):
  Key "rules:current" stores YAML like:
    thresholds: { z_amount: 3.0, geo_velocity_kmph: 800, device_change_ratio_7d: 0.4 }
    weights:    { z_amount: 0.35, geo_velocity: 0.25, device_change: 0.15, surge_5m: 0.25 }
    cutoffs:    { alert: 0.70, soft_block: 0.85, hard_block: 0.93 }

Decisions:
  APPROVE | ALERT | SOFT_BLOCK | HARD_BLOCK
"""

from __future__ import annotations

import os
import json
import time
import gzip
import uuid
import math
import signal
import logging
import datetime as dt
from typing import Tuple, Dict, Any, Optional, List

from dotenv import load_dotenv
import pandas as pd
import redis
import yaml
from confluent_kafka import Consumer, KafkaException

# ---------- Optional Feast ----------
try:
    from feast import FeatureStore  # type: ignore
    _feast_available = True
except Exception:
    _feast_available = False
    FeatureStore = None  # type: ignore

# ---------- Optional S3 ----------
S3 = None
try:
    import boto3  # type: ignore
except Exception:
    boto3 = None

# ---------- Optional Prometheus ----------
try:
    from prometheus_client import Counter, Histogram, Gauge, start_http_server
    _prom_available = True
except Exception:
    _prom_available = False
    Counter = Histogram = Gauge = start_http_server = None  # type: ignore


# ============================================================
# Env helpers
# ============================================================
def env_str(name: str, default: str) -> str:
    v = os.getenv(name)
    return default if v is None or v.strip() == "" else v

def env_int(name: str, default: int) -> int:
    v = os.getenv(name)
    try:
        return int(v) if v not in (None, "", " ") else default
    except Exception:
        return default

def env_bool(name: str, default: bool) -> bool:
    v = os.getenv(name)
    if v is None:
        return default
    return v.lower() not in ("0", "false", "no")


# ============================================================
# Config & logging
# ============================================================
load_dotenv()

LOG_LEVEL = env_str("LOG_LEVEL", "INFO").upper()
logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("feature_updator")

# Kafka
KAFKA_BOOTSTRAP = env_str("KAFKA_BOOTSTRAP", "kafka:9092")
PAYMENTS_TOPIC  = env_str("PAYMENTS_TOPIC",  "txn.payments.v1")
GROUP_ID        = env_str("CONSUMER_GROUP",  "feature-updater.v2")

# Redis (features)
REDIS_HOST          = env_str("REDIS_HOST", "redis")
REDIS_PORT          = env_int("REDIS_PORT", 6379)
REDIS_DB_FEATURES   = env_int("REDIS_DB_FEATURES", 0)
SERVING_TTL_SECONDS = env_int("SERVING_TTL_SECONDS", 3600)  # TTL for account_txn_stats:*

# Redis (rules)
RULES_REDIS_HOST = env_str("RULES_REDIS_HOST", REDIS_HOST)
RULES_REDIS_PORT = env_int("RULES_REDIS_PORT", REDIS_PORT)
RULES_REDIS_DB   = env_int("RULES_REDIS_DB", 1)
RULES_KEY        = env_str("RULES_KEY", "rules:current")
RULES_TTL_S      = env_int("RULES_TTL_S", 5)

# Idempotency
IDEMPOTENCY_ENABLED = env_bool("IDEMPOTENCY_ENABLED", True)
IDEMPOTENCY_TTL_S   = env_int("IDEMPOTENCY_TTL_S", 6 * 3600)

# Raw sink
S3_BUCKET      = env_str("S3_BUCKET", "")
S3_PREFIX      = env_str("S3_PREFIX", "raw_payments")
LOCAL_SINK_DIR = env_str("LOCAL_SINK_DIR", "./data/raw_payments")
FLUSH_EVERY    = env_int("FLUSH_EVERY", 500)
FLUSH_SEC      = env_int("FLUSH_SEC",   30)

# Feast toggles
FEAST_ENABLED       = env_bool("FEAST_ENABLED", True) and _feast_available
FEAST_REPO_PATH     = env_str("FEAST_REPO", "features")
FEAST_PUSH_NAME     = env_str("FEAST_PUSH_NAME", "txn_stats_push")
FEAST_PUSH_BATCH    = env_int("FEAST_PUSH_BATCH", 100)
FEAST_PUSH_FLUSH_S  = env_int("FEAST_PUSH_FLUSH_S", 5)

# Metrics
METRICS_ENABLED     = env_bool("METRICS_ENABLED", True) and _prom_available
METRICS_PORT        = env_int("METRICS_PORT", 8011)

UTC = dt.timezone.utc


# ============================================================
# Clients (Redis, Kafka, S3, Feast)
# ============================================================
# Redis features DB: decode_responses=True for str->str maps (simpler math parsing)
R = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    db=REDIS_DB_FEATURES,
    decode_responses=True,
    socket_timeout=3,
    socket_connect_timeout=3,
    health_check_interval=30,
)

# Redis rules DB: decode_responses=True (rules YAML is text)
Rrules = redis.Redis(
    host=RULES_REDIS_HOST,
    port=RULES_REDIS_PORT,
    db=RULES_REDIS_DB,
    decode_responses=True,
    socket_timeout=3,
    socket_connect_timeout=3,
    health_check_interval=30,
)

# Kafka consumer
C = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True,
    "session.timeout.ms": 45000,
    "max.poll.interval.ms": 300000,
    "fetch.min.bytes": 65536,
    "fetch.wait.max.ms": 100
})

# S3
if S3_BUCKET and boto3:
    try:
        S3 = boto3.client("s3")
        log.info("S3 enabled: bucket=%s", S3_BUCKET)
    except Exception as e:
        log.warning("boto3/S3 unavailable (%s); will use local sink.", e)
        S3 = None
        S3_BUCKET = ""

# Feast
store: Optional[FeatureStore] = None
feast_pending: List[Dict[str, Any]] = []
feast_last_flush = time.time()

def feast_init():
    global store
    if not FEAST_ENABLED:
        log.info("Feast push disabled.")
        return
    try:
        store = FeatureStore(repo_path=FEAST_REPO_PATH)  # type: ignore
        log.info("Feast initialized at repo_path=%s", FEAST_REPO_PATH)
    except Exception as e:
        log.warning("Feast not available (%s). Disabling.", e)
        os.environ["FEAST_ENABLED"] = "0"


# ============================================================
# Metrics
# ============================================================
if METRICS_ENABLED:
    start_http_server(METRICS_PORT)
    MET_MSGS = Counter("feature_updator_messages_total", "Messages processed", ["result"])
    MET_RAW  = Counter("feature_updator_raw_sink_records_total", "Records written to sink", ["target"])
    MET_REDIS_OPS = Counter("feature_updator_redis_ops_total", "Redis operations", ["op"])
    MET_LAT  = Histogram("feature_updator_process_latency_seconds", "Per-message processing latency")
    MET_FEAST_ROWS = Counter("feature_updator_feast_push_rows_total", "Feast rows pushed")
else:
    MET_MSGS = MET_RAW = MET_REDIS_OPS = MET_LAT = MET_FEAST_ROWS = None  # type: ignore


# ============================================================
# Utilities & feature functions
# ============================================================
def _bucket_str(ts_ms: int) -> str:
    d = dt.datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
    return d.strftime("%Y%m%d%H%M")  # UTC minute bucket

def bump_minute_bucket(acct: str, ts_ms: int, amount: float):
    key = f"acct:{acct}:b:{_bucket_str(ts_ms)}"
    p = R.pipeline()
    p.hincrby(key, "count", 1)
    p.hincrbyfloat(key, "sum", float(amount))
    p.expire(key, 3 * 3600)
    p.execute()
    if MET_REDIS_OPS: MET_REDIS_OPS.labels(op="minute_bucket").inc()

def _hgetall_many(keys: List[str]) -> List[Dict[str, str]]:
    p = R.pipeline()
    for k in keys:
        p.hgetall(k)
    res = p.execute()
    if MET_REDIS_OPS: MET_REDIS_OPS.labels(op="hgetall_many").inc(len(keys))
    return res

def rollup_last_60m(acct: str, ref_ts_ms: int) -> Tuple[int, float]:
    ref = dt.datetime.fromtimestamp(ref_ts_ms / 1000.0, tz=UTC)
    keys = [f"acct:{acct}:b:{(ref - dt.timedelta(minutes=i)).strftime('%Y%m%d%H%M')}" for i in range(60)]
    buckets = _hgetall_many(keys)
    total_c = 0
    total_s = 0.0
    for h in buckets:
        if h:
            total_c += int(h.get("count", "0"))
            total_s += float(h.get("sum", "0"))
    return total_c, total_s

def welford_update(acct: str, x: float):
    k = f"acct:{acct}:welf"
    h = R.hgetall(k)
    if MET_REDIS_OPS: MET_REDIS_OPS.labels(op="hgetall").inc()
    n = int(h.get("n", "0")) if h else 0
    mean = float(h.get("mean", "0")) if h else 0.0
    m2 = float(h.get("m2", "0")) if h else 0.0

    n += 1
    delta = x - mean
    mean += delta / n
    m2 += delta * (x - mean)

    R.hset(k, mapping={"n": n, "mean": mean, "m2": m2})
    R.expire(k, 8 * 24 * 3600)
    if MET_REDIS_OPS: MET_REDIS_OPS.labels(op="welford_update").inc()

def zscore(acct: str, x: float, min_n: int = 2) -> float:
    h = R.hgetall(f"acct:{acct}:welf")
    if MET_REDIS_OPS: MET_REDIS_OPS.labels(op="hgetall").inc()
    n = int(h.get("n", "0"))
    mean = float(h.get("mean", "0"))
    m2 = float(h.get("m2", "0"))
    if n < min_n:
        return 0.0
    var = m2 / (n - 1) if n > 1 else 0.0
    std = math.sqrt(var) if var > 0 else 0.0
    return 0.0 if std == 0.0 else (x - mean) / std

def get_acct_age_days(acct: str, now_ms: int) -> int:
    key = f"acct:{acct}:first_seen"
    fs = R.get(key)
    if MET_REDIS_OPS: MET_REDIS_OPS.labels(op="get").inc()
    if fs is None:
        R.set(key, str(now_ms))
        if MET_REDIS_OPS: MET_REDIS_OPS.labels(op="set").inc()
        return 0
    try:
        fs_ms = int(fs)
        return max(0, int((now_ms - fs_ms) // 86_400_000))
    except Exception:
        R.set(key, str(now_ms))
        if MET_REDIS_OPS: MET_REDIS_OPS.labels(op="set").inc()
        return 0

def bump_device_diversity_7d(acct: str, device_id: Optional[str]) -> int:
    if not device_id:
        device_id = "unknown"
    hll_key = f"acct:{acct}:devhll7d"
    try:
        R.pfadd(hll_key, device_id)
        R.expire(hll_key, 8 * 24 * 3600)
        if MET_REDIS_OPS: MET_REDIS_OPS.labels(op="pfadd").inc()
        return int(R.pfcount(hll_key))
    except Exception as e:
        log.warning("HLL update failed for %s: %s", hll_key, e)
        return 0

def surge_5m(acct: str, ts_ms: int, minutes: int = 5, threshold: int = 4) -> bool:
    now = dt.datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
    keys = [f"acct:{acct}:b:{(now - dt.timedelta(minutes=i)).strftime('%Y%m%d%H%M')}" for i in range(minutes)]
    buckets = _hgetall_many(keys)
    total = 0
    for h in buckets:
        if h:
            total += int(h.get("count", "0"))
    return total >= threshold

def write_serving_features(
    acct: str,
    count_1h: int,
    sum_1h: float,
    z: float,
    acct_age_days: int,
    device_div_7d: int,
):
    key = f"account_txn_stats:{acct}"
    doc = {
        "txn_count_1h": int(count_1h),
        "txn_sum_1h": float(sum_1h),
        "zscore_amount": float(z),
        "acct_age_days": int(acct_age_days),
        "device_diversity_7d": int(device_div_7d),
    }
    # set with TTL to avoid stale features
    R.set(key, json.dumps(doc), ex=SERVING_TTL_SECONDS)
    if MET_REDIS_OPS: MET_REDIS_OPS.labels(op="set_serving").inc()


# ============================================================
# Raw sink (S3 or local gz NDJSON)
# ============================================================
class RawWriter:
    def __init__(self):
        self.buff: List[str] = []
        self.last_flush = time.time()

    def _s3_key(self, ts_ms: int) -> str:
        d = dt.datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
        return f"{S3_PREFIX}/dt={d:%Y-%m-%d}/hour={d:%H}/part-{uuid.uuid4().hex}.json.gz"

    def _local_path(self, ts_ms: int) -> str:
        d = dt.datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
        path = os.path.join(LOCAL_SINK_DIR, f"dt={d:%Y-%m-%d}", f"hour={d:%H}")
        os.makedirs(path, exist_ok=True)
        return os.path.join(path, f"part-{uuid.uuid4().hex}.json.gz")

    def add(self, record: dict):
        self.buff.append(json.dumps(record, separators=(",", ":")))
        now = time.time()
        if len(self.buff) >= FLUSH_EVERY or (now - self.last_flush) >= FLUSH_SEC:
            self.flush()

    def flush(self):
        if not self.buff:
            return
        payload = ("\n".join(self.buff)).encode("utf-8")
        gz = gzip.compress(payload)
        ts_ms = int(time.time() * 1000)

        if S3_BUCKET and S3:
            key = self._s3_key(ts_ms)
            S3.put_object(
                Bucket=S3_BUCKET,
                Key=key,
                Body=gz,
                ContentType="application/json",
                ContentEncoding="gzip",
            )
            if MET_RAW: MET_RAW.labels(target="s3").inc(len(self.buff))
            log.info("[raw->s3] wrote s3://%s/%s (%d recs)", S3_BUCKET, key, len(self.buff))
        else:
            path = self._local_path(ts_ms)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as f:
                f.write(gz)
            if MET_RAW: MET_RAW.labels(target="local").inc(len(self.buff))
            log.info("[raw->local] wrote %s (%d recs)", path, len(self.buff))

        self.buff.clear()
        self.last_flush = time.time()

writer = RawWriter()


# ============================================================
# Feast push
# ============================================================
def feast_enqueue(account_id: str, feats: Dict[str, Any], txn_ts_ms: int):
    if not (FEAST_ENABLED and store):
        return
    event_dt = dt.datetime.fromtimestamp(txn_ts_ms / 1000.0, tz=UTC)
    row = {"account_id": account_id, "event_ts": event_dt, **feats}
    feast_pending.append(row)

def feast_flush(force: bool = False):
    global feast_pending, feast_last_flush
    if not (FEAST_ENABLED and store):
        feast_pending.clear()
        return
    if not feast_pending:
        return
    timed_out = (time.time() - feast_last_flush) >= FEAST_PUSH_FLUSH_S
    if not force and not timed_out and len(feast_pending) < FEAST_PUSH_BATCH:
        return
    batch = feast_pending[:]
    feast_pending.clear()
    try:
        df = pd.DataFrame(batch)
        store.push(FEAST_PUSH_NAME, df)  # type: ignore
        if MET_FEAST_ROWS: MET_FEAST_ROWS.inc(len(df))
        log.info("[feast] pushed %d rows to %s", len(df), FEAST_PUSH_NAME)
    except Exception as e:
        log.warning("[feast] push failed (rows=%d): %s", len(batch), e)
    finally:
        feast_last_flush = time.time()


# ============================================================
# Rules loader + scoring
# ============================================================
_rules_cached: Optional[dict] = None
_rules_cached_at: float = 0.0

def load_rules_ttl(ttl_s: int = RULES_TTL_S) -> dict:
    global _rules_cached, _rules_cached_at
    now = time.time()
    if _rules_cached is not None and (now - _rules_cached_at) < ttl_s:
        return _rules_cached
    raw = Rrules.get(RULES_KEY)
    try:
        cfg = yaml.safe_load(raw) if raw else {}
        if not isinstance(cfg, dict):
            cfg = {}
    except Exception as e:
        log.warning("rules parse error: %s; using empty rules", e)
        cfg = {}
    _rules_cached = cfg or {}
    _rules_cached_at = now
    return _rules_cached

def _bool01(x: bool) -> float:
    return 1.0 if x else 0.0

def compute_risk_and_decision(rec: dict, z: float, acct: str, ts_ms: int) -> tuple[float, str, list[str]]:
    cfg = load_rules_ttl()

    th = cfg.get("thresholds", {}) or {}
    wt = cfg.get("weights", {}) or {}
    co = cfg.get("cutoffs", {}) or {}

    z_th   = float(th.get("z_amount", 3.0))
    gv_th  = float(th.get("geo_velocity_kmph", 800.0))
    dev_th = float(th.get("device_change_ratio_7d", 0.4))

    wz  = float(wt.get("z_amount", 0.35))
    wgv = float(wt.get("geo_velocity", 0.25))
    wdc = float(wt.get("device_change", 0.15))
    wsg = float(wt.get("surge_5m", 0.25))

    alert_c = float(co.get("alert", 0.70))
    soft_c  = float(co.get("soft_block", 0.85))
    hard_c  = float(co.get("hard_block", 0.93))

    zflag = abs(float(z)) >= z_th
    gv    = float(rec.get("geo_velocity_kmph") or 0.0)
    dcr   = float(rec.get("device_change_ratio_7d") or 0.0)
    gvflag  = gv >= gv_th
    dcrflag = dcr >= dev_th
    sgflag  = surge_5m(acct, ts_ms)

    # weighted sum of boolean signals
    base = (wz * _bool01(zflag)) + (wgv * _bool01(gvflag)) + (wdc * _bool01(dcrflag)) + (wsg * _bool01(sgflag))
    score = round(min(1.0, max(0.0, base)), 3)

    if score >= hard_c:
        decision = "HARD_BLOCK"
    elif score >= soft_c:
        decision = "SOFT_BLOCK"
    elif score >= alert_c:
        decision = "ALERT"
    else:
        decision = "APPROVE"

    labels: List[str] = []
    if score >= alert_c:
        labels.append("high_risk")
    if decision == "SOFT_BLOCK":
        labels.append("soft_block")
    if decision == "HARD_BLOCK":
        labels.append("hard_block")

    return score, decision, labels


# ============================================================
# Idempotency
# ============================================================
def seen_before(txn_id: Optional[str], ttl_s: int = IDEMPOTENCY_TTL_S) -> bool:
    if not (IDEMPOTENCY_ENABLED and txn_id):
        return False
    key = f"seen:{txn_id}"
    # SET with NX returns True if set, None if it already existed
    ok = R.set(key, "1", ex=ttl_s, nx=True)
    if MET_REDIS_OPS: MET_REDIS_OPS.labels(op="setnx_seen").inc()
    return ok is None


# ============================================================
# Main loop
# ============================================================
_running = True
def _graceful_shutdown(sig, frame):
    global _running
    log.info("Received %s; shutting down...", sig)
    _running = False

signal.signal(signal.SIGINT, _graceful_shutdown)
signal.signal(signal.SIGTERM, _graceful_shutdown)


def main():
    log.info("[cfg] kafka=%s topic=%s group=%s", KAFKA_BOOTSTRAP, PAYMENTS_TOPIC, GROUP_ID)
    log.info("[cfg] redis(features)=%s:%s db=%d serving_ttl=%ds", REDIS_HOST, REDIS_PORT, REDIS_DB_FEATURES, SERVING_TTL_SECONDS)
    log.info("[cfg] redis(rules)=%s:%s db=%d key=%s ttl=%ds", RULES_REDIS_HOST, RULES_REDIS_PORT, RULES_REDIS_DB, RULES_KEY, RULES_TTL_S)
    log.info("[cfg] sink: %s", f"s3://{S3_BUCKET}/{S3_PREFIX}" if S3_BUCKET and S3 else LOCAL_SINK_DIR)
    log.info("[cfg] feast=%s repo=%s push_name=%s", "ENABLED" if FEAST_ENABLED else "DISABLED", FEAST_REPO_PATH, FEAST_PUSH_NAME)
    log.info("[cfg] metrics=%s port=%s", "ENABLED" if METRICS_ENABLED else "DISABLED", METRICS_PORT)
    feast_init()

    C.subscribe([PAYMENTS_TOPIC])
    processed = 0
    polled = 0
    last_log = time.time()

    while _running:
        msg = C.poll(1.0)
        if msg is None:
            writer.flush()
            feast_flush(force=False)
            continue

        if msg.error():
            log.warning("[kafka] %s", msg.error())
            if MET_MSGS: MET_MSGS.labels(result="kafka_error").inc()
            continue

        polled += 1
        t0 = time.time()
        try:
            rec = json.loads(msg.value().decode("utf-8"))

            txn_id = rec.get("txn_id")
            acct   = rec.get("account_id")
            amt    = rec.get("amount")
            tsms   = int(rec.get("txn_ts") or int(time.time() * 1000))
            device_id = rec.get("device_id")

            if acct is None or amt is None:
                raise ValueError("missing account_id or amount")
            amt = float(amt)
            if not math.isfinite(amt) or amt < 0:
                amt = 0.0

            # Idempotency: skip feature increments if duplicate
            duplicate = seen_before(txn_id)
            if not duplicate:
                bump_minute_bucket(acct, tsms, amt)
                welford_update(acct, amt)

            c1h, s1h = rollup_last_60m(acct, tsms)
            z = zscore(acct, amt)
            acct_age_days = get_acct_age_days(acct, tsms)
            device_div_7d = bump_device_diversity_7d(acct, device_id)

            # Centralized risk/decision
            risk_score, decision, labels = compute_risk_and_decision(rec, z, acct, tsms)

            # Respect existing producer decision only if it matches our vocabulary
            existing = rec.get("decision")
            valid_decisions = {"APPROVE", "ALERT", "SOFT_BLOCK", "HARD_BLOCK"}
            rec["decision"] = existing if (isinstance(existing, str) and existing in valid_decisions) else decision
            rec["risk_score"] = risk_score
            rec["labels"] = sorted(set((rec.get("labels") or []) + labels))

            # Write serving features for APIs/UIs
            write_serving_features(acct, c1h, s1h, z, acct_age_days, device_div_7d)

            # Feast enqueue
            if FEAST_ENABLED and store:
                feats = {
                    "txn_count_1h": int(c1h),
                    "txn_sum_1h": float(s1h),
                    "zscore_amount": float(z),
                    "acct_age_days": int(acct_age_days),
                    "device_diversity_7d": int(device_div_7d),
                }
                feast_enqueue(acct, feats, tsms)
                feast_flush(force=False)

            # Raw sink (enriched)
            writer.add(rec)

            processed += 1
            if MET_MSGS: MET_MSGS.labels(result="ok").inc()
            if MET_LAT:  MET_LAT.observe(time.time() - t0)

            # periodic progress
            if time.time() - last_log > 30:
                log.info("[ok] processed=%d polled=%d feast_queue=%d", processed, polled, len(feast_pending))
                last_log = time.time()

        except Exception as e:
            snippet = (msg.value() or b"")[:200]
            log.warning("process error: %s | value=%s", e, snippet)
            if MET_MSGS: MET_MSGS.labels(result="process_error").inc()

    # shutdown
    log.info("shutdown: flushing buffers...")
    try:
        writer.flush()
        feast_flush(force=True)
    finally:
        C.close()
        log.info("shutdown: done.")


if __name__ == "__main__":
    main()
