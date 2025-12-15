#!/usr/bin/env python3
# serving/local_serving/model_rule_api.py
# Hybrid FastAPI: MLflow model scoring + optional YAML rules (decision.py)

import os, json, time, logging
from typing import Optional, Dict, Any, List

import pandas as pd
from fastapi import FastAPI
from pydantic import BaseModel

# ---------- Logging ----------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("local_serving.model_rule_api")

# ---------- Environment ----------
MODEL_URI = os.getenv("MODEL_URI", "models:/fraud_xgb_model@champion")
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
ENABLE_RICH_RULES = os.getenv("ENABLE_RICH_RULES", "false").lower() == "true"

REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
DECISIONS_TOPIC = os.getenv("DECISIONS_TOPIC", "decisions.local")

# Thresholds when rich rules are disabled
THRESH_DECLINE = float(os.getenv("THRESH_DECLINE", "0.90"))
THRESH_STEPUP  = float(os.getenv("THRESH_STEPUP",  "0.70"))

# ---------- Redis (features) ----------
try:
    import redis
    R = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0)
    R.ping()
    log.info("Redis connected at %s:%s", REDIS_HOST, REDIS_PORT)
except Exception as e:
    log.warning("Redis not available (%s)", e)
    R = None

def fetch_online_features(account_id: str) -> Dict[str, Any]:
    default = {"txn_count_1h": 0, "txn_sum_1h": 0.0, "zscore_amount": 0.0,
               "acct_age_days": 0, "device_diversity_7d": 0}
    if not R:
        return default
    try:
        raw = R.get(f"account_txn_stats:{account_id}")
        if raw:
            doc = json.loads(raw)
            for k, v in default.items():
                doc.setdefault(k, v)
            return doc
    except Exception as e:
        log.warning("Redis read failed: %s", e)
    return default

# ---------- Kafka (optional) ----------
try:
    from confluent_kafka import Producer
    PRODUCER = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    log.info("Kafka producer ready (bootstrap=%s)", KAFKA_BOOTSTRAP)
except Exception as e:
    log.warning("Kafka unavailable (%s)", e)
    PRODUCER = None

def emit_decision(event: Dict[str, Any]) -> None:
    if not PRODUCER:
        return
    try:
        PRODUCER.produce(DECISIONS_TOPIC, json.dumps(event).encode("utf-8"))
        PRODUCER.poll(0)
    except Exception as e:
        log.warning("Kafka produce failed: %s", e)

# ---------- Model ----------
import mlflow, mlflow.pyfunc
mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
log.info("📦 Loading model from URI: %s", MODEL_URI)
MODEL = mlflow.pyfunc.load_model(MODEL_URI)
log.info("✅ Model loaded")

def predict_prob(row: Dict[str, Any]) -> float:
    """Robust single-row predict returning a float probability."""
    X = pd.DataFrame([row])
    try:
        y = MODEL.predict(X)
        # handle list/Series/ndarray/scalar
        if hasattr(y, "ravel"):
            y = y.ravel()[0]
        elif isinstance(y, (list, tuple)):
            y = y[0]
        return float(y)
    except Exception as e:
        log.warning("Model.predict failed: %s", e)
        return 0.01

# ---------- Rules ----------
from .decision import apply_decision  # YAML-driven rules

def simple_rules(score: float) -> (str, List[str]):
    if score >= THRESH_DECLINE:
        return "DECLINE", ["HighScore"]
    if score >= THRESH_STEPUP:
        return "STEP_UP", ["MediumScore"]
    return "APPROVE", []

# ---------- API ----------
app = FastAPI(title="Model+Rule Hybrid API", version="0.1.0")

class Txn(BaseModel):
    txn_id: str
    account_id: str
    amount: float
    channel: str
    txn_ts: int
    geo_country: Optional[str] = None
    ip: Optional[str] = None
    device_id: Optional[str] = None

@app.get("/health")
def health():
    return {
        "status": "ok",
        "model_uri": MODEL_URI,
        "rules_mode": "rich" if ENABLE_RICH_RULES else "simple",
        "redis": bool(R),
        "kafka": PRODUCER is not None,
    }

@app.post("/score")
def score(txn: Txn):
    t0 = time.time()
    f = fetch_online_features(txn.account_id)
    row = {
        "amount": txn.amount,
        "txn_count_1h": f["txn_count_1h"],
        "txn_sum_1h": f["txn_sum_1h"],
        "zscore_amount": f["zscore_amount"],
        "acct_age_days": f["acct_age_days"],
        "device_diversity_7d": f["device_diversity_7d"],
    }

    score_val = predict_prob(row)
    decision, reasons = (apply_decision(txn, score_val)
                         if ENABLE_RICH_RULES else simple_rules(score_val))

    event = {
        "txn_id": txn.txn_id,
        "account_id": txn.account_id,
        "score": score_val,
        "decision": decision,
        "reasons": reasons,
        "ts": int(time.time() * 1000),
    }
    emit_decision(event)
    return {**event, "latency_ms": int((time.time() - t0) * 1000),
            "rules_mode": "rich" if ENABLE_RICH_RULES else "simple"}
