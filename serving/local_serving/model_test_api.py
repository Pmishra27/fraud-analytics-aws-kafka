#serving/local_serving/model_test_api.py
# FastAPI scoring service for Fraud Analytics (AWS + Kafka + Redis + MLflow)

from fastapi import FastAPI, Query
from pydantic import BaseModel
from typing import Optional, Dict, Any, List
import os, json, time, logging

import pandas as pd

# --- Logging -----------------------------------------------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
log = logging.getLogger("serving.app")

# --- Env / Config -------------------------------------------------------------
MODEL_URI              = os.getenv("MODEL_URI", "models:/fraud_xgb_model/Production")
CONFIG_YAML            = os.getenv("CONFIG_YAML")  # optional; if present, will read features
REDIS_HOST             = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT             = int(os.getenv("REDIS_PORT", "6379"))

KAFKA_BOOTSTRAP        = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
DECISIONS_TOPIC        = os.getenv("DECISIONS_TOPIC", "decisions.v1")

# Decision thresholds (can be tuned live via .env)
THRESH_DECLINE         = float(os.getenv("THRESH_DECLINE", "0.90"))
THRESH_STEPUP          = float(os.getenv("THRESH_STEPUP",  "0.70"))

# Business guardrails
LOW_VALUE_APPROVE      = float(os.getenv("LOW_VALUE_APPROVE", "500"))  # e.g., auto-approve tiny txns if z is normal
Z_THRESHOLD_STRICT     = float(os.getenv("Z_THRESHOLD_STRICT", "3.0"))
HIGH_VALUE_OTP_AMOUNT  = float(os.getenv("HIGH_VALUE_OTP_AMOUNT", "50000"))  # adds "HighValueOTP" reason tag

# --- Optional: read FEATURES from training/config.yaml -----------------------
def _load_features_from_cfg() -> Optional[List[str]]:
    if not CONFIG_YAML or not os.path.exists(CONFIG_YAML):
        log.warning("CONFIG_YAML not set or not found: %s; using fallback FEATURES.", CONFIG_YAML)
        return None
    try:
        import yaml
        with open(CONFIG_YAML, "r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f) or {}
        # Prefer schema.features if present; else plain features
        feats = (cfg.get("schema") or {}).get("features") or cfg.get("features")
        if feats and isinstance(feats, list):
            return feats
    except Exception as e:
        log.warning("Failed to read features from CONFIG_YAML: %s", e)
    return None

FEATURES = _load_features_from_cfg() or [
    # Fallback to your current production model’s 6 inputs (order matters!)
    "amount",
    "txn_count_1h",
    "txn_sum_1h",
    "zscore_amount",
    "acct_age_days",
    "device_diversity_7d",
]

# --- MLflow model -------------------------------------------------------------
MODEL = None
MODEL_INFO = {"signature": None, "flavors": None, "name_uri": MODEL_URI}

def _load_model() -> None:
    global MODEL, MODEL_INFO
    import mlflow
    import mlflow.pyfunc
    log.info("📦 Loading model from URI: %s", MODEL_URI)
    MODEL = mlflow.pyfunc.load_model(MODEL_URI)
    try:
        # Best-effort to capture signature/flavors (for /meta)
        mv = getattr(MODEL, "_model_meta", None)
        if mv and getattr(mv, "signature", None):
            MODEL_INFO["signature"] = str(mv.signature)
        else:
            MODEL_INFO["signature"] = "unknown"
        MODEL_INFO["flavors"] = list(getattr(MODEL, "_flavors", {}).keys()) if hasattr(MODEL, "_flavors") else None
        log.info("✅ Model loaded successfully")
    except Exception:
        log.info("✅ Model loaded successfully")

# --- Redis client -------------------------------------------------------------
try:
    import redis
    R = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, socket_timeout=2, socket_connect_timeout=2)
    # ping once
    R.ping()
    log.info("Redis connected at %s:%s", REDIS_HOST, REDIS_PORT)
except Exception as e:
    log.warning("Redis not available (%s). Falling back to default features.", e)
    R = None

# --- Kafka producer (decisions sink) -----------------------------------------
PRODUCER = None
try:
    from confluent_kafka import Producer
    PRODUCER = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    log.info("Kafka producer ready (bootstrap=%s)", KAFKA_BOOTSTRAP)
except Exception as e:
    log.warning("Kafka producer not available (%s). decisions.v1 sink disabled.", e)

def _kafka_delivered(err, msg):
    if err is not None:
        log.error("[Kafka] Delivery failed: %s", err)
    else:
        log.debug("[Kafka] Message delivered to %s [%d] offset=%d",
                  msg.topic(), msg.partition(), msg.offset())

def _emit_decision(event: Dict[str, Any]) -> None:
    if not PRODUCER:
        return
    try:
        PRODUCER.produce(DECISIONS_TOPIC, value=json.dumps(event).encode("utf-8"), callback=_kafka_delivered)
        PRODUCER.poll(0)
    except Exception as e:
        log.error("Kafka produce failed: %s", e)

# --- FastAPI app --------------------------------------------------------------
app = FastAPI(title="Fraud Scoring Service", version="0.2.0")

class Txn(BaseModel):
    txn_id: str
    account_id: str
    amount: float
    channel: str
    txn_ts: int
    ip: Optional[str] = None
    device_id: Optional[str] = None
    geo_country: Optional[str] = None

# --- Helpers ------------------------------------------------------------------
def fetch_online_features(account_id: str) -> Dict[str, Any]:
    """
    Read online features built by streaming/feature_updator.py
    Key: account_txn_stats:{account_id}
    """
    default = {
        "txn_count_1h": 0,
        "txn_sum_1h": 0.0,
        "zscore_amount": 0.0,
        "acct_age_days": 0,
        "device_diversity_7d": 0,
    }
    if not R:
        return default
    try:
        raw = R.get(f"account_txn_stats:{account_id}")
        if raw:
            doc = json.loads(raw)
            # fill any missing with defaults
            for k, v in default.items():
                doc.setdefault(k, v)
            return doc
    except Exception as e:
        log.warning("Redis read failed: %s", e)
    return default

def build_model_row(txn: Txn, feats: Dict[str, Any]) -> Dict[str, Any]:
    row = {
        "amount": float(txn.amount),
        "txn_count_1h": float(feats.get("txn_count_1h", 0)),
        "txn_sum_1h": float(feats.get("txn_sum_1h", 0.0)),
        "zscore_amount": float(feats.get("zscore_amount", 0.0)),
        "acct_age_days": int(feats.get("acct_age_days", 0)),
        "device_diversity_7d": int(feats.get("device_diversity_7d", 0)),
    }
    return row

def apply_decision_rules(txn: Txn, score: float, feats: Dict[str, Any]) -> (str, List[str]):
    """
    Env-driven thresholds + guardrails.
    """
    reasons: List[str] = []

    # High-value tag (OTP / step-up requirement)
    if txn.amount >= HIGH_VALUE_OTP_AMOUNT:
        reasons.append("HighValueOTP")

    # Business guardrail: auto-approve small amounts if z-score is normal
    if txn.amount <= LOW_VALUE_APPROVE and feats.get("zscore_amount", 0.0) < Z_THRESHOLD_STRICT:
        return "APPROVE", reasons + ["LowAmountSafe"]

    # Score thresholds
    if score >= THRESH_DECLINE:
        return "DECLINE", reasons + ["HighScore"]
    if score >= THRESH_STEPUP:
        return "STEP_UP", reasons + ["MediumScore"]

    return "APPROVE", reasons

# --- Endpoints ----------------------------------------------------------------
@app.on_event("startup")
def _startup():
    _load_model()

@app.get("/health")
def health():
    return {"status": "ok", "model_loaded": MODEL is not None}

@app.get("/meta")
def meta():
    return {
        "model_uri": MODEL_INFO.get("name_uri"),
        "features_expected": FEATURES,
        "thresholds": {
            "THRESH_DECLINE": THRESH_DECLINE,
            "THRESH_STEPUP": THRESH_STEPUP,
            "LOW_VALUE_APPROVE": LOW_VALUE_APPROVE,
            "Z_THRESHOLD_STRICT": Z_THRESHOLD_STRICT,
            "HIGH_VALUE_OTP_AMOUNT": HIGH_VALUE_OTP_AMOUNT,
        },
        "model_info": MODEL_INFO,
        "kafka_topic": DECISIONS_TOPIC,
        "redis": {"host": REDIS_HOST, "port": REDIS_PORT},
    }

@app.get("/inspect")
def inspect(account_id: str = Query(...), amount: float = Query(...)):
    feats = fetch_online_features(account_id)
    dummy_txn = Txn(
        txn_id="inspect",
        account_id=account_id,
        amount=amount,
        channel="NA",
        txn_ts=int(time.time() * 1000),
    )
    row = build_model_row(dummy_txn, feats)
    return {
        "features_from_redis": feats,
        "model_row": row,
        "FEATURES": FEATURES,
        "model_loaded": MODEL is not None,
        "model_uri": MODEL_URI,
    }

@app.post("/score")
def score(txn: Txn):
    t0 = time.time()

    feats = fetch_online_features(txn.account_id)
    row = build_model_row(txn, feats)

    # Prepare input in the exact order expected by the model
    X_df = pd.DataFrame([[row[f] for f in FEATURES]], columns=FEATURES)

    # Predict probability
    score_val: float = 0.01  # safe default
    if MODEL is not None:
        try:
            yhat = MODEL.predict(X_df)
            # yhat should be array-like; robustly convert to float
            import numpy as np
            score_val = float(np.array(yhat).ravel()[0])
        except Exception as e:
            log.error("Model.predict failed: %s", e)

    decision, reasons = apply_decision_rules(txn, score_val, feats)

    resp = {
        "txn_id": txn.txn_id,
        "score": score_val,
        "decision": decision,
        "reasons": reasons,
        "latency_ms": int((time.time() - t0) * 1000),
    }

    # Emit to Kafka (fire-and-forget)
    try:
        out_event = {
            "txn_id": txn.txn_id,
            "account_id": txn.account_id,
            "amount": txn.amount,
            "channel": txn.channel,
            "geo_country": txn.geo_country,
            "score": score_val,
            "decision": decision,
            "reasons": reasons,
            "model_uri": MODEL_URI,
            "ts": int(time.time() * 1000),
        }
        _emit_decision(out_event)
    except Exception as e:
        log.error("Failed to emit decision to Kafka: %s", e)

    return resp
