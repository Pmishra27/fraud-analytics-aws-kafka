# serving/local_serving/app.py

# --- Load environment early ---
from dotenv import load_dotenv
load_dotenv()

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, Dict, Any
import os, json, time, logging
import pandas as pd
import yaml

# --- Graph writer ---
from graph.neo4j_writer import GraphWriter
GRAPH = GraphWriter()

# ---------- Logging ----------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("serving.app")

# ---------- Env / Config ----------
MODEL_URI = os.getenv("MODEL_URI", "models:/fraud_xgb_model/Production")
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000")

REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
DECISIONS_TOPIC = os.getenv("DECISIONS_TOPIC", "decisions.v1")

CFG_PATH = os.getenv("CONFIG_YAML")  # optional: training/config.yaml path

# ---------- Load features from config (fallback only) ----------
FEATURES = ["amount", "txn_count_1h", "txn_sum_1h", "zscore_amount"]  # fallback
try:
    if CFG_PATH and os.path.exists(CFG_PATH):
        with open(CFG_PATH, "r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f) or {}
            if isinstance(cfg.get("features"), list) and cfg["features"]:
                FEATURES = cfg["features"]
                log.info("Loaded FEATURES from config: %s", FEATURES)
            else:
                log.warning("No 'features' in config; using fallback: %s", FEATURES)
    else:
        log.warning(
            "CONFIG_YAML not set or not found: %s; using fallback FEATURES: %s",
            CFG_PATH, FEATURES,
        )
except Exception as e:
    log.exception("Failed to load FEATURES from %s: %s", CFG_PATH, e)

# ---------- MLflow model load & signature ----------
MODEL = None
FEATURE_TYPES: Dict[str, str] = {}
try:
    import mlflow
    import mlflow.pyfunc as pyfunc
    from mlflow.models import get_model_info

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    log.info("📦 Loading model from URI: %s", MODEL_URI)
    MODEL = pyfunc.load_model(MODEL_URI)
    log.info("✅ Model loaded successfully")

    # Discover model signature to determine feature names & primitive types
    try:
        info = get_model_info(MODEL_URI)
        if info and info.signature and info.signature.inputs:
            FEATURES = [x.name for x in info.signature.inputs.inputs]
            for x in info.signature.inputs.inputs:
                t = getattr(x, "type", None)
                FEATURE_TYPES[x.name] = str(t) if t else "double"
            log.info("Using FEATURES from model signature: %s", FEATURES)
        else:
            log.warning("Model signature missing; fallback to FEATURES=%s", FEATURES)
    except Exception as e:
        log.warning("Could not fetch model signature: %s", e)

except Exception as e:
    log.exception("❌ Failed to load MLflow model: %s", e)
    MODEL = None

# ---------- Redis client (optional) ----------
R = None
try:
    import redis
    R = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0)
    R.ping()
    log.info("Redis connected at %s:%s", REDIS_HOST, REDIS_PORT)
except Exception as e:
    log.warning("Redis unavailable: %s", e)
    R = None

# ---------- Feature providers ----------
# NOTE: providers were moved under features/providers; import from package root.
from features import RedisJsonProvider, CompositeProvider
try:
    from features import FeastProvider  # exported as optional in features/__init__.py
except Exception:
    FeastProvider = None  # type: ignore

providers_list = [RedisJsonProvider()]
if FeastProvider:
    try:
        providers_list.append(FeastProvider(repo_path="features"))
        log.info("FeastProvider enabled (repo_path=features)")
    except Exception as e:
        log.warning("FeastProvider init failed; continuing without Feast (%s)", e)

PROVIDER = CompositeProvider(providers_list)

# ---------- Kafka producer (optional) ----------
PRODUCER = None
try:
    from confluent_kafka import Producer
    PRODUCER = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    log.info("Kafka producer ready (bootstrap=%s)", KAFKA_BOOTSTRAP)
except Exception as e:
    log.warning("Kafka producer not available (%s)", e)
    PRODUCER = None

# ---------- Rules engine ----------
from rules.engine import RuleEngine
# Default to local rules; override with RULES_PATH env to point elsewhere if needed.
RULES_PATH = os.getenv("RULES_PATH", "local_serving/rules.yaml")
RULES = RuleEngine(RULES_PATH)

def fuse_decision(rule_action: str, model_prob: float, thresholds: Dict[str, float] | None = None) -> str:
    """
    Fusion policy:
      - HARD_DECLINE / REVIEW from rules win immediately.
      - Otherwise, use model threshold (default 0.75) to escalate to REVIEW.
    """
    if rule_action in ("HARD_DECLINE", "REVIEW"):
        return rule_action
    t = (thresholds or {}).get("default", 0.75)
    return "REVIEW" if model_prob >= t else "APPROVE"

# ---------- FastAPI ----------
app = FastAPI(title="Fraud Scoring Service", version="0.5.2")

# --- Neo4j lifecycle ---
@app.on_event("startup")
def _init_graph():
    try:
        GRAPH.init_schema()
        log.info("Neo4j schema ready")
    except Exception as e:
        log.warning("Neo4j schema init skipped: %s", e)

@app.on_event("shutdown")
def _close_graph():
    try:
        GRAPH.close()
    except Exception:
        pass

# ---------- Request schema ----------
class Txn(BaseModel):
    txn_id: str
    account_id: str
    amount: float
    channel: str
    txn_ts: int
    ip: Optional[str] = None
    device_id: Optional[str] = None
    geo_country: Optional[str] = None
    # merchant_id: Optional[str] = None

# ---------- Helpers ----------
def _cast_to_expected_type(name: str, val: Any) -> Any:
    """Cast value to the model's expected primitive type."""
    t = FEATURE_TYPES.get(name, "double")
    if "long" in t:
        try:
            return int(val)
        except Exception:
            return 0
    try:
        return float(val)
    except Exception:
        return 0.0

# ---------- Endpoints ----------
@app.get("/health")
def health():
    neo4j_ok = True
    try:
        GRAPH._run("RETURN 1 AS ok")
    except Exception:
        neo4j_ok = False

    feast_ok = bool(FeastProvider)
    return {
        "status": "ok",
        "model_loaded": MODEL is not None,
        "redis": bool(R),
        "neo4j": neo4j_ok,
        "feast_available": feast_ok,
        "kafka_producer": PRODUCER is not None,
        "features": FEATURES,
        "model_uri": MODEL_URI,
        "tracking_uri": MLFLOW_TRACKING_URI,
    }

@app.get("/inspect")
def inspect(account_id: str, amount: float = 0.0):
    feats = PROVIDER.fetch_online({"account_id": account_id})
    base = {
        "amount": amount,
        **{k: feats.get(k, 0) for k in [
            "txn_count_1h", "txn_sum_1h", "zscore_amount", "acct_age_days", "device_diversity_7d"
        ]}
    }
    model_row = {name: _cast_to_expected_type(name, base.get(name, 0)) for name in FEATURES}
    return {"features": feats, "model_row": model_row, "FEATURES": FEATURES}

@app.get("/inspect/feast/{account_id}")
def inspect_feast(account_id: str):
    if not FeastProvider:
        # 501 Not Implemented makes it explicit the feature is not available in this deployment
        raise HTTPException(status_code=501, detail="FeastProvider not available")
    feats = FeastProvider(repo_path="features").fetch_online({"account_id": account_id})
    return {"account_id": account_id, "feast_features": feats}

@app.post("/score")
def score(txn: Txn):
    t0 = time.time()

    # 1) Fetch online features
    feats = PROVIDER.fetch_online({"account_id": txn.account_id})

    # 2) Build base feature map
    base = {
        "amount": txn.amount,
        "txn_count_1h": feats.get("txn_count_1h", 0),
        "txn_sum_1h": feats.get("txn_sum_1h", 0.0),
        "zscore_amount": feats.get("zscore_amount", 0.0),
        "acct_age_days": feats.get("acct_age_days", 0),
        "device_diversity_7d": feats.get("device_diversity_7d", 0),
        "channel": (txn.channel or "").upper(),
        "geo_country": txn.geo_country,
    }

    # 3) Prepare model row and predict
    model_row = {n: _cast_to_expected_type(n, base.get(n, 0)) for n in FEATURES}
    X = pd.DataFrame([model_row], columns=FEATURES)

    score_val = 0.01
    if MODEL:
        try:
            score_val = float(MODEL.predict(X)[0])
        except Exception as e:
            log.warning("Model.predict failed: %s", e)

    # 4) Rules
    rule_action, rule_reasons, rule_ids = RULES.evaluate(base)

    # 5) Fuse
    decision = fuse_decision(rule_action, score_val)

    # 6) Build event
    out = {
        "txn_id": txn.txn_id,
        "account_id": txn.account_id,
        "amount": txn.amount,
        "channel": txn.channel,
        "geo_country": txn.geo_country,
        "score": score_val,
        "decision": decision,
        "rule_action": rule_action,
        "rule_ids": rule_ids,
        "reasons": rule_reasons,
        "model_uri": MODEL_URI if MODEL else "",
        "ts": int(time.time() * 1000),
    }

    # 7) Publish to Kafka (best-effort)
    if PRODUCER:
        try:
            PRODUCER.produce(DECISIONS_TOPIC, json.dumps(out).encode("utf-8"))
            PRODUCER.flush(0)
        except Exception as e:
            log.warning("Kafka publish failed: %s", e)

    # 8) Write to Neo4j (non-blocking best-effort)
    try:
        GRAPH.upsert_event(
            evt={
                **out,
                "device_id": txn.device_id,
                "ip": txn.ip,
                # "merchant_id": txn.merchant_id if hasattr(txn, "merchant_id") else None,
            },
            feats={
                "txn_count_1h": base.get("txn_count_1h"),
                "txn_sum_1h": base.get("txn_sum_1h"),
                "zscore_amount": base.get("zscore_amount"),
                "acct_age_days": base.get("acct_age_days"),
                "device_diversity_7d": base.get("device_diversity_7d"),
            },
        )
    except Exception as e:
        log.warning("Graph write failed (non-blocking): %s", e)

    # 9) API response
    return {
        "txn_id": txn.txn_id,
        "score": score_val,
        "decision": decision,
        "rule_action": rule_action,
        "rule_ids": rule_ids,
        "reasons": rule_reasons,
        "latency_ms": int((time.time() - t0) * 1000),
    }

@app.get("/rules")
def show_rules():
    RULES.maybe_reload()
    return {
        "default_action": RULES.default_action,
        "rules": [
            {
                "id": r.id,
                "when": r.when,
                "action": r.action,
                "reason": r.reason,
                "priority": r.priority,
            }
            for r in RULES.rules
        ],
    }

@app.get("/meta")
def meta():
    return {
        "model_uri": MODEL_URI,
        "features": FEATURES,
        "tracking_uri": MLFLOW_TRACKING_URI,
        "kafka_bootstrap": KAFKA_BOOTSTRAP,
        "decisions_topic": DECISIONS_TOPIC,
        "redis_host": REDIS_HOST,
        "redis_port": REDIS_PORT,
    }
