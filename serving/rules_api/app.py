#!/usr/bin/env python3
# serving/rules_api/app.py
from __future__ import annotations

import json
import os
import time
from typing import Any, Dict, Optional, Tuple

import redis
import yaml
from confluent_kafka import Producer, KafkaException
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field, field_validator

# Prometheus
from prometheus_client import (
    Counter,
    Histogram,
    Gauge,
    generate_latest,
    CONTENT_TYPE_LATEST,
)

# =============================
# Config (env)
# =============================
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB_RULES = int(os.getenv("REDIS_DB_RULES", "1"))
RULES_KEY = os.getenv("RULES_KEY", "rules:current")
AUDIT_LIST = os.getenv("AUDIT_LIST", "rules:audit")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("RULES_TOPIC", "rules.config.v1")

ENABLE_CORS = os.getenv("ENABLE_CORS", "1") == "1"
# Seed profile to initialize store if empty: strict | demo
RULES_PROFILE = os.getenv("RULES_PROFILE", "strict").lower().strip()

# =============================
# Models
# =============================
class Thresholds(BaseModel):
    amount_min: float = Field(40000, ge=0)
    z_amount: float = Field(3.0, ge=0)
    geo_velocity_kmph: float = Field(800, ge=0)
    device_change_ratio_7d: float = Field(0.4, ge=0)


class Weights(BaseModel):
    z_amount: float = 0.35
    geo_velocity: float = 0.25
    device_change: float = 0.15
    surge_5m: float = 0.25


class Cutoffs(BaseModel):
    alert: float = Field(0.70, ge=0, le=1)
    soft_block: float = Field(0.85, ge=0, le=1)
    hard_block: float = Field(0.93, ge=0, le=1)


class RulesConfig(BaseModel):
    version: Optional[int] = None
    thresholds: Thresholds = Thresholds()
    weights: Weights = Weights()
    cutoffs: Cutoffs = Cutoffs()
    dampening_min: int = Field(10, ge=0)

    @field_validator("version", mode="before")
    def _default_version(cls, v):
        # keep whatever comes; version is assigned at save time if None
        return v


# Built-in profiles
STRICT_PROFILE: Dict[str, Any] = RulesConfig().model_dump()

DEMO_PROFILE: Dict[str, Any] = RulesConfig(
    thresholds=Thresholds(
        amount_min=20000,       # friendlier demo threshold
        z_amount=2.5,
        geo_velocity_kmph=800,
        device_change_ratio_7d=0.5,
    ),
    weights=Weights(
        z_amount=0.35,
        geo_velocity=0.35,      # boost signals already present
        device_change=0.25,
        surge_5m=0.05,          # placeholder until surge signal is live
    ),
    cutoffs=Cutoffs(
        alert=0.50,
        soft_block=0.70,
        hard_block=0.90,
    ),
    dampening_min=5,
).model_dump()


def profile_seed(name: str) -> Dict[str, Any]:
    return DEMO_PROFILE if name == "demo" else STRICT_PROFILE


# =============================
# Clients
# =============================
R = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    db=REDIS_DB_RULES,
    decode_responses=True,         # return str
    socket_timeout=3,
    socket_connect_timeout=3,
)
P = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})


# =============================
# Prometheus metrics
# =============================
RULE_UPDATES_TOTAL = Counter(
    "rules_updates_total", "Total successful full updates via POST /rules"
)
RULE_PATCHES_TOTAL = Counter(
    "rules_patches_total", "Total successful partial updates via PATCH /rules"
)
RULE_PROFILE_APPLIED_TOTAL = Counter(
    "rules_profile_applied_total",
    "Total profile applications via POST /rules/profile/{name}",
    ["profile"],
)
RULE_KAFKA_PUBLISH_ERRORS_TOTAL = Counter(
    "rules_kafka_publish_errors_total", "Total Kafka publish errors"
)
RULE_SAVE_SECONDS = Histogram(
    "rules_save_seconds", "Latency to validate+save rules to store (seconds)"
)
RULE_KAFKA_PUBLISH_SECONDS = Histogram(
    "rules_kafka_publish_seconds", "Latency to publish rules to Kafka (seconds)"
)

RULE_CURRENT_VERSION = Gauge(
    "rules_current_version", "Current active rules version (from Redis)"
)
RULE_LAST_UPDATE_UNIX_TS = Gauge(
    "rules_last_update_unix_ts", "Unix timestamp of last successful rules update"
)


# =============================
# App
# =============================
app = FastAPI(title="Rules API", version="2.1.0")
if ENABLE_CORS:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
        allow_credentials=True,
    )


# =============================
# Helpers
# =============================
def _load_yaml_from_store() -> str:
    return R.get(RULES_KEY) or yaml.safe_dump(profile_seed(RULES_PROFILE), sort_keys=False)


def _load_rules() -> RulesConfig:
    raw = _load_yaml_from_store()
    try:
        as_dict = yaml.safe_load(raw) or {}
        return RulesConfig(**as_dict)
    except Exception as e:
        raise HTTPException(500, f"bad rules in store: {e}")


def _publish(yaml_text: str, version: int):
    """Publish the YAML to Kafka; non-fatal on failure (we log + metric)."""
    with RULE_KAFKA_PUBLISH_SECONDS.time():
        try:
            P.produce(
                KAFKA_TOPIC,
                yaml_text.encode("utf-8"),
                headers=[
                    ("content-type", b"application/x-yaml"),
                    ("version", str(version).encode()),
                ],
            )
            P.flush(5)
        except KafkaException as e:
            RULE_KAFKA_PUBLISH_ERRORS_TOTAL.inc()
            # Resilient behavior: keep going; Redis has the source of truth
            print(f"[rules_api] WARN: Kafka publish failed: {e}")


def _audit_push(author: str, version: int, hint: str):
    entry = {"ts": int(time.time()), "author": author or "unknown", "version": version, "diff_hint": hint}
    R.lpush(AUDIT_LIST, json.dumps(entry))


def _save_rules(cfg: RulesConfig, author: str = "unknown") -> Tuple[int, str]:
    """Validate, version, persist to Redis, audit, and publish to Kafka."""
    start = time.perf_counter()
    current = _load_rules()
    next_ver = cfg.version if cfg.version is not None else (current.version or 0) + 1
    cfg.version = next_ver

    yaml_text = yaml.safe_dump(cfg.model_dump(), sort_keys=False)
    R.set(RULES_KEY, yaml_text)
    _audit_push(author, next_ver, "set_rules")
    _publish(yaml_text, next_ver)

    # Metrics
    RULE_SAVE_SECONDS.observe(time.perf_counter() - start)
    RULE_CURRENT_VERSION.set(cfg.version or 0)
    RULE_LAST_UPDATE_UNIX_TS.set(int(time.time()))
    return next_ver, yaml_text


def _merge_dict(base: Dict[str, Any], patch: Dict[str, Any]) -> Dict[str, Any]:
    """Recursive (shallow/deep) merge for PATCH."""
    out = dict(base)
    for k, v in patch.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _merge_dict(out[k], v)
        else:
            out[k] = v
    return out


# =============================
# Startup seed
# =============================
@app.on_event("startup")
def seed():
    try:
        if not R.get(RULES_KEY):
            seed_doc = profile_seed(RULES_PROFILE)
            R.set(RULES_KEY, yaml.safe_dump(seed_doc, sort_keys=False))
            RULE_CURRENT_VERSION.set(0)
            RULE_LAST_UPDATE_UNIX_TS.set(int(time.time()))
    except Exception as e:
        print(f"[rules_api] seed error: {e}")


# =============================
# Routes
# =============================
@app.get("/healthz")
def healthz():
    try:
        R.ping()
        return {"status": "ok", "redis": {"host": REDIS_HOST, "db": REDIS_DB_RULES}, "profile": RULES_PROFILE}
    except Exception as e:
        return JSONResponse(status_code=503, content={"status": "degraded", "error": str(e)})


@app.get("/metrics")
def metrics():
    data = generate_latest()
    return PlainTextResponse(content=data.decode("utf-8"), media_type=CONTENT_TYPE_LATEST)


@app.get("/rules", response_model=Dict[str, Any])
def get_rules():
    cfg = _load_rules()
    return cfg.model_dump()


@app.get("/rules/yaml", response_class=PlainTextResponse)
def get_rules_yaml():
    """Raw YAML view (useful for debugging)."""
    return PlainTextResponse(content=_load_yaml_from_store(), media_type="text/plain; charset=utf-8")


@app.get("/rules/audit")
def get_audit(limit: int = 20):
    items = R.lrange(AUDIT_LIST, 0, max(0, limit - 1))
    try:
        return [json.loads(x) for x in items]
    except Exception:
        return items


@app.post("/rules/reload")
def reload_rules(request: Request):
    """Republish current config to Kafka (e.g., after consumer restarts)."""
    cfg = _load_rules()
    _ = _save_rules(cfg, author=request.headers.get("x-user", "reload"))
    RULE_UPDATES_TOTAL.inc()  # count as full republish
    return {"ok": True, "version": cfg.version, "republished": True}


@app.post("/rules")
async def set_rules(request: Request):
    """
    Replace the entire rules object.
    Accepts JSON (application/json) or YAML (text/plain).
    """
    raw = await request.body()
    text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)

    # Try JSON then YAML
    try:
        payload = json.loads(text)
    except Exception:
        try:
            payload = yaml.safe_load(text)
        except Exception as e:
            raise HTTPException(400, f"invalid rules payload (neither JSON nor YAML): {e}")

    if not isinstance(payload, dict):
        raise HTTPException(400, "rules payload must be an object/mapping")

    try:
        cfg = RulesConfig(**payload)
        ver, _ = _save_rules(cfg, author=request.headers.get("x-user", request.client.host if request.client else "unknown"))
        RULE_UPDATES_TOTAL.inc()
        return {"ok": True, "version": ver}
    except Exception as e:
        raise HTTPException(400, f"invalid rules payload: {e}")


@app.patch("/rules")
async def patch_rules(request: Request):
    """
    Partial update. Example:
      {"cutoffs": {"soft_block": 0.7}, "weights": {"geo_velocity": 0.35}}
    """
    raw = await request.body()
    text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)

    try:
        payload = json.loads(text)
    except Exception:
        try:
            payload = yaml.safe_load(text)
        except Exception as e:
            raise HTTPException(400, f"invalid patch payload (neither JSON nor YAML): {e}")

    if not isinstance(payload, dict):
        raise HTTPException(400, "patch payload must be an object/mapping")

    base = _load_rules().model_dump()
    merged = _merge_dict(base, payload)
    try:
        cfg = RulesConfig(**merged)
        ver, _ = _save_rules(cfg, author=request.headers.get("x-user", request.client.host if request.client else "unknown"))
        RULE_PATCHES_TOTAL.inc()
        return {"ok": True, "version": ver}
    except Exception as e:
        raise HTTPException(400, f"invalid merged rules: {e}")


@app.post("/rules/profile/{name}")
def set_profile(name: str, request: Request):
    """
    Load one of the built-in profiles: demo | strict.
    """
    name = name.lower().strip()
    if name not in {"demo", "strict"}:
        raise HTTPException(400, "unknown profile (use demo | strict)")
    seed_doc = profile_seed(name)
    try:
        cfg = RulesConfig(**seed_doc)
        ver, _ = _save_rules(cfg, author=request.headers.get("x-user", f"profile:{name}"))
        RULE_PROFILE_APPLIED_TOTAL.labels(profile=name).inc()
        return {"ok": True, "version": ver, "profile": name}
    except Exception as e:
        raise HTTPException(400, f"failed to apply profile: {e}")
