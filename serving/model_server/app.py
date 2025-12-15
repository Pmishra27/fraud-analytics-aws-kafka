#!/usr/bin/env python3
# serving/model_server/app.py
import os
import time
import typing as T

import numpy as np
import pandas as pd
from fastapi import FastAPI, HTTPException, Body
from pydantic import BaseModel

import mlflow
from mlflow.tracking import MlflowClient
from mlflow.exceptions import MlflowException

# --------------------------------------------------------------------------------------
# Env / Config
# --------------------------------------------------------------------------------------
# TIP: If you want champion alias for live scoring, set MODEL_URI=models:/fraud_xgb_model@champion
MODEL_URI = os.getenv("MODEL_URI", "models:/fraud_xgb_model/Production")
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
FEATURE_LIST = os.getenv("FEATURE_LIST", "")
THRESHOLD = float(os.getenv("THRESHOLD", "0.5"))
RELOAD_TOKEN = os.getenv("RELOAD_TOKEN", "")

# For A/B scoring
MODEL_NAME = os.getenv("MODEL_NAME", "fraud_xgb_model")
ALIAS_CHAMPION = os.getenv("ALIAS_CHAMPION", "champion")
ALIAS_CHALLENGER = os.getenv("ALIAS_CHALLENGER", "challenger")

mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)

# --------------------------------------------------------------------------------------
# App / Globals
# --------------------------------------------------------------------------------------
app = FastAPI(title="fraud-model-server", version="0.1.0")

# Champion path
_model = None
_predict_fn: T.Callable[[pd.DataFrame], np.ndarray] | None = None

_feature_list: list[str] = [c.strip() for c in FEATURE_LIST.split(",") if c.strip()]

# MLflow client + alias caches
_client = MlflowClient(tracking_uri=MLFLOW_TRACKING_URI)
_alias_model_cache: dict[str, T.Any] = {}     # alias -> loaded model
_alias_pred_fn_cache: dict[str, T.Callable] = {}  # alias -> predict_proba-like fn


# --------------------------------------------------------------------------------------
# Load champion (MODEL_URI)
# --------------------------------------------------------------------------------------
def _load_model():
    """Load the primary model from MODEL_URI. Prefer native xgboost (predict_proba)."""
    global _model, _predict_fn
    _model = None
    _predict_fn = None

    # Try native XGBoost flavor first
    try:
        import mlflow.xgboost
        xgb_model = mlflow.xgboost.load_model(MODEL_URI)
        if hasattr(xgb_model, "predict_proba"):
            _model = xgb_model
            _predict_fn = lambda df: xgb_model.predict_proba(df)[:, 1]  # type: ignore
            # also clear A/B caches
            _alias_model_cache.clear()
            _alias_pred_fn_cache.clear()
            return
    except Exception:
        pass

    # Fallback: generic pyfunc
    import mlflow.pyfunc
    pf = mlflow.pyfunc.load_model(MODEL_URI)
    _model = pf

    def _pyfunc_prob(df: pd.DataFrame) -> np.ndarray:
        out = pf.predict(df)
        arr = np.asarray(out)
        if arr.ndim == 2 and arr.shape[1] == 2:
            return arr[:, 1]         # probability of positive class
        if arr.ndim == 1:
            return arr               # already probabilities
        return (arr.ravel() > THRESHOLD).astype(float)  # last resort

    _predict_fn = _pyfunc_prob
    _alias_model_cache.clear()
    _alias_pred_fn_cache.clear()


@app.on_event("startup")
def _startup():
    _load_model()


# --------------------------------------------------------------------------------------
# Schemas
# --------------------------------------------------------------------------------------
class ScoreRequest(BaseModel):
    records: list[dict]


class ScoreResponse(BaseModel):
    scores: list[float]
    decisions: list[str]
    used_features: list[str]
    threshold: float


# --------------------------------------------------------------------------------------
# Utilities
# --------------------------------------------------------------------------------------
def _to_dataframe(records: list[dict]) -> pd.DataFrame:
    df = pd.DataFrame.from_records(records)
    # Coerce to numeric where possible
    for c in df.columns:
        if not np.issubdtype(df[c].dtype, np.number):
            df[c] = pd.to_numeric(df[c], errors="coerce")
    # Enforce feature order / presence
    if _feature_list:
        for c in _feature_list:
            if c not in df.columns:
                df[c] = 0.0
        df = df[_feature_list]
    return df.fillna(0.0).astype(float)


# --------------------------------------------------------------------------------------
# Health
# --------------------------------------------------------------------------------------
@app.get("/healthz")
def healthz():
    return {
        "status": "ok",
        "model_uri": MODEL_URI,
        "tracking_uri": MLFLOW_TRACKING_URI,
        "features": _feature_list or "(inferred from payload)",
        "threshold": THRESHOLD,
        "aliases": {"champion": ALIAS_CHAMPION, "challenger": ALIAS_CHALLENGER},
        "model_name": MODEL_NAME,
    }


# --------------------------------------------------------------------------------------
# Champion scoring (production decisions use this)
# --------------------------------------------------------------------------------------
@app.post("/v1/score", response_model=ScoreResponse)
def score(req: ScoreRequest):
    if _predict_fn is None:
        raise HTTPException(503, "Model not loaded")
    df = _to_dataframe(req.records)
    probs = _predict_fn(df)
    probs = np.clip(probs.astype(float), 0.0, 1.0)
    decisions = ["ALERT" if p >= THRESHOLD else "OK" for p in probs]
    return {
        "scores": [float(x) for x in probs],
        "decisions": decisions,
        "used_features": list(df.columns),
        "threshold": THRESHOLD,
    }


# --------------------------------------------------------------------------------------
# Reload champion (and clear alias caches)
# --------------------------------------------------------------------------------------
@app.post("/v1/reload")
def reload(payload: dict = Body(default={})):
    token = payload.get("token", "")
    if RELOAD_TOKEN and token != RELOAD_TOKEN:
        raise HTTPException(403, "Forbidden")
    _load_model()
    return {"status": "reloaded", "model_uri": MODEL_URI}


# --------------------------------------------------------------------------------------
# A/B helpers (alias-based scoring with probabilities)
# --------------------------------------------------------------------------------------
def _get_alias_predict_fn(alias: str) -> T.Callable[[pd.DataFrame], np.ndarray]:
    """Return a predict_proba-like function for the given alias."""
    if alias in _alias_pred_fn_cache:
        return _alias_pred_fn_cache[alias]

    # Try native xgboost flavor first
    try:
        import mlflow.xgboost
        m = mlflow.xgboost.load_model(f"models:/{MODEL_NAME}@{alias}")
        if hasattr(m, "predict_proba"):
            fn = lambda df: m.predict_proba(df)[:, 1]  # type: ignore
            _alias_model_cache[alias] = m
            _alias_pred_fn_cache[alias] = fn
            return fn
    except Exception:
        pass

    # Fallback: pyfunc with probability adapter
    import mlflow.pyfunc
    pf = mlflow.pyfunc.load_model(f"models:/{MODEL_NAME}@{alias}")

    def prob(df: pd.DataFrame) -> np.ndarray:
        out = pf.predict(df)
        arr = np.asarray(out)
        if arr.ndim == 2 and arr.shape[1] == 2:
            return arr[:, 1]
        if arr.ndim == 1:
            return arr
        return (arr.ravel() > THRESHOLD).astype(float)

    _alias_model_cache[alias] = pf
    _alias_pred_fn_cache[alias] = prob
    return prob


def _score_alias(records: list[dict], alias: str):
    df = _to_dataframe(records)
    pred_fn = _get_alias_predict_fn(alias)
    probs = pred_fn(df)
    probs = np.clip(probs.astype(float), 0.0, 1.0)
    mv = _client.get_model_version_by_alias(MODEL_NAME, alias)
    return [float(x) for x in probs], str(mv.version), mv.run_id


# --------------------------------------------------------------------------------------
# A/B endpoint
# --------------------------------------------------------------------------------------
@app.post("/v1/score_ab")
def score_ab(req: ScoreRequest):
    champ_scores, champ_ver, champ_run = _score_alias(req.records, ALIAS_CHAMPION)
    try:
        chall_scores, chall_ver, chall_run = _score_alias(req.records, ALIAS_CHALLENGER)
    except MlflowException:
        chall_scores, chall_ver, chall_run = None, None, None

    return {
        "champion": {
            "alias": ALIAS_CHAMPION,
            "version": champ_ver,
            "run_id": champ_run,
            "scores": champ_scores,
        },
        "challenger": {
            "alias": ALIAS_CHALLENGER,
            "version": chall_ver,
            "run_id": chall_run,
            "scores": chall_scores,
        },
        "n_records": len(req.records),
    }
