# serving/model_server/app/score_ab.py
from fastapi import APIRouter
from pydantic import BaseModel
from typing import List, Dict, Any
import os
import pandas as pd
import mlflow
from mlflow.tracking import MlflowClient
from mlflow.exceptions import MlflowException

router = APIRouter()

# Inside Docker, talk to the mlflow service name
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MODEL_NAME = os.getenv("MODEL_NAME", "fraud_xgb_model")
ALIAS_CHAMP = os.getenv("ALIAS_CHAMPION", "champion")
ALIAS_CHALL = os.getenv("ALIAS_CHALLENGER", "challenger")

mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
_client = MlflowClient(tracking_uri=MLFLOW_TRACKING_URI)
_cache = {}  # alias -> loaded pyfunc model

class Batch(BaseModel):
    records: List[Dict[str, Any]]

def _load(alias: str):
    if alias in _cache:
        return _cache[alias]
    m = mlflow.pyfunc.load_model(f"models:/{MODEL_NAME}@{alias}")
    _cache[alias] = m
    return m

def _score(alias: str, records: List[Dict[str, Any]]):
    m = _load(alias)
    df = pd.DataFrame(records)
    preds = m.predict(df)
    # normalize to list[float]
    scores = [float(p) for p in (preds.tolist() if hasattr(preds, "tolist") else preds)]
    mv = _client.get_model_version_by_alias(MODEL_NAME, alias)
    return scores, str(mv.version), mv.run_id

@router.post("/v1/score_ab")
def score_ab(batch: Batch):
    champ_scores, champ_ver, champ_run = _score(ALIAS_CHAMP, batch.records)
    try:
        chall_scores, chall_ver, chall_run = _score(ALIAS_CHALL, batch.records)
    except MlflowException:
        chall_scores, chall_ver, chall_run = None, None, None
    return {
        "champion":  {"alias": ALIAS_CHAMP,  "version": champ_ver,  "run_id": champ_run,  "scores": champ_scores},
        "challenger":{"alias": ALIAS_CHALL, "version": chall_ver, "run_id": chall_run, "scores": chall_scores},
        "n_records": len(batch.records)
    }
