#!/usr/bin/env python3
"""
Train an XGBoost fraud model using unified training/config.yaml.

✅ Features:
- Loads schema & features from training/config.yaml
- Supports S3 Parquet via pyarrow + s3fs
- Handles both random and time-based train/validation split
- Computes scale_pos_weight automatically if missing
- Logs metrics, confusion matrix, and saves model artifacts

Usage:
  python training/train_xgb.py
"""

import os
import yaml
import json
import pandas as pd
import numpy as np
from sklearn.model_selection import train_test_split
from sklearn.metrics import roc_auc_score, classification_report, confusion_matrix
import xgboost as xgb
from datetime import datetime
from dotenv import load_dotenv

# ---------------------------------------------------------------------
# 1️⃣  Load configuration
# ---------------------------------------------------------------------
load_dotenv()  # allows CONFIG_YAML env var override

def resolve_config_path() -> str:
    # 1. explicit env variable
    env_path = os.getenv("CONFIG_YAML")
    if env_path and os.path.exists(env_path):
        return env_path

    # 2. fallback common locations
    candidates = [
        os.path.join(os.getcwd(), "training", "config.yaml"),
        os.path.join(os.getcwd(), "config.yaml"),
    ]
    for c in candidates:
        if os.path.exists(c):
            return c

    raise FileNotFoundError("❌ Could not locate training/config.yaml. "
                            "Set CONFIG_YAML env var or check repo path.")

CONFIG_PATH = resolve_config_path()
print(f"[train_xgb] 📘 Using config: {CONFIG_PATH}")

with open(CONFIG_PATH, "r", encoding="utf-8") as f:
    cfg = yaml.safe_load(f)

# ---------------------------------------------------------------------
# 2️⃣  Read dataset
# ---------------------------------------------------------------------
data_cfg = cfg.get("data", {})
schema_cfg = cfg.get("schema", {})
split_cfg = cfg.get("split", {})
train_cfg = cfg.get("train", {})
xgb_params = cfg.get("xgb_params", {}).copy()

s3_path = data_cfg["train_parquet"]
label_col = schema_cfg.get("label", "label")
features = schema_cfg.get("features") or cfg.get("features")

print(f"[train_xgb] 📦 Loading Parquet from: {s3_path}")
df = pd.read_parquet(s3_path)  # requires pyarrow + s3fs

missing = set(features + [label_col]) - set(df.columns)
if missing:
    raise ValueError(f"❌ Missing columns in data: {missing}")

# ---------------------------------------------------------------------
# 3️⃣  Split train / validation
# ---------------------------------------------------------------------
timestamp_col = data_cfg.get("timestamp_col", "event_ts")
use_time_split = (split_cfg.get("strategy") == "time" and timestamp_col in df.columns)

if use_time_split and "train_end" in split_cfg:
    print("[train_xgb] 🕒 Using time-based split ...")
    df[timestamp_col] = pd.to_datetime(df[timestamp_col], utc=True, errors="coerce")
    train_mask = df[timestamp_col] <= pd.Timestamp(split_cfg["train_end"], tz="UTC")
    valid_mask = df[timestamp_col] > pd.Timestamp(split_cfg.get("valid_start", split_cfg["train_end"]), tz="UTC")
    df_train, df_valid = df.loc[train_mask], df.loc[valid_mask]
else:
    print("[train_xgb] 🎲 Using random split ...")
    test_size = split_cfg.get("frac", {}).get("valid", 0.15)
    df_train, df_valid = train_test_split(
        df, test_size=test_size, random_state=42, stratify=df[label_col]
    )

X_train = df_train[features]
y_train = df_train[label_col].astype(int)
X_valid = df_valid[features]
y_valid = df_valid[label_col].astype(int)

print(f"[train_xgb] ✅ Train size: {len(X_train)}, Valid size: {len(X_valid)}")

# ---------------------------------------------------------------------
# 4️⃣  Compute scale_pos_weight (if missing)
# ---------------------------------------------------------------------
if "scale_pos_weight" not in xgb_params:
    neg = max((y_train == 0).sum(), 1)
    pos = max((y_train == 1).sum(), 1)
    xgb_params["scale_pos_weight"] = float(neg) / float(pos)
    print(f"[train_xgb] ⚖️ Auto scale_pos_weight={xgb_params['scale_pos_weight']:.2f}")

# ---------------------------------------------------------------------
# 5️⃣  Train model
# ---------------------------------------------------------------------
num_round = train_cfg.get("num_boost_round", cfg.get("num_boost_round", 300))

dtrain = xgb.DMatrix(X_train, label=y_train)
dvalid = xgb.DMatrix(X_valid, label=y_valid)

evals = [(dtrain, "train"), (dvalid, "valid")]

print(f"[train_xgb] 🚀 Starting training ({num_round} rounds)...")
bst = xgb.train(
    xgb_params,
    dtrain,
    num_boost_round=num_round,
    evals=evals,
    early_stopping_rounds=train_cfg.get("early_stopping_rounds", 40),
    verbose_eval=25,
)

# ---------------------------------------------------------------------
# 6️⃣  Evaluate
# ---------------------------------------------------------------------
pred_proba = bst.predict(dvalid, iteration_range=(0, bst.best_iteration + 1))
auc = roc_auc_score(y_valid, pred_proba)
pred_cls = (pred_proba >= train_cfg.get("decision_threshold", 0.5)).astype(int)
report = classification_report(y_valid, pred_cls, digits=4)
tn, fp, fn, tp = confusion_matrix(y_valid, pred_cls, labels=[0, 1]).ravel()

print("\n[train_xgb] 📊 Evaluation Results")
print(f"AUC = {auc:.4f}")
print(report)

# ---------------------------------------------------------------------
# 7️⃣  Save artifacts
# ---------------------------------------------------------------------
os.makedirs("artifacts", exist_ok=True)
model_path = "artifacts/xgb_model.json"
bst.save_model(model_path)

metadata = {
    "train_rows": len(X_train),
    "valid_rows": len(X_valid),
    "features": features,
    "auc": float(auc),
    "best_iteration": int(bst.best_iteration),
    "scale_pos_weight": xgb_params["scale_pos_weight"],
    "timestamp": datetime.utcnow().isoformat(),
    "params": xgb_params,
    "confusion_matrix": {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)},
}

with open("artifacts/metadata.txt", "w", encoding="utf-8") as f:
    for k, v in metadata.items():
        f.write(f"{k}={v}\n")

with open("artifacts/metadata.json", "w", encoding="utf-8") as f:
    json.dump(metadata, f, indent=2)

print(f"[train_xgb] 💾 Saved model → {model_path}")
print("[train_xgb] ✅ Training complete")

