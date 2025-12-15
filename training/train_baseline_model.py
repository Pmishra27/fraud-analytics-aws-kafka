#!/usr/bin/env python3
# training/train_baseline_model.py
"""
Train a baseline binary fraud model on a Parquet dataset, log to MLflow, and
(optionally) register + stage the model.

Examples:
  python3 training/train_baseline_model.py \
    --data data/simulated_training.parquet \
    --experiment fraud_baselines \
    --model-name fraud_xgb_model \
    --register --write-runid /tmp/candidate_run_id.txt \
    --random_state 7 \
    --xgb-max-depth 4 --xgb-n-estimators 600 --xgb-lr 0.03
"""

import os
import argparse
import tempfile
import json
import warnings
from typing import List, Optional

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

from sklearn.model_selection import train_test_split
from sklearn.metrics import (
    roc_auc_score, average_precision_score, accuracy_score, f1_score,
    confusion_matrix, RocCurveDisplay, PrecisionRecallDisplay
)

# Try XGBoost first, fallback to RandomForest
USE_XGB = True
try:
    import xgboost as xgb
except Exception:
    USE_XGB = False
from sklearn.ensemble import RandomForestClassifier

# SHAP optional
try:
    import shap  # noqa
    _shap_available = True
except Exception:
    _shap_available = False

import mlflow
from mlflow.models.signature import infer_signature
from mlflow.tracking import MlflowClient


# -------------------------------------------------------------------
# CLI
# -------------------------------------------------------------------
def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True, help="Parquet path (local or s3://bucket/key)")
    ap.add_argument("--target", default="label", help="Target column (default: label)")
    ap.add_argument("--test-size", type=float, default=0.2)
    ap.add_argument("--random_state", type=int, default=42)

    ap.add_argument("--experiment", default="fraud_baselines", help="MLflow experiment name")
    ap.add_argument("--model-name", default="fraud_xgb_model", help="MLflow Registered Model name")

    ap.add_argument("--register", action="store_true", help="Register the model to MLflow Model Registry")
    ap.add_argument("--stage", default=None,
                    help="If set, transition the new model version to this stage (e.g. Staging, Production)")

    ap.add_argument("--max-shap-display", type=int, default=20)
    ap.add_argument("--mlflow-uri", default=os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000"),
                    help="MLflow tracking URI")

    # Write current run_id for Airflow to consume
    ap.add_argument("--write-runid", default=None,
                    help="Write the MLflow run_id to this path (e.g., /tmp/candidate_run_id.txt)")

    # --------- XGBoost hyperparams (so you can vary candidates without code edits)
    ap.add_argument("--xgb-n-estimators", type=int, default=400)
    ap.add_argument("--xgb-max-depth", type=int, default=6)
    ap.add_argument("--xgb-lr", type=float, default=0.05)
    ap.add_argument("--xgb-subsample", type=float, default=0.9)
    ap.add_argument("--xgb-colsample", type=float, default=0.9)
    ap.add_argument("--xgb-reg-lambda", type=float, default=1.0)
    ap.add_argument("--xgb-tree-method", default="hist")
    ap.add_argument("--xgb-n-jobs", type=int, default=0)

    # --------- RandomForest (fallback) hyperparams
    ap.add_argument("--rf-n-estimators", type=int, default=300)
    ap.add_argument("--rf-max-depth", type=int, default=None)
    ap.add_argument("--rf-class-weight", default="balanced_subsample")
    ap.add_argument("--rf-n-jobs", type=int, default=0)

    return ap.parse_args()


# -------------------------------------------------------------------
# Helpers
# -------------------------------------------------------------------
def load_parquet(path: str) -> pd.DataFrame:
    return pd.read_parquet(path)


def choose_features(df: pd.DataFrame, target: str) -> List[str]:
    """Pick all numeric columns except the target (and timestamp)."""
    exclude = {target, "event_ts"}
    numeric_cols = df.select_dtypes(include=["number", "float", "int"]).columns
    feats = [c for c in numeric_cols if c not in exclude]
    if not feats:
        raise ValueError("No numeric features found.")
    return feats


def train_xgb(X_train, y_train, X_val, y_val, args):
    """Train XGBoost (no early_stopping to keep compatibility across builds)."""
    model = xgb.XGBClassifier(
        n_estimators=args.xgb_n_estimators,
        max_depth=args.xgb_max_depth,
        learning_rate=args.xgb_lr,
        subsample=args.xgb_subsample,
        colsample_bytree=args.xgb_colsample,
        reg_lambda=args.xgb_reg_lambda,
        eval_metric="logloss",
        tree_method=args.xgb_tree_method,
        random_state=args.random_state,   # <-- use CLI seed (fixes identical runs)
        n_jobs=args.xgb_n_jobs,
    )
    model.fit(X_train, y_train, eval_set=[(X_val, y_val)], verbose=False)
    return model


def train_rf(X_train, y_train, args):
    model = RandomForestClassifier(
        n_estimators=args.rf_n_estimators,
        max_depth=args.rf_max_depth,
        n_jobs=args.rf_n_jobs,
        random_state=args.random_state,   # <-- use CLI seed
        class_weight=args.rf_class_weight,
    )
    model.fit(X_train, y_train)
    return model


def _safe_metric_key(prefix: str, name: str, threshold: float) -> str:
    thr = str(threshold).replace(".", "_")
    return f"{prefix}_{name}_at_{thr}"


def evaluate_and_log(y_true, y_prob, threshold=0.5, prefix="val"):
    """
    Logs:
      val_roc_auc, val_pr_auc, val_accuracy_at_0_5, val_f1_at_0_5, tn/fp/fn/tp_at_0_5
    """
    y_pred = (y_prob >= threshold).astype(int)
    metrics = {
        f"{prefix}_roc_auc": float(roc_auc_score(y_true, y_prob)),
        f"{prefix}_pr_auc": float(average_precision_score(y_true, y_prob)),
        _safe_metric_key(prefix, "accuracy", threshold): float(accuracy_score(y_true, y_pred)),
        _safe_metric_key(prefix, "f1", threshold): float(f1_score(y_true, y_pred)),
    }

    # Confusion matrix (robust to single-class edge cases)
    try:
        tn, fp, fn, tp = confusion_matrix(y_true, y_pred, labels=[0, 1]).ravel()
    except ValueError:
        cm = confusion_matrix(y_true, y_pred, labels=[0, 1])
        if cm.shape == (2, 2):
            tn, fp, fn, tp = cm.ravel()
        else:
            tn = fp = fn = tp = 0

    metrics.update({
        _safe_metric_key(prefix, "tn", threshold): int(tn),
        _safe_metric_key(prefix, "fp", threshold): int(fp),
        _safe_metric_key(prefix, "fn", threshold): int(fn),
        _safe_metric_key(prefix, "tp", threshold): int(tp),
    })

    mlflow.log_metrics(metrics)

    # Curves → artifacts
    fig_roc, ax1 = plt.subplots()
    RocCurveDisplay.from_predictions(y_true, y_prob, ax=ax1)
    ax1.set_title("ROC curve")
    tmp = tempfile.NamedTemporaryFile(suffix=".png", delete=False)
    fig_roc.savefig(tmp.name, bbox_inches="tight")
    plt.close(fig_roc)
    mlflow.log_artifact(tmp.name, artifact_path="plots")

    fig_pr, ax2 = plt.subplots()
    PrecisionRecallDisplay.from_predictions(y_true, y_prob, ax=ax2)
    ax2.set_title("PR curve")
    tmp2 = tempfile.NamedTemporaryFile(suffix=".png", delete=False)
    fig_pr.savefig(tmp2.name, bbox_inches="tight")
    plt.close(fig_pr)
    mlflow.log_artifact(tmp2.name, artifact_path="plots")

    return metrics


def log_shap(model, X_sample: pd.DataFrame, max_display=20):
    """Logs SHAP plots if available (XGBoost/sklearn tree models)."""
    if not _shap_available:
        warnings.warn("SHAP not available; skipping.")
        return
    try:
        explainer = shap.TreeExplainer(model)
        shap_values = explainer.shap_values(X_sample)
        shap_arr = shap_values[1] if isinstance(shap_values, list) and len(shap_values) > 1 else shap_values

        # Bar
        plt.figure()
        shap.summary_plot(shap_arr, X_sample, plot_type="bar", show=False, max_display=max_display)
        tmp = tempfile.NamedTemporaryFile(suffix=".png", delete=False)
        plt.title("SHAP feature importance (bar)")
        plt.tight_layout(); plt.savefig(tmp.name, bbox_inches="tight"); plt.close()
        mlflow.log_artifact(tmp.name, artifact_path="shap")

        # Beeswarm
        plt.figure()
        shap.summary_plot(shap_arr, X_sample, show=False, max_display=max_display)
        tmp2 = tempfile.NamedTemporaryFile(suffix=".png", delete=False)
        plt.title("SHAP summary")
        plt.tight_layout(); plt.savefig(tmp2.name, bbox_inches="tight"); plt.close()
        mlflow.log_artifact(tmp2.name, artifact_path="shap")
    except Exception as e:
        warnings.warn(f"SHAP logging failed: {e}")


# -------------------------------------------------------------------
# Main
# -------------------------------------------------------------------
def main():
    args = parse_args()

    # MLflow setup
    mlflow.set_tracking_uri(args.mlflow_uri)
    mlflow.set_experiment(args.experiment)

    # Load & prepare data
    df = load_parquet(args.data)
    if args.target not in df.columns:
        raise KeyError(f"Target column '{args.target}' not in dataset. Columns={list(df.columns)}")

    features = choose_features(df, args.target)
    X = df[features].astype(float).fillna(0.0)
    y = df[args.target].astype(int)

    # Train / Val split
    X_train, X_val, y_train, y_val = train_test_split(
        X, y, test_size=args.test_size, random_state=args.random_state, stratify=y
    )

    with mlflow.start_run() as run:
        # Params
        mlflow.log_params({
            "data_path": args.data,
            "n_rows": len(df),
            "n_features": len(features),
            "features": json.dumps(features),
            "use_xgboost": USE_XGB,
            "test_size": args.test_size,
            "random_state": args.random_state,
        })

        # Train
        if USE_XGB:
            model = train_xgb(X_train, y_train, X_val, y_val, args)
            def predict_proba(X_):  # uniform interface
                return model.predict_proba(X_)
            mlflow.log_params({
                "xgb_n_estimators": args.xgb_n_estimators,
                "xgb_max_depth": args.xgb_max_depth,
                "xgb_lr": args.xgb_lr,
                "xgb_subsample": args.xgb_subsample,
                "xgb_colsample": args.xgb_colsample,
                "xgb_reg_lambda": args.xgb_reg_lambda,
                "xgb_tree_method": args.xgb_tree_method,
                "xgb_n_jobs": args.xgb_n_jobs,
            })
        else:
            model = train_rf(X_train, y_train, args)
            def predict_proba(X_):
                return model.predict_proba(X_)
            mlflow.log_params({
                "rf_n_estimators": args.rf_n_estimators,
                "rf_max_depth": args.rf_max_depth if args.rf_max_depth is not None else "None",
                "rf_class_weight": args.rf_class_weight,
                "rf_n_jobs": args.rf_n_jobs,
            })

        # Evaluate
        val_prob = predict_proba(X_val)[:, 1]
        evaluate_and_log(y_val, val_prob, prefix="val")

        # SHAP (sample to keep runtime small)
        X_s = X_val.sample(min(2000, len(X_val)), random_state=args.random_state)
        log_shap(model, X_s, max_display=args.max_shap_display)

        # Log model
        signature = infer_signature(X_val.iloc[:100], val_prob[:100])
        input_example = X_val.iloc[:5]

        if USE_XGB:
            mlflow.xgboost.log_model(
                xgb_model=model,
                artifact_path="model",
                signature=signature,
                input_example=input_example,
                registered_model_name=(args.model_name if args.register else None),
            )
        else:
            mlflow.sklearn.log_model(
                sk_model=model,
                artifact_path="model",
                signature=signature,
                input_example=input_example,
                registered_model_name=(args.model_name if args.register else None),
            )

        # Optionally transition stage
        if args.register and args.stage:
            client = MlflowClient()
            versions = client.search_model_versions(f"name='{args.model_name}'")
            my_ver: Optional[str] = None
            for v in versions:
                if v.run_id == run.info.run_id:
                    my_ver = v.version
                    break
            if my_ver is not None:
                client.transition_model_version_stage(
                    name=args.model_name,
                    version=my_ver,
                    stage=args.stage,
                    archive_existing_versions=(args.stage.lower() == "production"),
                )
                mlflow.set_tag("promoted_to", args.stage)
                print(f"[mlflow] Model version {my_ver} → {args.stage}")
            else:
                print("[mlflow] Could not find model version for this run to transition.")

        # Write run_id if requested
        if args.write_runid:
            out_path = args.write_runid
            os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
            with open(out_path, "w") as f:
                f.write(run.info.run_id)

        print("[done] run_id:", run.info.run_id)


if __name__ == "__main__":
    main()
