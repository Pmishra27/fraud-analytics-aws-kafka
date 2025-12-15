# prediction/predict.py
import os
import argparse
import yaml
import pandas as pd
import numpy as np
import mlflow
import mlflow.pyfunc

def is_s3(path: str) -> bool:
    return path.lower().startswith("s3://")

def load_yaml(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

def read_table(path: str) -> pd.DataFrame:
    print(f"[info] Loading input data: {path}")
    storage_options = {"anon": False} if is_s3(path) else None
    if path.lower().endswith(".csv"):
        return pd.read_csv(path, storage_options=storage_options)
    return pd.read_parquet(path, storage_options=storage_options)

def fetch_threshold_from_run(model_uri: str, default: float = 0.5) -> float:
    """
    Resolve the underlying run_id behind a registered model version and
    fetch the 'best_f1_threshold' metric if present; else default.
    """
    # Resolve to a model version and underlying run
    client = mlflow.tracking.MlflowClient()
    # Parse URIs like models:/name/1 or models:/name/Production
    if not model_uri.startswith("models:/"):
        # allow passing a raw run uri, in which case metrics query is not possible here
        print("[warn] Non-registered model URI provided. Falling back to default threshold.")
        return default

    parts = model_uri.split("/", 2)
    if len(parts) < 3:
        print("[warn] Could not parse model URI; fallback to default threshold.")
        return default
    name, ver_or_stage = parts[1], parts[2]

    # If `ver_or_stage` is numeric, get that version; otherwise treat as stage
    model_version = None
    if ver_or_stage.isdigit():
        model_version = client.get_model_version(name=name, version=ver_or_stage)
    else:
        mv_latest = client.get_latest_versions(name=name, stages=[ver_or_stage])
        if not mv_latest:
            print(f"[warn] No latest version for stage '{ver_or_stage}'. Using default threshold.")
            return default
        model_version = mv_latest[0]

    run_id = model_version.run_id
    if not run_id:
        print("[warn] No run_id on model version; using default threshold.")
        return default

    # Pull the run's metrics
    run = client.get_run(run_id)
    metrics = run.data.metrics or {}
    thr = metrics.get("best_f1_threshold")
    if thr is None:
        print("[warn] Metric 'best_f1_threshold' not found; using default threshold.")
        return default
    try:
        return float(thr)
    except Exception:
        print("[warn] Could not parse stored threshold; using default.")
        return default

def main():
    ap = argparse.ArgumentParser(description="Score CSV/Parquet with a registered MLflow model")
    ap.add_argument("--model-uri", required=True,
                    help="MLflow model URI, e.g. models:/fraud_xgb_prod/1 or models:/fraud_xgb_prod/Production")
    ap.add_argument("--config", required=True,
                    help="Path to YAML config with the 'features' list (e.g., training/configs/dev.yaml)")
    ap.add_argument("--input", required=True, help="Input CSV/Parquet path (local or s3://...)")
    ap.add_argument("--output", default=None, help="Optional output CSV path; prints head() if omitted")
    ap.add_argument("--threshold", type=float, default=None,
                    help="Override classification threshold (default: use MLflow run metric best_f1_threshold, else 0.5)")
    args = ap.parse_args()

    cfg = load_yaml(args.config)
    features = cfg["features"]

    # Load input and select features
    df = read_table(args.input)
    missing = [c for c in features if c not in df.columns]
    if missing:
        raise ValueError(f"Input data missing required feature columns: {missing}")
    X = df[features].copy()

    # Load model as a PyFunc; accepts DataFrame directly
    print(f"[info] Loading MLflow model: {args.model_uri}")
    model = mlflow.pyfunc.load_model(args.model_uri)

    # Predict probabilities (binary classifier → 1D probs)
    # pyfunc can return ndarray/Series depending on flavor; normalize to 1D np.array
    proba = model.predict(X)
    if isinstance(proba, (pd.DataFrame, pd.Series)):
        proba = proba.values
    proba = np.array(proba).reshape(-1)

    # Determine threshold
    if args.threshold is not None:
        threshold = float(args.threshold)
        print(f"[info] Using threshold from --threshold: {threshold:.6f}")
    else:
        threshold = fetch_threshold_from_run(args.model_uri, default=0.5)
        print(f"[info] Using threshold from run metrics (fallback 0.5): {threshold:.6f}")

    preds = (proba >= threshold).astype(int)

    # Compose output
    out = df.copy()
    out["fraud_proba"] = proba
    out["fraud_pred"] = preds

    # Basic summary
    pos_rate = float(out["fraud_pred"].mean())
    print(f"[info] Scored {len(out):,} rows. Positive rate = {pos_rate:.3f} at threshold {threshold:.3f}")

    if args.output:
        # local or s3 CSV write
        storage_options = {"anon": False} if is_s3(args.output) else None
        # Ensure CSV suffix
        if not args.output.lower().endswith(".csv"):
            args.output = args.output + ".csv"
        out.to_csv(args.output, index=False, storage_options=storage_options)
        print(f"[info] Wrote scores → {args.output}")
    else:
        print(out.head(10))

if __name__ == "__main__":
    main()
