#!/usr/bin/env python3
"""
🧠 model_register_alias_auto_runid.py — Auto-register, promote, and alias an MLflow model

New features:
-------------
✅ Automatically fetches the latest MLflow run_id if not provided.
✅ Registers the model artifact, promotes to a stage, and sets aliases (champion/challenger).
✅ Supports model version tags and CLI overrides.

Usage Examples:
---------------
# 1. Fully automatic (latest run)
python tools/model_register_alias_auto_runid.py --model-name fraud_xgb_model --stage Production --alias champion

# 2. Specific run
python tools/model_register_alias_auto_runid.py --run-id 123abc456def789ghi --model-name fraud_xgb_model --stage Staging --alias challenger

# 3. Add tags
python tools/model_register_alias_auto_runid.py --stage Production --alias champion --tag dataset=2025-10 --tag trainer=xgb

Expected Output:
----------------
📦 Fetching latest run from experiment 'Default' ...
🆕 Using run_id: a1b2c3d4e5f6789abc
📂 Source path: mlruns/0/a1b2c3d4e5f6789abc/artifacts/model
✅ Registered model: fraud_xgb_model
✅ Created version: 8
✅ Promoted version 8 to stage: Production
🔗 Set alias 'champion' -> version 8
🎉 Done!
"""

import argparse
import sys
import mlflow
from mlflow.tracking import MlflowClient

def parse_kv_pairs(pairs):
    """Parse --tag key=value into a dict."""
    out = {}
    for p in pairs or []:
        if "=" not in p:
            raise ValueError(f"Invalid tag format '{p}'. Use key=value.")
        k, v = p.split("=", 1)
        out[k.strip()] = v.strip()
    return out

def get_latest_run_id(client, experiment_name="Default"):
    """Return the most recent finished run_id in the given experiment."""
    exp = client.get_experiment_by_name(experiment_name)
    if not exp:
        raise ValueError(f"Experiment '{experiment_name}' not found.")
    runs = client.search_runs(
        experiment_ids=[exp.experiment_id],
        order_by=["attributes.start_time DESC"],
        max_results=1
    )
    if not runs:
        raise ValueError(f"No runs found in experiment '{experiment_name}'.")
    run = runs[0]
    return run.info.run_id, exp.name

def main():
    parser = argparse.ArgumentParser(description="Register, promote, and alias MLflow model.")
    parser.add_argument("--run-id", help="Specific MLflow run_id to register.")
    parser.add_argument("--model-name", default="fraud_xgb_model", help="Registered model name.")
    parser.add_argument("--stage", default="Production", choices=["Staging", "Production"])
    parser.add_argument("--alias", choices=["champion", "challenger"], help="Optional alias to assign.")
    parser.add_argument("--tracking-uri", default="http://mlflow:5000", help="MLflow Tracking URI.")
    parser.add_argument("--experiment-name", default="Default", help="MLflow experiment name to search.")
    parser.add_argument("--tag", action="append", help="Model version tag(s) key=value, repeatable.")
    args = parser.parse_args()

    mlflow.set_tracking_uri(args.tracking_uri)
    client = MlflowClient()

    # 🧠 Auto-fetch latest run_id if not provided
    run_id = args.run_id
    if not run_id:
        print(f"📦 Fetching latest run from experiment '{args.experiment_name}' ...")
        try:
            run_id, exp_name = get_latest_run_id(client, args.experiment_name)
            print(f"🆕 Using latest run_id: {run_id}")
        except Exception as e:
            print(f"❌ Unable to auto-fetch latest run_id: {e}")
            sys.exit(1)

    model_source = f"mlruns/0/{run_id}/artifacts/model"
    print(f"📂 Source path: {model_source}")

    # Create model version
    mv = client.create_model_version(
        name=args.model_name,
        source=model_source,
        run_id=run_id
    )
    print(f"✅ Registered model: {args.model_name}")
    print(f"✅ Created new version: {mv.version}")

    # Promote to stage
    client.transition_model_version_stage(
        name=args.model_name,
        version=mv.version,
        stage=args.stage,
        archive_existing_versions=True
    )
    print(f"✅ Promoted version {mv.version} to stage: {args.stage}")

    # Tags
    tags = parse_kv_pairs(args.tag)
    for k, v in tags.items():
        client.set_model_version_tag(args.model_name, mv.version, k, v)
    if tags:
        print(f"🏷️  Tags set: {tags}")

    # Alias
    if args.alias:
        client.set_registered_model_alias(
            name=args.model_name,
            alias=args.alias,
            version=mv.version
        )
        print(f"🔗 Alias '{args.alias}' -> version {mv.version}")

    print("🎉 Done!")

if __name__ == "__main__":
    main()
