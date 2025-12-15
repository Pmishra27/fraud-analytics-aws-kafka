#!/usr/bin/env python3
"""
🧠 model_register.py — Register, promote, and alias an MLflow model

What it does
------------
1) Registers a trained model (by --run-id) into MLflow Model Registry.
2) Promotes that version to a target stage (Staging or Production).
3) (Optional) Assigns an alias (e.g., 'champion' or 'challenger') to that version.
   - Aliases are global pointers to a single version and are easy to consume:
       models:/<model-name>@champion

When to use
-----------
- You trained a model and want a quick CLI to register + promote it.
- You want to keep your inference server stable by targeting aliases
  (e.g., MODEL_URI="models:/fraud_xgb_model@champion").

Command examples
---------------
# Register + promote to Production (no alias)
python tools/model_register_alias.py \
  --run-id a1b2c3d4e5f6789abc \
  --model-name fraud_xgb_model \
  --stage Production

# Register + promote to Staging and set alias=challenger
python tools/model_register_alias.py \
  --run-id a1b2c3d4e5f6789abc \
  --model-name fraud_xgb_model \
  --stage Staging \
  --alias challenger

# Register + Production + alias=champion + add tags
python tools/model_register_alias.py \
  --run-id a1b2c3d4e5f6789abc \
  --model-name fraud_xgb_model \
  --stage Production \
  --alias champion \
  --tag git_sha=9f2c1d3 \
  --tag dataset=2025-10-01 \
  --tag trainer=xgboost-baseline

Expected output (sample)
------------------------
📦 Registering model 'fraud_xgb_model' from run a1b2c3... ...
📂 Source path: mlruns/0/a1b2c3.../artifacts/model
✅ Registered model: fraud_xgb_model
✅ Created new version: 7
✅ Promoted version 7 to stage: Production
🏷️  Set tags on version 7: ['git_sha=9f2c1d3', 'dataset=2025-10-01', 'trainer=xgboost-baseline']
🔗 Set alias 'champion' -> version 7
🎉 Done!
"""

import argparse
import sys
import mlflow
from mlflow.tracking import MlflowClient

def parse_kv_pairs(pairs):
    """Parse --tag key=value (multiple) into dict."""
    out = {}
    for p in pairs or []:
        if "=" not in p:
            raise ValueError(f"Invalid tag format '{p}'. Use key=value.")
        k, v = p.split("=", 1)
        out[k.strip()] = v.strip()
    return out

def main():
    # -------------------------------
    # CLI args
    # -------------------------------
    parser = argparse.ArgumentParser(
        description="Register, promote, and alias an MLflow model version."
    )
    parser.add_argument("--run-id", required=True, help="MLflow run_id containing the logged 'model' artifact.")
    parser.add_argument("--model-name", default="fraud_xgb_model", help="MLflow registered model name.")
    parser.add_argument("--stage", default="Production", choices=["Staging", "Production"], help="Target stage.")
    parser.add_argument("--alias", choices=["champion", "challenger"], help="Optional alias to assign to this version.")
    parser.add_argument("--tracking-uri", default="http://mlflow:5000", help="MLflow Tracking URI.")
    parser.add_argument("--source", help="Optional explicit artifact path (overrides default mlruns/0/<run>/artifacts/model).")
    parser.add_argument("--tag", action="append", help="Add model version tag(s) as key=value. Can be repeated.")
    args = parser.parse_args()

    # -------------------------------
    # MLflow client
    # -------------------------------
    mlflow.set_tracking_uri(args.tracking_uri)
    client = MlflowClient()

    # Compute source path if not provided
    model_source = args.source or f"mlruns/0/{args.run_id}/artifacts/model"

    print(f"📦 Registering model '{args.model_name}' from run {args.run_id} ...")
    print(f"📂 Source path: {model_source}")

    # -------------------------------
    # Create new model version
    # -------------------------------
    try:
        mv = client.create_model_version(
            name=args.model_name,
            source=model_source,
            run_id=args.run_id
        )
    except Exception as e:
        print(f"❌ Failed to create model version: {e}", file=sys.stderr)
        sys.exit(1)

    print(f"✅ Registered model: {args.model_name}")
    print(f"✅ Created new version: {mv.version}")

    # -------------------------------
    # Transition stage
    # -------------------------------
    try:
        client.transition_model_version_stage(
            name=args.model_name,
            version=mv.version,
            stage=args.stage,
            archive_existing_versions=True
        )
        print(f"✅ Promoted version {mv.version} to stage: {args.stage}")
    except Exception as e:
        print(f"❌ Failed to promote version {mv.version} to {args.stage}: {e}", file=sys.stderr)
        sys.exit(1)

    # -------------------------------
    # Optional: set version tags
    # -------------------------------
    tags = parse_kv_pairs(args.tag)
    if tags:
        try:
            for k, v in tags.items():
                client.set_model_version_tag(args.model_name, mv.version, k, v)
            print(f"🏷️  Set tags on version {mv.version}: {[f'{k}={v}' for k,v in tags.items()]}")
        except Exception as e:
            print(f"⚠️ Failed to set tags: {e}", file=sys.stderr)

    # -------------------------------
    # Optional: set alias (champion/challenger)
    #   - This overwrites the alias to point to the NEW version.
    # -------------------------------
    if args.alias:
        try:
            client.set_registered_model_alias(
                name=args.model_name,
                alias=args.alias,
                version=mv.version
            )
            print(f"🔗 Set alias '{args.alias}' -> version {mv.version}")
        except Exception as e:
            print(f"❌ Failed to set alias '{args.alias}': {e}", file=sys.stderr)
            sys.exit(1)

    print("🎉 Done!")

if __name__ == "__main__":
    main()
