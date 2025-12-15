#!/usr/bin/env python3
"""
🧠 model_register.py — Manual model registration helper for MLflow
-------------------------------------------------------------------
📌 Purpose:
    This script manually registers a trained MLflow model (from a run_id)
    into the MLflow Model Registry and promotes it to a chosen stage 
    (Staging or Production).

✅ Use this when:
    - You trained a model manually (e.g., via training/train_xgb.py) and 
      want to register it later.
    - You want a quick CLI-based model promotion without using the MLflow UI.
    - You are testing new model versions before integrating with Airflow or automation.

🚫 Skip this if:
    - Your training pipeline already auto-registers models.
    - You promote models directly via MLflow UI or Airflow DAGs.

⚙️ Command to run:
    python tools/model_register.py \
        --run-id 123abc456def789ghi \
        --model-name fraud_xgb_model \
        --stage Production

🧾 Expected Output (example):
    ✅ Registered model: fraud_xgb_model
    ✅ Created new version: 5
    ✅ Promoted version 5 to stage: Production

💡 Note:
    - Ensure MLflow Tracking Server (http://localhost:5000 or http://mlflow:5000)
      is running before executing this script.
    - The run_id must correspond to a completed MLflow run containing a logged "model" artifact.
"""

import argparse
import mlflow
from mlflow.tracking import MlflowClient

# -------------------------------
# Parse command-line arguments
# -------------------------------
parser = argparse.ArgumentParser(description="Register a model in MLflow Model Registry.")
parser.add_argument("--run-id", required=True, help="MLflow run_id of the trained model to register.")
parser.add_argument("--model-name", default="fraud_xgb_model", help="Model name in MLflow Registry.")
parser.add_argument("--stage", default="Production", choices=["Staging", "Production"], help="Target stage for the model.")
args = parser.parse_args()

# -------------------------------
# Connect to MLflow Tracking Server
# -------------------------------
mlflow.set_tracking_uri("http://mlflow:5000")  # Adjust to match your MLflow service in Docker Compose
client = MlflowClient()

# -------------------------------
# Build model artifact path
# -------------------------------
model_path = f"mlruns/0/{args.run_id}/artifacts/model"

print(f"📦 Registering model '{args.model_name}' from run {args.run_id} ...")
print(f"📂 Source path: {model_path}")

# -------------------------------
# Create a new model version
# -------------------------------
model_version = client.create_model_version(
    name=args.model_name,
    source=model_path,
    run_id=args.run_id
)

print(f"✅ Registered model: {args.model_name}")
print(f"✅ Created new version: {model_version.version}")

# -------------------------------
# Promote to target stage (optional)
# -------------------------------
client.transition_model_version_stage(
    name=args.model_name,
    version=model_version.version,
    stage=args.stage,
    archive_existing_versions=True
)

print(f"✅ Promoted version {model_version.version} to stage: {args.stage}")
print("🎉 Model registration complete!")
