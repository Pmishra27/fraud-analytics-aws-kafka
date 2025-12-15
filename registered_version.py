# register_version.py
from mlflow.tracking import MlflowClient

client = MlflowClient()

experiment_id = "0"  # Default experiment
runs = client.search_runs(experiment_ids=[experiment_id], order_by=["start_time DESC"])

latest_run = runs[0]  # Most recent run
run_id = latest_run.info.run_id
print("📌 Latest run_id:", run_id)

model_name = "fraud_xgb_prod"
model_path = f"mlruns/{experiment_id}/{run_id}/artifacts/model"

# Register the model version
version = client.create_model_version(
    name=model_name,
    source=model_path,
    run_id=run_id
)
print(f"✅ Model version {version.version} registered successfully.")

# Promote to Production
client.transition_model_version_stage(
    name=model_name,
    version=version.version,
    stage="Production",
    archive_existing_versions=True
)
print(f"🚀 Model version {version.version} promoted to Production.")
