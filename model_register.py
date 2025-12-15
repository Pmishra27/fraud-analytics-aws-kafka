import mlflow
from mlflow.tracking import MlflowClient

# Set MLflow tracking URI (replace with actual if needed)
mlflow.set_tracking_uri("http://127.0.0.1:5000")

# Initialize MLflow client
client = MlflowClient()

# Define model details
model_name = "fraud_xgb_prod"
run_id = "<your_run_id>"  # 👈 REPLACE THIS with the actual run ID
model_path = f"mlruns/0/{run_id}/artifacts/model"

# Register the model version
model_version = client.create_model_version(
    name=model_name,
    source=model_path,
    run_id=run_id
)
print(f"✅ Registered version: {model_version.version}")

# Promote to Production
client.transition_model_version_stage(
    name=model_name,
    version=model_version.version,
    stage="Production",
    archive_existing_versions=True
)
print(f"✅ Promoted version {model_version.version} to Production")
