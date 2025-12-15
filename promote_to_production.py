import mlflow
from mlflow.tracking import MlflowClient
import os

# --- 👇 Ensure Tracking URI is set ---
mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000"))

client = MlflowClient()

client.transition_model_version_stage(
    name="fraud_xgb_model",
    version=1,
    stage="Production",
    archive_existing_versions=True
)

print("Model promoted to Production.")

