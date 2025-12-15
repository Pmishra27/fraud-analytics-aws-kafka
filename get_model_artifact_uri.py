import mlflow
from mlflow.tracking import MlflowClient

# Set tracking server (local or remote)
mlflow.set_tracking_uri("http://localhost:5000")

# Define registered model name and stage
model_name = "fraud_xgb_model"
stage = "Production"

# Create MLflow client
client = MlflowClient()

# Fetch the latest model version in specified stage
latest_version = client.get_latest_versions(model_name, stages=[stage])[0]

# Get run ID linked to the model version
run_id = latest_version.run_id

# Get full run info
run_info = client.get_run(run_id)

# Extract artifact URI
artifact_uri = run_info.info.artifact_uri

# Display results
print("MODEL NAME:", model_name)
print("STAGE:", stage)
print("RUN ID:", run_id)
print("ARTIFACT URI:", artifact_uri)
