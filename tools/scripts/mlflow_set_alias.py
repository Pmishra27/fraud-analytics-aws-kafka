# scripts/mlflow_set_alias.py
import mlflow, os
mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI","http://mlflow:5000"))
client = mlflow.MlflowClient()

model_name = "fraud_xgb_model"
# get the latest Production version (or pick the best run id)
mv = [v for v in client.search_model_versions(f"name='{model_name}'") if v.current_stage=="Production"]
assert mv, "No production model yet"
version = mv[0].version

# set alias "champion" -> version
client.set_registered_model_alias(model_name, "champion", version)
print(f"Set alias champion -> {model_name} v{version}")
