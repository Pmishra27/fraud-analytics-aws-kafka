#training/mlflow_set_alias.py
# #!/usr/bin/env python3
import os
import sys
from mlflow.tracking import MlflowClient

# Use localhost unless overridden
TRACKING = os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000")
MODEL_NAME = os.getenv("MODEL_NAME", "fraud_xgb_model")

client = MlflowClient(tracking_uri=TRACKING)

if len(sys.argv) < 2:
    print("Usage: python3 training/mlflow_set_alias.py <alias> [version]")
    sys.exit(2)

alias = sys.argv[1]
version = sys.argv[2] if len(sys.argv) > 2 else None  # keep as string!

if version is None:
    # Fallback: pick latest READY version (not relying on Production stage)
    mvs = client.search_model_versions(f"name='{MODEL_NAME}'")
    ready = [m for m in mvs if m.status == "READY"]
    if not ready:
        raise SystemExit("No READY versions found; train & register first.")
    # choose highest numeric version
    version = str(max(int(m.version) for m in ready))

# IMPORTANT: pass version as STRING
client.set_registered_model_alias(MODEL_NAME, alias, version)
mv = client.get_model_version_by_alias(MODEL_NAME, alias)
print(f"OK: alias '{alias}' -> {MODEL_NAME} v{mv.version} (run_id={mv.run_id}) via {TRACKING}")
