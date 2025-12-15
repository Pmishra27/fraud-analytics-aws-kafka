# train_xgb.py
import os, yaml
import pandas as pd
import xgboost as xgb
from sklearn.model_selection import train_test_split
from sklearn.metrics import roc_auc_score, classification_report
from dotenv import load_dotenv

# --------------- Config resolution ---------------
load_dotenv()  # loads CONFIG_YAML from .env if present

def resolve_config_path() -> str:
    # 1) explicit env
    p = os.environ.get("CONFIG_YAML")
    if p and os.path.exists(p):
        return p

    # 2) common repo locations
    candidates = [
        os.path.join(os.getcwd(), "training", "config.yaml"),
        os.path.join(os.getcwd(), "config.yaml"),
    ]
    for c in candidates:
        if os.path.exists(c):
            return c

    # 3) last resort: helpful error
    tried = [os.environ.get("CONFIG_YAML", "(unset)")] + candidates
    raise FileNotFoundError(f"Could not find config.yaml. Tried: {tried}")

CONFIG_PATH = resolve_config_path()
print("Using config at:", CONFIG_PATH)

with open(CONFIG_PATH, "r", encoding="utf-8") as f:
    cfg = yaml.safe_load(f)

# --------------- Load data ---------------
s3_path   = cfg["data"]["train_parquet"]
features  = cfg["features"]
params    = cfg["xgb_params"]
num_round = cfg.get("num_boost_round", 300)

print(f"Loading training data from: {s3_path}")
df = pd.read_parquet(s3_path)  # needs pyarrow + s3fs installed

# Ensure required columns exist
missing = set(features + ["label"]) - set(df.columns)
if missing:
    raise ValueError(f"Missing columns in data: {missing}")

X = df[features]
y = df["label"]  # 0/1 fraud label

# --------------- Train ---------------
X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)
dtrain = xgb.DMatrix(X_tr, label=y_tr)
dvalid = xgb.DMatrix(X_te, label=y_te)

watchlist = [(dtrain, "train"), (dvalid, "valid")]
bst = xgb.train(
    params,
    dtrain,
    num_boost_round=num_round,
    evals=watchlist,
    early_stopping_rounds=30,
    verbose_eval=25,
)

# --------------- Evaluate ---------------
pred_proba = bst.predict(dvalid, iteration_range=(0, bst.best_iteration + 1))
auc = roc_auc_score(y_te, pred_proba)
print(f"AUC: {auc:.4f}")

pred_cls = (pred_proba >= 0.5).astype(int)
print(classification_report(y_te, pred_cls, digits=4))

# --------------- Save artifacts ---------------
os.makedirs("artifacts", exist_ok=True)
xgb_model_path = "artifacts/xgb_model.json"
bst.save_model(xgb_model_path)
print(f"Saved XGBoost model: {xgb_model_path}")

with open("artifacts/metadata.txt", "w", encoding="utf-8") as f:
    f.write(f"features={features}\n")
    f.write(f"best_iteration={bst.best_iteration}\n")
    f.write(f"auc={auc:.6f}\n")

print("Training complete ✅")
