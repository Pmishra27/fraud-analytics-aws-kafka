# serving/local_serving/decision.py
import yaml, os

RULES_PATH = os.path.join(os.path.dirname(__file__), "rules.yaml")
with open(RULES_PATH, "r", encoding="utf-8") as f:
    RULES = yaml.safe_load(f)

def _eval(expr: str, ctx: dict) -> bool:
    return bool(eval(expr, {"__builtins__": {}}, ctx))

def apply_decision(txn, score: float):
    ctx = {"channel": txn.channel, "amount": txn.amount, "geo_country": txn.geo_country}
    for r in RULES.get("hard_blocks", []):
        if _eval(r["rule"], ctx):
            return "DECLINE", [r["reason"]]
    for r in RULES.get("stepups", []):
        if _eval(r["rule"], ctx):
            thr = RULES["global"]["default_threshold"]
            if score >= thr:
                return "DECLINE", ["HighScore", r["reason"]]
            return "STEP_UP", [r["reason"]]
    thr = RULES["global"]["default_threshold"]
    for seg in RULES.get("segments", []):
        if _eval(seg["when"], ctx):
            thr = seg["threshold"]; break
    return ("DECLINE", ["HighScore"]) if score >= thr else ("APPROVE", [])
