#scripts/build_training_local.py
#!/usr/bin/env python3
"""
Build a local parquet for quick inspection from recent RAW on S3.

Env vars:
  S3_BUCKET, RAW_PREFIX, WINDOW_DAYS, LOCAL_OUT
"""
import os, json, gzip
from datetime import datetime, timedelta, timezone
import pandas as pd, numpy as np
import fsspec
from pathlib import Path

def main():
    bucket      = os.environ.get("S3_BUCKET", "")
    raw_prefix  = os.environ.get("RAW_PREFIX", "")
    window_days = int(os.environ.get("WINDOW_DAYS", "7"))
    local_out   = os.environ.get("LOCAL_OUT", "data/transactions_labeled_ts.parquet")

    if not bucket or not raw_prefix:
        print("[build-local] ❌ Missing S3_BUCKET or RAW_PREFIX")
        raise SystemExit(2)

    cutoff = datetime.now(timezone.utc) - timedelta(days=window_days)
    hours = pd.date_range(end=datetime.now(timezone.utc), periods=window_days * 24, freq="H")
    paths = [f's3://{bucket}/{raw_prefix}/dt={d.strftime("%Y-%m-%d")}/hour={d.strftime("%H")}/' for d in hours]

    rows = []
    fs = fsspec.filesystem("s3")
    for p in paths:
        try:
            for fn in fs.glob(p + "*.json.gz"):
                with fs.open(fn, "rb") as f:
                    with gzip.GzipFile(fileobj=f) as gf:
                        for line in gf:
                            s = line.decode("utf-8").strip()
                            if s:
                                try:
                                    rows.append(json.loads(s))
                                except:
                                    pass
        except FileNotFoundError:
            continue

    if not rows:
        print("[build-local] ⚠️ No raw events found. Aborting.")
        raise SystemExit(0)

    df = pd.DataFrame(rows)
    if "event_ts" in df.columns:
        df["event_ts"] = pd.to_datetime(df["event_ts"], utc=True, errors="coerce")
    if "label" not in df.columns:
        df["label"] = (df.get("amount", 0) > 20000).astype(int)

    if {"account_id","event_ts"}.issubset(df.columns):
        grp = df.set_index("event_ts").groupby("account_id").resample("1h")["amount"]
        agg = grp.agg(txn_count_1h="count", txn_sum_1h="sum").reset_index()
        df  = df.merge(agg, on=["account_id","event_ts"], how="left")
    else:
        if "txn_count_1h" not in df.columns: df["txn_count_1h"] = 0
        if "txn_sum_1h" not in df.columns:   df["txn_sum_1h"] = df.get("amount", 0)

    if "amount" in df.columns:
        mu, sigma = df["amount"].mean(), (df["amount"].std() or 1.0)
        df["zscore_amount"] = (df["amount"] - mu) / sigma
    if "acct_age_days" not in df.columns:
        df["acct_age_days"] = np.random.randint(1, 365, size=len(df))
    if "device_diversity_7d" not in df.columns:
        df["device_diversity_7d"] = np.random.randint(1, 6, size=len(df))

    want = [
        "amount","txn_count_1h","txn_sum_1h","zscore_amount",
        "acct_age_days","device_diversity_7d","label","event_ts","account_id"
    ]
    final = df[[c for c in want if c in df.columns]].copy()

    Path(local_out).parent.mkdir(parents=True, exist_ok=True)
    final.to_parquet(local_out, index=False)
    print("[build-local] wrote:", local_out)
    print("[build-local] columns:", list(final.columns))

if __name__ == "__main__":
    main()
