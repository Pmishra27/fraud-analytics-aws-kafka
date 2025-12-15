#scripts/verify_training.py
#!/usr/bin/env python3
"""
Verify training parquet either on S3 (preferred) or local fallback.

Env vars:
  S3_BUCKET, TRAIN_KEY
"""
import os
import pandas as pd

def main():
    s3_bucket = os.environ.get("S3_BUCKET", "")
    train_key = os.environ.get("TRAIN_KEY", "training/transactions_labeled_ts.parquet")
    tried_s3  = False

    if s3_bucket:
        p = f"s3://{s3_bucket}/{train_key}"
        try:
            df = pd.read_parquet(p)
            print("[verify] ✅ OK S3:", p)
            tried_s3 = True
        except Exception as e:
            print("[verify] ⚠️ S3 read failed:", e)
            df = None
    else:
        df = None

    if df is None:
        p = "data/transactions_labeled_ts.parquet"
        df = pd.read_parquet(p)
        print("[verify] ✅ OK local:", p)

    print("columns:", list(df.columns))
    print("dtypes:\n", df.dtypes)
    if "event_ts" in df.columns:
        print("ts-range:", df["event_ts"].min(), "→", df["event_ts"].max())
    print(df.head(5))

if __name__ == "__main__":
    main()
