#training/verify_training.py
#!/usr/bin/env python3
"""
Verify a training parquet (S3 or local).

Usage:
  python -m training.verify_training --path s3://bucket/training/transactions_labeled_ts.parquet
  python -m training.verify_training --path data/transactions_labeled_ts.parquet
"""
from __future__ import annotations
import argparse
import pandas as pd

def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--path", required=True, help="s3:// or local .parquet")
    ap.add_argument("--head", type=int, default=5)
    return ap.parse_args()

def main():
    a = parse_args()
    df = pd.read_parquet(a.path)
    print("[verify] ✅ OK:", a.path)
    print("columns:", list(df.columns))
    print("dtypes:\n", df.dtypes)
    if "event_ts" in df.columns:
        print("ts-range:", df["event_ts"].min(), "→", df["event_ts"].max())
    print(df.head(a.head))

if __name__ == "__main__":
    main()
