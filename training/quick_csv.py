#training/quick_csv.py
#!/usr/bin/env python3
"""
Export a small CSV preview from a training Parquet (S3 or local).

Examples:
  python -m training.quick_csv --path s3://<bucket>/training/transactions_labeled_ts.parquet --out data/preview.csv --n 500
  python -m training.quick_csv --path data/transactions_labeled_ts.parquet --cols amount,txn_count_1h,label,event_ts --n 200
"""
from __future__ import annotations
import argparse
import sys
import pandas as pd

DEFAULT_COLS = [
    "amount","txn_count_1h","txn_sum_1h","zscore_amount",
    "acct_age_days","device_diversity_7d","label","event_ts","account_id"
]

def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--path", required=True, help="s3:// or local .parquet")
    ap.add_argument("--out", required=True, help="Output CSV path")
    ap.add_argument("--n", type=int, default=500, help="Number of rows to export (head or random sample)")
    ap.add_argument("--random", action="store_true", help="Sample randomly instead of head()")
    ap.add_argument("--cols", help="Comma-separated column subset (defaults to a compact set)")
    ap.add_argument("--sep", default=",", help="CSV delimiter (default: ,)")
    ap.add_argument("--na", default="", help="NA representation in CSV")
    return ap.parse_args()

def main():
    a = parse_args()
    try:
        df = pd.read_parquet(a.path)
    except Exception as e:
        print(f"[quick-csv] ❌ Failed to read {a.path}: {e}", file=sys.stderr)
        sys.exit(2)

    # choose columns
    if a.cols:
        keep = [c.strip() for c in a.cols.split(",") if c.strip()]
        keep = [c for c in keep if c in df.columns]
        if not keep:
            keep = [c for c in DEFAULT_COLS if c in df.columns]
    else:
        keep = [c for c in DEFAULT_COLS if c in df.columns]
    if keep:
        df = df[keep]

    # sample
    if a.random and len(df) > a.n:
        df = df.sample(a.n, random_state=42)
    else:
        df = df.head(a.n)

    # write
    df.to_csv(a.out, index=False, sep=a.sep, na_rep=a.na)
    print(f"[quick-csv] ✅ wrote {len(df)} rows → {a.out}")
    print(f"[quick-csv] columns: {list(df.columns)}")

if __name__ == "__main__":
    main()
