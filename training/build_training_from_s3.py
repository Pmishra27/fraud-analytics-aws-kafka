#tools/build_training_from_s3.py
#!/usr/bin/env python3
"""
Builds a time-aware training Parquet from raw S3 JSON.gz payments.

Inputs expected per event (typical from your simulator/feature_updator):
- account_id (str/int)
- amount (float)
- device_id (str)
- event_ts (ISO8601 string or epoch)
- label (0/1)   # if available

Output columns:
- amount
- txn_count_1h
- txn_sum_1h
- zscore_amount
- acct_age_days
- device_diversity_7d
- label
- event_ts  (datetime64[ns, UTC])
- account_id

Usage example:
  python tools/build_training_from_s3.py \
    --bucket fraud-analytics-bank-rangammishra-20250827070044 \
    --raw-prefix raw_payments \
    --start-date 2025-09-16 --end-date 2025-09-24 \
    --out s3://fraud-analytics-bank-rangammishra-20250827070044/training/transactions_labeled_ts.parquet
"""
import argparse
import datetime as dt
import io
from typing import List

import boto3
import pandas as pd


def list_raw_keys(bucket: str, raw_prefix: str, start: dt.date, end: dt.date) -> List[str]:
    """List S3 keys between [start, end) under raw_payments/dt=YYYY-MM-DD/hour=HH/part-*.json.gz."""
    s3 = boto3.client("s3")
    keys = []
    cur = start
    while cur < end:
        day_prefix = f"{raw_prefix.rstrip('/')}/dt={cur.isoformat()}/"
        token = None
        while True:
            kw = dict(Bucket=bucket, Prefix=day_prefix, MaxKeys=1000)
            if token:
                kw["ContinuationToken"] = token
            resp = s3.list_objects_v2(**kw)
            for obj in resp.get("Contents", []):
                if obj["Key"].endswith(".json.gz"):
                    keys.append(obj["Key"])
            if resp.get("IsTruncated"):
                token = resp.get("NextContinuationToken")
            else:
                break
        cur += dt.timedelta(days=1)
    return keys


def read_jsonl_gz_to_df(bucket: str, keys: List[str]) -> pd.DataFrame:
    """Stream a handful of small gz JSONL files into a single DataFrame."""
    # For larger volumes, consider partitioned/parallel reads.
    # Here we do a simple loop to keep it understandable.
    s3 = boto3.client("s3")
    frames = []
    for i, k in enumerate(keys, 1):
        obj = s3.get_object(Bucket=bucket, Key=k)
        # pandas can read gzipped JSON lines directly from bytes
        raw = obj["Body"].read()
        df = pd.read_json(io.BytesIO(raw), lines=True, compression="gzip")
        frames.append(df)
        if i % 50 == 0:
            print(f"[read] {i}/{len(keys)} files …")
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def feature_engineer(df: pd.DataFrame) -> pd.DataFrame:
    """Compute the features required by monitoring."""
    if df.empty:
        return df

    # Normalize columns
    if "event_ts" not in df.columns:
        raise KeyError("Raw data missing 'event_ts'")
    if "account_id" not in df.columns:
        raise KeyError("Raw data missing 'account_id'")
    if "amount" not in df.columns:
        raise KeyError("Raw data missing 'amount'")

    df = df.copy()
    df["event_ts"] = pd.to_datetime(df["event_ts"], utc=True, errors="coerce")
    df = df.dropna(subset=["event_ts"])

    # Basic z-score over global distribution
    amt_mean = df["amount"].mean()
    amt_std = df["amount"].std(ddof=0) or 1.0
    df["zscore_amount"] = (df["amount"] - amt_mean) / amt_std

    # Account age (days since first seen)
    first_seen = df.groupby("account_id")["event_ts"].transform("min")
    df["acct_age_days"] = (df["event_ts"] - first_seen).dt.total_seconds() / 86400.0
    df["acct_age_days"] = df["acct_age_days"].round(3)

    # Rolling 1h count/sum per account
    df = df.sort_values(["account_id", "event_ts"])
    roll_1h = (
        df
        .groupby("account_id")
        .rolling("1h", on="event_ts")
        .agg(txn_count_1h=("amount", "count"), txn_sum_1h=("amount", "sum"))
        .reset_index(level=0, drop=True)
    )
    df[["txn_count_1h", "txn_sum_1h"]] = roll_1h[["txn_count_1h", "txn_sum_1h"]].fillna(0)

    # Device diversity in last 7d per account (rolling nunique)
    if "device_id" in df.columns:
        # rolling nunique via apply is slower but simple/robust
        def nunique_dev(x: pd.Series) -> float:
            return x.nunique()

        dev7 = (
            df
            .groupby("account_id")
            .rolling("7d", on="event_ts")
            .device_id
            .apply(nunique_dev, raw=False)
            .reset_index(level=0, drop=True)
        )
        df["device_diversity_7d"] = dev7.fillna(1).astype(int)
    else:
        df["device_diversity_7d"] = 1

    # Keep label if present, else default 0
    if "label" not in df.columns:
        df["label"] = 0

    # Final column order
    cols = [
        "amount",
        "txn_count_1h",
        "txn_sum_1h",
        "zscore_amount",
        "acct_age_days",
        "device_diversity_7d",
        "label",
        "event_ts",
        "account_id",
    ]
    # Some raw feeds may include extra columns; select safely
    return df[[c for c in cols if c in df.columns]]


def write_parquet(df: pd.DataFrame, out_path: str):
    # pandas + s3fs can write directly to s3://…
    df.to_parquet(out_path, index=False)
    print(f"[write] ✅ wrote {len(df)} rows → {out_path}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--raw-prefix", default="raw_payments")
    ap.add_argument("--start-date", required=True, help="YYYY-MM-DD inclusive")
    ap.add_argument("--end-date", required=True, help="YYYY-MM-DD exclusive")
    ap.add_argument("--out", required=True, help="s3://…/training/transactions_labeled_ts.parquet")
    args = ap.parse_args()

    start = dt.date.fromisoformat(args.start_date)
    end = dt.date.fromisoformat(args.end_date)

    print(f"[cfg] bucket={args.bucket} prefix={args.raw_prefix} range=[{start}..{end})")
    keys = list_raw_keys(args.bucket, args.raw_prefix, start, end)
    if not keys:
        print("[warn] No raw files in range. Nothing to build.")
        return
    print(f"[list] {len(keys)} gz json files")

    raw = read_jsonl_gz_to_df(args.bucket, keys)
    print(f"[load] raw rows={len(raw)} columns={list(raw.columns)}")

    feat = feature_engineer(raw)
    print(f"[feat] rows={len(feat)} columns={list(feat.columns)}")

    write_parquet(feat, args.out)


if __name__ == "__main__":
    main()
