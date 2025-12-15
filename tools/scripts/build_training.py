# scripts/build_training.py
#!/usr/bin/env python3
"""
Build a training parquet from recent RAW JSON.GZ events on S3.

Env vars (set by Makefile or user):
  S3_BUCKET, RAW_PREFIX, TRAIN_KEY, WINDOW_DAYS
"""

import os, sys, json, gzip, re
from datetime import datetime, timedelta, timezone
import pandas as pd, numpy as np
import fsspec


def parse_event_ts(df: pd.DataFrame) -> pd.Series:
    """
    Normalize event_ts. Prefer explicit field 'event_ts' or 'txn_ts'.
    If those are missing/invalid, fall back to partition info with jitter.
    """
    ts = pd.NaT

    # Direct timestamps first
    if "event_ts" in df.columns:
        ts = pd.to_datetime(df["event_ts"], utc=True, errors="coerce")
    elif "txn_ts" in df.columns:
        # if txn_ts is epoch millis
        ts = pd.to_datetime(df["txn_ts"], unit="ms", utc=True, errors="coerce")

    # Identify invalids (<2000 or NaT)
    bad = ts.isna() | (ts.dt.year < 2000)

    if "_partition_dt" in df.columns and "_partition_hour" in df.columns:
        base_ts = pd.to_datetime(
            df["_partition_dt"].astype(str) + " " + df["_partition_hour"].astype(str) + ":00:00",
            utc=True,
            errors="coerce"
        )

        # Add random jitter (spread within the hour)
        jitter = pd.to_timedelta(np.random.randint(0, 3600, size=len(df)), unit="s")

        # Replace only "bad" entries
        ts = ts.mask(bad, base_ts + jitter)

    return ts


def main():
    bucket      = os.environ.get("S3_BUCKET", "")
    raw_prefix  = os.environ.get("RAW_PREFIX", "")
    train_key   = os.environ.get("TRAIN_KEY", "training/transactions_labeled_ts.parquet")
    window_days = int(os.environ.get("WINDOW_DAYS", "7"))

    if not bucket or not raw_prefix:
        print("[build] ❌ Missing S3_BUCKET or RAW_PREFIX")
        sys.exit(2)

    cutoff = datetime.now(timezone.utc) - timedelta(days=window_days)
    print(f"[build] scanning s3://{bucket}/{raw_prefix}/ since {cutoff:%Y-%m-%d %H:%M}Z")

    # Collect partition paths (hourly)
    hours = pd.date_range(end=datetime.now(timezone.utc), periods=window_days * 24, freq="H")
    paths = [f's3://{bucket}/{raw_prefix}/dt={d:%Y-%m-%d}/hour={d:%H}/' for d in hours]

    rows = []
    fs = fsspec.filesystem("s3")

    for p in paths:
        try:
            for fn in fs.glob(p + "*.json.gz"):
                # Extract partition info from key
                m = re.search(r"dt=(\d{4}-\d{2}-\d{2})/hour=(\d{2})/", fn)
                part_dt = m.group(1) if m else None
                part_hour = m.group(2) if m else None

                with fs.open(fn, "rb") as f:
                    with gzip.GzipFile(fileobj=f) as gf:
                        for line in gf:
                            s = line.decode("utf-8").strip()
                            if not s:
                                continue
                            try:
                                rec = json.loads(s)
                                if part_dt:
                                    rec["_partition_dt"] = part_dt
                                if part_hour:
                                    rec["_partition_hour"] = part_hour
                                rows.append(rec)
                            except Exception:
                                pass
        except FileNotFoundError:
            continue

    if not rows:
        print("[build] ⚠️ No raw events found in chosen window. Aborting.")
        sys.exit(0)

    raw = pd.DataFrame(rows)
    print(f"[build] loaded raw rows: {len(raw)}; columns={list(raw.columns)}")

    # Normalize timestamp
    raw["event_ts"] = parse_event_ts(raw)

    # Label if not provided
    if "label" not in raw.columns:
        raw["label"] = (raw.get("amount", 0) > 20000).astype(int)

    # Hourly aggregates
    if {"account_id", "event_ts"}.issubset(raw.columns):
        tmp = raw.copy()
        tmp["event_hour"] = tmp["event_ts"].dt.floor("h")
        agg = (
            tmp.groupby(["account_id", "event_hour"], as_index=False)
               .agg(txn_count_1h=("amount", "count"),
                    txn_sum_1h=("amount", "sum"))
        )
        df = tmp.merge(agg, on=["account_id", "event_hour"], how="left")
        df.drop(columns=["event_hour"], inplace=True)
    else:
        df = raw.copy()
        df["txn_count_1h"] = df.get("txn_count_1h", 0)
        df["txn_sum_1h"] = df.get("txn_sum_1h", df.get("amount", 0.0))

    # Z-score
    if "amount" in df.columns:
        mu, sigma = df["amount"].mean(), (df["amount"].std() or 1.0)
        df["zscore_amount"] = (df["amount"] - mu) / sigma

    # Synthetic features
    if "acct_age_days" not in df.columns:
        df["acct_age_days"] = np.random.randint(1, 365, size=len(df))
    if "device_diversity_7d" not in df.columns:
        if {"account_id", "device_id"}.issubset(df.columns):
            dev = df.groupby("account_id")["device_id"].transform("nunique")
            df["device_diversity_7d"] = dev.clip(0, 10)
        else:
            df["device_diversity_7d"] = np.random.randint(1, 6, size=len(df))

    # Final schema
    want = [
        "event_ts", "amount", "txn_count_1h", "txn_sum_1h", "zscore_amount",
        "acct_age_days", "device_diversity_7d", "label", "account_id"
    ]
    final = df[[c for c in want if c in df.columns]].copy()

    out_path = f"s3://{bucket}/{train_key}"
    print(f"[build] writing parquet → {out_path}")
    final.to_parquet(out_path, index=False)

    print("[build] ✅ done")
    print("[build] columns:", list(final.columns))
    print("[build] dtypes:\n", final.dtypes)
    print("[build] ts-range:", final["event_ts"].min(), "→", final["event_ts"].max())


if __name__ == "__main__":
    main()
