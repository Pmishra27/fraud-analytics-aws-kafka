#training/common.py
# #!/usr/bin/env python3
"""
Common utilities for building training datasets (S3 + local).

Parquet schema (parity with online features):
- amount
- txn_count_1h
- txn_sum_1h
- zscore_amount
- acct_age_days
- device_diversity_7d
- label
- event_ts  (datetime64[ns, UTC])
- account_id
"""
from __future__ import annotations
import os, io, re
import numpy as np
import pandas as pd
from typing import Iterable, List, Tuple, Optional
from datetime import datetime, timedelta, timezone

UTC = timezone.utc

# ---------- I/O helpers ----------
def is_s3_path(p: str) -> bool:
    return p.startswith("s3://")

def to_utc(ts: pd.Series) -> pd.Series:
    return pd.to_datetime(ts, utc=True, errors="coerce")

def parse_event_ts(df: pd.DataFrame) -> pd.Series:
    """
    Normalize event_ts. Prefer explicit 'event_ts' or 'txn_ts' (epoch ms).
    If invalid, fall back to partition info _partition_dt + _partition_hour with jitter.
    """
    ts = pd.NaT
    if "event_ts" in df.columns:
        ts = to_utc(df["event_ts"])
    elif "txn_ts" in df.columns:
        ts = pd.to_datetime(df["txn_ts"], unit="ms", utc=True, errors="coerce")

    bad = ts.isna()
    # also treat (year < 2000) as bad if tz-aware
    with pd.option_context("mode.use_inf_as_na", True):
        bad = bad | (~ts.isna() & (ts.dt.year < 2000))

    if "_partition_dt" in df.columns and "_partition_hour" in df.columns:
        base = pd.to_datetime(
            df["_partition_dt"].astype(str) + " " + df["_partition_hour"].astype(str) + ":00:00",
            utc=True, errors="coerce",
        )
        jitter = pd.to_timedelta(np.random.randint(0, 3600, size=len(df)), unit="s")
        ts = ts.mask(bad, base + jitter)

    return ts

# ---------- S3 discovery & read ----------
def list_s3_hourly_prefixes(bucket: str, raw_prefix: str, start: datetime, end: datetime) -> List[str]:
    """Return list of s3://bucket/prefix/dt=YYYY-MM-DD/hour=HH/ for [start, end)."""
    start = start.replace(minute=0, second=0, microsecond=0, tzinfo=UTC)
    end = end.replace(minute=0, second=0, microsecond=0, tzinfo=UTC)
    hours = pd.date_range(start=start, end=end, freq="h", inclusive="left")
    return [f"s3://{bucket}/{raw_prefix.rstrip('/')}/dt={d:%Y-%m-%d}/hour={d:%H}/" for d in hours]

def glob_gz_jsonl(paths: Iterable[str]) -> List[str]:
    """Glob all *.json.gz under each provided path (works for s3:// or local)."""
    import fsspec
    fs = fsspec.filesystem("s3") if any(p.startswith("s3://") for p in paths) else fsspec.filesystem("file")
    out: List[str] = []
    for p in paths:
        try:
            out.extend(fs.glob(p.rstrip("/") + "/*.json.gz"))
        except FileNotFoundError:
            continue
    return out

def load_jsonl_gz(paths_or_keys: List[str], with_partition_fallback: bool = True) -> pd.DataFrame:
    """
    Read many gz JSONL files (local or S3) into a single DataFrame.
    Adds _partition_dt/_partition_hour when discoverable from path.
    """
    import fsspec, gzip
    if not paths_or_keys:
        return pd.DataFrame()

    is_s3 = any(p.startswith("s3://") for p in paths_or_keys)
    fs = fsspec.filesystem("s3") if is_s3 else fsspec.filesystem("file")

    frames = []
    for i, key in enumerate(paths_or_keys, 1):
        try:
            with fs.open(key, "rb") as fh:
                with gzip.GzipFile(fileobj=fh) as gf:
                    # pandas can stream JSON lines from a file-like object
                    df = pd.read_json(io.BytesIO(gf.read()), lines=True)
                    if with_partition_fallback:
                        m = re.search(r"dt=(\d{4}-\d{2}-\d{2})/hour=(\d{2})/", key)
                        if m:
                            df["_partition_dt"] = m.group(1)
                            df["_partition_hour"] = m.group(2)
                    frames.append(df)
        except Exception:
            # Skip unreadable files; keep robust
            continue
        if i % 50 == 0:
            print(f"[read] {i}/{len(paths_or_keys)} files …")

    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

# ---------- Feature engineering (parity with online) ----------
def feature_engineer(df: pd.DataFrame) -> pd.DataFrame:
    """
    Compute features aligned with the online path:
      - txn_count_1h / txn_sum_1h (rolling 1h per account)
      - zscore_amount (global)
      - acct_age_days (since first seen)
      - device_diversity_7d (rolling nunique per account; 1 if device_id missing)
    """
    if df.empty:
        return df

    need = {"account_id", "amount"}
    if not need.issubset(df.columns):
        missing = ", ".join(sorted(need - set(df.columns)))
        raise KeyError(f"Raw data missing required columns: {missing}")

    out = df.copy()
    out["event_ts"] = parse_event_ts(out)
    out = out.dropna(subset=["event_ts"])

    # Global z-score on amount
    mu = out["amount"].mean()
    sigma = out["amount"].std(ddof=0) or 1.0
    out["zscore_amount"] = (out["amount"] - mu) / sigma

    # Account age (days)
    first_seen = out.groupby("account_id")["event_ts"].transform("min")
    out["acct_age_days"] = ((out["event_ts"] - first_seen).dt.total_seconds() / 86400.0).round(3)

    # Rolling 1h stats (per account, time-aware)
    out = out.sort_values(["account_id", "event_ts"])
    roll = (
        out.groupby("account_id")
           .rolling("1h", on="event_ts")
           .agg(txn_count_1h=("amount", "count"), txn_sum_1h=("amount", "sum"))
           .reset_index(level=0, drop=True)
           .fillna(0)
    )
    out[["txn_count_1h", "txn_sum_1h"]] = roll[["txn_count_1h", "txn_sum_1h"]]

    # Device diversity over 7d (rolling nunique)
    if "device_id" in out.columns:
        dev7 = (
            out.groupby("account_id")
               .rolling("7d", on="event_ts")
               .device_id
               .apply(lambda s: s.nunique(), raw=False)
               .reset_index(level=0, drop=True)
        )
        out["device_diversity_7d"] = dev7.fillna(1).astype(int)
    else:
        out["device_diversity_7d"] = 1

    # Label if not provided
    if "label" not in out.columns:
        # Prefer decision if present; otherwise simple threshold heuristic
        if "decision" in out.columns:
            out["label"] = out["decision"].isin(["BLOCK", "HARD_BLOCK", "SOFT_BLOCK"]).astype(int)
        else:
            out["label"] = (out["amount"] > 20000).astype(int)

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
    return out[[c for c in cols if c in out.columns]]

# ---------- Writers ----------
def write_parquet(df: pd.DataFrame, out_path: str):
    """Write to local or s3 (s3fs/fsspec)."""
    # Ensure folder exists for local path
    if not is_s3_path(out_path):
        import os
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
    df.to_parquet(out_path, index=False)
    print(f"[write] ✅ {len(df):,} rows → {out_path}")

# ---------- Top-level helpers ----------
def build_from_s3(bucket: str, raw_prefix: str, start: datetime, end: datetime, out_path: str) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """End-to-end: list → read → feature_engineer → write parquet."""
    hour_prefixes = list_s3_hourly_prefixes(bucket, raw_prefix, start, end)
    files = glob_gz_jsonl(hour_prefixes)
    if not files:
        print("[build] ⚠️ No raw files found in the requested window.")
        return (pd.DataFrame(), pd.DataFrame())
    raw = load_jsonl_gz(files)
    print(f"[build] raw rows={len(raw)} columns={list(raw.columns)}")

    feat = feature_engineer(raw)
    print(f"[feat] rows={len(feat)} columns={list(feat.columns)}")

    write_parquet(feat, out_path)
    return (raw, feat)
