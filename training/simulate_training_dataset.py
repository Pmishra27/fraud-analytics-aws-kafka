#training/simulate_training_dataset.py
#!/usr/bin/env python3
"""
Simulate a training dataset that matches online/serving features.

Outputs a Parquet with columns:
  - amount
  - txn_count_1h
  - txn_sum_1h
  - zscore_amount
  - acct_age_days
  - device_diversity_7d
  - label
  - event_ts (UTC)
  - account_id

Example:
  python3 training/simulate_training_dataset.py \
    --rows 30000 \
    --out data/simulated_training.parquet \
    --seed 42
"""

from __future__ import annotations
import argparse
import os
from pathlib import Path
from typing import Tuple

import numpy as np
import pandas as pd



from collections import deque, defaultdict


# ---------------------------
# Timestamp helpers (UTC)
# ---------------------------
def _to_utc(ts: pd.Timestamp) -> pd.Timestamp:
    """Ensure a pandas Timestamp is tz-aware UTC."""
    if ts.tzinfo is None:
        return ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def sample_timestamps(n: int,
                      start,
                      end,
                      seed: int | None = None) -> pd.DatetimeIndex:
    """
    Return n random UTC timestamps in [start, end).
    Works for tz-naive or tz-aware inputs by coercing to UTC.
    """
    start_ts = _to_utc(pd.Timestamp(start))
    end_ts = _to_utc(pd.Timestamp(end))
    if end_ts <= start_ts:
        raise ValueError("End time must be after start time")

    rng = np.random.default_rng(seed)
    lo = start_ts.value            # ns since epoch
    hi = end_ts.value              # ns since epoch
    # Random integers in [lo, hi)
    vals = rng.integers(lo, hi, size=n, dtype="int64")
    # Convert to UTC-aware timestamps
    return pd.to_datetime(vals).tz_localize("UTC")


# ---------------------------
# Raw simulation
# ---------------------------
CHANNELS = np.array(["UPI", "CARD", "NETBANKING"])
COUNTRIES = np.array(["IN", "IN", "IN", "US", "GB", "SG"])

def _short_id(prefix: str, rng: np.random.Generator) -> str:
    return f"{prefix}:{rng.integers(16**10):010x}"


def simulate_raw(rows: int,
                 n_accounts: int,
                 n_devices: int,
                 start_date: str,
                 days: int,
                 seed: int | None = None,
                 fraud_rate: float = 0.08) -> pd.DataFrame:
    """
    Create a raw-like transactions frame with columns:
      account_id, amount, device_id, event_ts, channel, geo_country, label
    """
    rng = np.random.default_rng(seed)

    # ID pools
    accounts = np.array([_short_id("a", rng) for _ in range(n_accounts)])
    devices = np.array([_short_id("d", rng) for _ in range(n_devices)])

    # Choose accounts & devices with reuse (Zipf-ish skew)
    acct_weights = np.linspace(1.0, 2.0, n_accounts)
    acct_weights /= acct_weights.sum()
    dev_weights = np.linspace(1.0, 3.0, n_devices)
    dev_weights /= dev_weights.sum()

    account_id = rng.choice(accounts, size=rows, p=acct_weights)
    device_id = rng.choice(devices, size=rows, p=dev_weights)

    # Channels & countries
    channel = rng.choice(CHANNELS, size=rows, p=[0.55, 0.30, 0.15])
    geo_country = rng.choice(COUNTRIES, size=rows)

    # Amounts: mix of low & mid with some high
    base = rng.gamma(shape=2.0, scale=1200.0, size=rows)  # skewed positive
    spikes = rng.binomial(1, 0.10, size=rows) * rng.uniform(25000, 150000, size=rows)
    amount = np.clip(base + spikes, 50.0, None).round(2)

    # Labels (simple heuristic + noise): higher amounts more likely fraud
    prob = 0.10 * (amount / (amount.mean() + 1e-9))
    prob = np.clip(prob, 0.01, 0.80)
    # Blend with target fraud_rate to keep a rough base rate
    prob = 0.5 * prob + 0.5 * fraud_rate
    label = (rng.random(rows) < prob).astype(int)

    # Timestamps over [start_date, start_date + days)
    start = pd.Timestamp(start_date)
    end = start + pd.Timedelta(days=days)
    event_ts = sample_timestamps(rows, start, end, seed=seed)

    raw = pd.DataFrame({
        "account_id": account_id,
        "device_id": device_id,
        "channel": channel,
        "geo_country": geo_country,
        "amount": amount,
        "label": label,
        "event_ts": event_ts,
    }).sort_values("event_ts").reset_index(drop=True)

    return raw


# ---------------------------
# Feature engineering
# ---------------------------
def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Robust feature engineering for the simulator:
      - zscore_amount (global)
      - txn_count_1h / txn_sum_1h (per-account, per-hour bucket)
      - acct_age_days (since first seen)
      - device_diversity_7d (unique devices in sliding 7D window via Python deque)
    Produces no NaNs (fills with 0 or sensible defaults).
    """
    if df.empty:
        raise ValueError("simulate_features: empty input")

    out = df.copy()

    # Ensure types
    out["event_ts"] = pd.to_datetime(out["event_ts"], utc=True, errors="coerce")
    out = out.dropna(subset=["event_ts"])
    out["amount"] = out["amount"].astype(float)
    out["account_id"] = out["account_id"].astype(str)
    if "device_id" not in out.columns:
        out["device_id"] = "unknown"
    out["device_id"] = out["device_id"].fillna("unknown").astype(str)

    # ---- z-score (global) ----
    mu = out["amount"].mean()
    sigma = out["amount"].std(ddof=0) or 1.0
    out["zscore_amount"] = (out["amount"] - mu) / sigma

    # ---- per-hour bucket aggregates (stable vs rolling) ----
    out["event_hour"] = out["event_ts"].dt.floor("h")
    agg = (
        out.groupby(["account_id", "event_hour"])["amount"]
           .agg(txn_count_1h="count", txn_sum_1h="sum")
           .reset_index()
    )
    out = out.merge(agg, on=["account_id", "event_hour"], how="left")
    out.drop(columns=["event_hour"], inplace=True)
    out["txn_count_1h"] = out["txn_count_1h"].fillna(0).astype(int)
    out["txn_sum_1h"] = out["txn_sum_1h"].fillna(0.0).astype(float)

    # ---- acct_age_days (since first seen) ----
    first_seen = out.groupby("account_id")["event_ts"].transform("min")
    out["acct_age_days"] = ((out["event_ts"] - first_seen).dt.total_seconds() / 86400.0).clip(lower=0).round(3)

    # ---- device_diversity_7d (sliding window with a deque per account) ----
    out = out.sort_values(["account_id", "event_ts"]).copy()

    seven_days = pd.Timedelta(days=7)
    diversity_series = []

    for acct, sub in out.groupby("account_id", sort=False):
        # sliding window of (ts, device_id)
        window = deque()
        counts = defaultdict(int)
        values = []

        for ts, dev in zip(sub["event_ts"].tolist(), sub["device_id"].tolist()):
            cutoff = ts - seven_days
            # drop old entries
            while window and window[0][0] < cutoff:
                _, d_old = window.popleft()
                counts[d_old] -= 1
                if counts[d_old] == 0:
                    del counts[d_old]
            # add current
            window.append((ts, dev))
            counts[dev] += 1
            values.append(len(counts))

        diversity_series.append(pd.Series(values, index=sub.index))

    out["device_diversity_7d"] = pd.concat(diversity_series).sort_index().astype(int)

    # ---- label default if missing ----
    if "label" not in out.columns:
        out["label"] = (out["amount"] > 20000).astype(int)

    # final ordering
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
    return out[cols]

# ---------------------------
# Glue
# ---------------------------
def simulate_dataset(rows: int,
                     n_accounts: int,
                     n_devices: int,
                     start_date: str,
                     days: int,
                     seed: int | None,
                     fraud_rate: float) -> pd.DataFrame:
    raw = simulate_raw(rows, n_accounts, n_devices, start_date, days, seed, fraud_rate)
    feat = engineer_features(raw)

    # Keep a stable, serving-like schema
    wanted = [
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
    # Guarantee 'label' exists
    if "label" not in feat.columns:
        feat["label"] = (feat["amount"] > 20000).astype(int)
    cols = [c for c in wanted if c in feat.columns]
    return feat[cols]


# ---------------------------
# CLI
# ---------------------------
def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Simulate a training Parquet matching serving features.")
    p.add_argument("--rows", type=int, default=30_000, help="Number of rows to generate")
    p.add_argument("--accounts", type=int, default=2_000, help="Number of unique accounts")
    p.add_argument("--devices", type=int, default=800, help="Number of unique devices")
    p.add_argument("--start-date", default="2025-01-01", help="Start date (YYYY-MM-DD)")
    p.add_argument("--days", type=int, default=14, help="Number of days to simulate")
    p.add_argument("--fraud-rate", type=float, default=0.08, help="Base fraud rate (0..1)")
    p.add_argument("--seed", type=int, default=None, help="Random seed")
    p.add_argument("--out", required=True, help="Output Parquet path (e.g., data/simulated_training.parquet)")
    p.add_argument("--csv-out", default=None, help="Optional CSV preview output")
    p.add_argument("--head", type=int, default=0, help="Print first N rows to stdout")
    return p.parse_args()


def main():
    args = parse_args()

    df = simulate_dataset(
        rows=args.rows,
        n_accounts=args.accounts,
        n_devices=args.devices,
        start_date=args.start_date,
        days=args.days,
        seed=args.seed,
        fraud_rate=args.fraud_rate,
    )

    # Ensure parent folder exists
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)

    # Write Parquet (requires pyarrow or fastparquet)
    df.to_parquet(args.out, index=False)
    print(f"[simulate] ✅ wrote {len(df):,} rows → {args.out}")

    if args.csv_out:
        Path(args.csv_out).parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(args.csv_out, index=False)
        print(f"[simulate] 📝 CSV preview → {args.csv_out}")

    if args.head and args.head > 0:
        print(df.head(args.head))


if __name__ == "__main__":
    main()
