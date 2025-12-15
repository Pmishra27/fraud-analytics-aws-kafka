#!/usr/bin/env python3
import os
import json
import random
import argparse
import tempfile
from pathlib import Path
from typing import Tuple, Dict, Any, List

import yaml
import pandas as pd
import redis


# ---------- helpers ----------
def load_cfg() -> Tuple[Dict[str, Any], argparse.Namespace]:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--config",
        default=os.environ.get("MONITORING_CONFIG", "/opt/airflow/monitoring/config/monitoring.yaml"),
        help="Path to monitoring.yaml",
    )
    ap.add_argument(
        "--workspace",
        default=os.environ.get("WORKSPACE", "/opt/airflow/monitoring/workspace"),
        help="Folder for intermediates",
    )
    ap.add_argument(
        "--prom-metrics",
        default=os.environ.get("PROM_METRICS", "/opt/airflow/monitoring/metrics/online_parity.prom"),
        help="Prometheus textfile to write (atomic overwrite)",
    )
    args = ap.parse_args()
    with open(args.config, "r") as f:
        return yaml.safe_load(f), args


def read_parquet_maybe_s3(path: str) -> pd.DataFrame:
    if path.startswith("s3://"):
        return pd.read_parquet(path)
    p = Path(path)
    if not p.exists():
        alt = Path("/opt/airflow") / path.lstrip("/")
        if alt.exists():
            p = alt
        else:
            raise FileNotFoundError(f"Parquet not found: {path} (also tried {alt})")
    return pd.read_parquet(p)


def sample_accounts(r: redis.Redis, key_prefix: str, n: int) -> List[str]:
    # NOTE: For production use SCAN; KEYS can block on large sets.
    keys = r.keys(f"{key_prefix}*")
    ids = []
    for k in keys:
        s = k.decode() if isinstance(k, (bytes, bytearray)) else str(k)
        # assume key format like "{prefix}{account_id}"
        acc = s[len(key_prefix):] if s.startswith(key_prefix) else s
        ids.append(acc)
    random.shuffle(ids)
    return ids[:n]


def write_prom_metrics_atomic(metrics_path: str, metrics: dict) -> None:
    d = Path(metrics_path).parent
    d.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".__prom.", dir=str(d))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            for k, v in metrics.items():
                if isinstance(v, bool):
                    v = 1 if v else 0
                f.write(f"{k} {v}\n")
        os.replace(tmp, metrics_path)
    except Exception:
        try:
            os.unlink(tmp)
        except Exception:
            pass
        raise


# ---------- main ----------
def main():
    cfg, args = load_cfg()

    # offline file is optional here, but read it so parity check can compare fields if needed
    offline_path = cfg["data_sources"]["offline_parquet"]
    df = read_parquet_maybe_s3(offline_path)

    rconf = cfg["data_sources"]["online_redis"]
    r = redis.Redis(
        host=rconf["host"],
        port=int(rconf["port"]),
        db=int(rconf.get("db", 0)),
        decode_responses=True,
    )
    key_prefix = rconf["key_prefix"]

    # how many accounts to sample (configurable via cfg or default to 5)
    sample_n = int(rconf.get("sample_n", 5))
    accounts = sample_accounts(r, key_prefix, n=sample_n)

    mismatches = 0
    checked = 0

    # very simple parity: ensure online feature dict has expected keys
    expected_keys = {"txn_count_1h", "txn_sum_1h", "zscore_amount"}  # adjust to your real set

    for acc in accounts:
        key = f"{key_prefix}{acc}"
        raw = r.get(key)
        if not raw:
            mismatches += 1  # missing online state
            checked += 1
            continue
        try:
            online = json.loads(raw)
        except Exception:
            mismatches += 1
            checked += 1
            continue

        if not expected_keys.issubset(set(online.keys())):
            mismatches += 1
        checked += 1

    if mismatches > 0:
        print(f"[parity] 🚨 mismatches={mismatches} / checked={checked}")
    else:
        print(f"[parity] ✅ parity OK (checked={checked})")

    write_prom_metrics_atomic(args.prom_metrics, {
        "fraud_parity_mismatches": int(mismatches),
        "fraud_parity_sample_size": int(checked),
        "fraud_parity_ok": int(1 if mismatches == 0 else 0),
    })
    print(f"[parity] ✅ metrics → {args.prom_metrics}")


if __name__ == "__main__":
    main()
