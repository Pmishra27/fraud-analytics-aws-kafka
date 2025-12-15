#training/build_training_local.py
#!/usr/bin/env python3
"""
Build a local parquet for quick inspection from recent RAW on S3.

Env vars:
  S3_BUCKET, RAW_PREFIX, WINDOW_DAYS, LOCAL_OUT
"""
from __future__ import annotations
import os
from datetime import datetime, timedelta, timezone

try:
    from .common import build_from_s3
except ImportError:
    from common import build_from_s3  # type: ignore

def main():
    bucket      = os.environ.get("S3_BUCKET", "")
    raw_prefix  = os.environ.get("RAW_PREFIX", "raw_payments")
    window_days = int(os.environ.get("WINDOW_DAYS", "7"))
    local_out   = os.environ.get("LOCAL_OUT", "data/transactions_labeled_ts.parquet")

    if not bucket:
        print("[local-build] ❌ Missing S3_BUCKET")
        raise SystemExit(2)

    end = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = end - timedelta(days=window_days)

    print(f"[local-build] cfg bucket={bucket} prefix={raw_prefix} window={window_days}d out={local_out}")
    build_from_s3(bucket, raw_prefix, start, end, local_out)

if __name__ == "__main__":
    main()
