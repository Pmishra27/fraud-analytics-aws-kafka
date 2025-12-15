#!/usr/bin/env python3
import os
import argparse
import tempfile
from pathlib import Path
from typing import Any, Tuple

import yaml
import pandas as pd

# Evidently (0.4.x compatible)
try:
    from evidently.report import Report
except Exception:
    from evidently import Report
from evidently.metric_preset import DataDriftPreset


# ---------- helpers ----------
def load_cfg() -> Tuple[dict, argparse.Namespace]:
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
        default=os.environ.get("PROM_METRICS", "/opt/airflow/monitoring/metrics/offline_drift.prom"),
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


def extract_drift_share(report_dict: dict) -> float:
    """
    Try multiple Evidently dict shapes to get share_of_drifted_columns in [0,1].
    Fallback to 0.0 if not found.
    """
    try:
        for m in report_dict.get("metrics", []):
            r = m.get("result", {}) if isinstance(m, dict) else {}
            # common keys in DataDriftPreset
            for k in (
                "share_of_drifted_columns",
                "drift_share",
                "share_drifted",
            ):
                if k in r:
                    return float(r[k])
    except Exception:
        pass
    return 0.0


# ---------- main ----------
def main():
    cfg, args = load_cfg()
    offline_src = cfg["data_sources"]["offline_parquet"]

    print(f"[offline_drift] config={args.config}")
    print(f"[offline_drift] workspace={args.workspace}")
    print(f"[offline_drift] prom_metrics={args.prom_metrics}")
    print(f"[offline_drift] loading {offline_src}")

    df = read_parquet_maybe_s3(offline_src)
    if df.empty:
        print("[offline_drift] ⚠️ no data found")
        write_prom_metrics_atomic(args.prom_metrics, {
            "fraud_offline_drift_share": 0.0,
            "fraud_offline_drift_cols": 0,
        })
        return

    n = len(df)
    ref, cur = df.iloc[: int(0.8 * n)], df.iloc[int(0.8 * n):]

    report = Report(metrics=[DataDriftPreset()])
    report.run(reference_data=ref, current_data=cur)

    out_html = "/opt/airflow/monitoring/dashboards/offline_drift.html"
    Path(out_html).parent.mkdir(parents=True, exist_ok=True)
    report.save_html(out_html)
    print(f"[offline_drift] ✅ saved HTML → {out_html}")

    # metrics
    d = report.as_dict()
    drift_share = extract_drift_share(d)
    drift_cols = 0
    try:
        # Some versions expose counts; tolerate missing
        drift_cols = int(d.get("metrics", [{}])[0].get("result", {}).get("number_of_drifted_columns", 0))
    except Exception:
        pass

    write_prom_metrics_atomic(args.prom_metrics, {
        "fraud_offline_drift_share": float(max(0.0, min(1.0, drift_share))),
        "fraud_offline_drift_cols": int(max(0, drift_cols)),
    })
    print(f"[offline_drift] ✅ metrics → {args.prom_metrics}")


if __name__ == "__main__":
    main()
