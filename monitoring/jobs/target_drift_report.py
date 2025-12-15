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
from evidently.metric_preset import TargetDriftPreset
try:
    # renamed in newer versions
    from evidently.pipeline.column_mapping import ColumnMapping
except Exception:
    try:
        from evidently import ColumnMapping  # fallback if exposed at top-level
    except Exception:
        ColumnMapping = None  # type: ignore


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
        default=os.environ.get("PROM_METRICS", "/opt/airflow/monitoring/metrics/target_drift.prom"),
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


def build_column_mapping(cm: dict | None):
    if not cm or ColumnMapping is None:
        return None
    return ColumnMapping(
        target=cm.get("target"),
        prediction=cm.get("prediction"),
        id=cm.get("id"),
        datetime=cm.get("datetime"),
        numerical_features=cm.get("numerical_features") or [],
        categorical_features=cm.get("categorical_features") or [],
    )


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


def extract_target_drift(report_dict: dict) -> tuple[int, float]:
    """
    Return (drift_flag, pvalue_or_score).
    We try multiple shapes; fallback to (0, 1.0).
    """
    try:
        for m in report_dict.get("metrics", []):
            r = m.get("result", {}) if isinstance(m, dict) else {}
            # common fields across versions
            if "drift_detected" in r:
                flag = 1 if r["drift_detected"] else 0
                pv = float(r.get("p_value", r.get("drift_score", 1.0)))
                return flag, pv
            # Some versions expose 'drift' boolean
            if "drift" in r and isinstance(r["drift"], (bool, int)):
                flag = 1 if bool(r["drift"]) else 0
                pv = float(r.get("p_value", r.get("drift_score", 1.0)))
                return flag, pv
    except Exception:
        pass
    return 0, 1.0


# ---------- main ----------
def main():
    cfg, args = load_cfg()
    offline_src = cfg["data_sources"]["offline_parquet"]

    print(f"[target_drift] config={args.config}")
    print(f"[target_drift] workspace={args.workspace}")
    print(f"[target_drift] prom_metrics={args.prom_metrics}")
    print(f"[target_drift] loading {offline_src}")

    df = read_parquet_maybe_s3(offline_src)
    if df.empty:
        print("[target_drift] ⚠️ no data found")
        write_prom_metrics_atomic(args.prom_metrics, {
            "fraud_target_drift_flag": 0,
            "fraud_target_drift_pvalue": 1.0,
        })
        return

    # Split half/half for reference vs current
    mid = len(df) // 2
    ref, cur = df.iloc[:mid], df.iloc[mid:]

    cm = build_column_mapping(cfg.get("column_mapping"))
    report = Report(metrics=[TargetDriftPreset()])
    report.run(reference_data=ref, current_data=cur, column_mapping=cm)

    out_html = "/opt/airflow/monitoring/dashboards/target_drift.html"
    Path(out_html).parent.mkdir(parents=True, exist_ok=True)
    report.save_html(out_html)
    print(f"[target_drift] ✅ saved HTML → {out_html}")

    flag, pv = extract_target_drift(report.as_dict())
    write_prom_metrics_atomic(args.prom_metrics, {
        "fraud_target_drift_flag": int(flag),
        "fraud_target_drift_pvalue": float(pv),
    })
    print(f"[target_drift] ✅ metrics → {args.prom_metrics}")


if __name__ == "__main__":
    main()
