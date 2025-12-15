#!/usr/bin/env python3
import os
import argparse
import time
import tempfile
from pathlib import Path
import yaml
import pandas as pd

# ---- Evidently imports (compatible across 0.4.x) ----
try:
    from evidently.report import Report
except Exception:  # some builds expose only this
    from evidently import Report
from evidently.metric_preset import DataQualityPreset


# ----------------------------
# Helpers
# ----------------------------
def load_cfg() -> tuple[dict, argparse.Namespace]:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--config",
        default=os.environ.get("MONITORING_CONFIG", "/opt/airflow/monitoring/config/monitoring.yaml"),
        help="Path to monitoring.yaml",
    )
    ap.add_argument(
        "--workspace",
        default=os.environ.get("WORKSPACE", "/opt/airflow/monitoring/workspace"),
        help="Folder for intermediate artifacts",
    )
    ap.add_argument(
        "--prom-metrics",
        # default to a per-job file; your DAG can override to a shared file if desired
        default=os.environ.get("PROM_METRICS", "/opt/airflow/monitoring/metrics/data_quality.prom"),
        help="Prometheus textfile collector path to write (e.g. /opt/airflow/monitoring/metrics/data_quality.prom)",
    )
    args = ap.parse_args()

    with open(args.config, "r") as f:
        return yaml.safe_load(f), args


def read_parquet_maybe_s3(path: str) -> pd.DataFrame:
    """Read local or s3:// parquet (requires s3fs installed for S3)."""
    if path.startswith("s3://"):
        return pd.read_parquet(path)
    p = Path(path)
    if not p.exists():
        # allow config values like /training/... when running inside Airflow
        alt = Path("/opt/airflow") / path.lstrip("/")
        if alt.exists():
            p = alt
        else:
            raise FileNotFoundError(f"Parquet not found: {path} (also tried {alt})")
    return pd.read_parquet(p)


def get_report_block(cfg: dict, name: str) -> dict:
    reports = cfg.get("reports", [])
    if isinstance(reports, dict) and "reports" in reports:
        reports = reports["reports"]
    if not isinstance(reports, list) or not reports:
        raise KeyError("config['reports'] must be a non-empty list")
    for r in reports:
        if r.get("name") == name:
            return r
    # fallback to the last entry if a named block isn't found
    return reports[-1]


def calc_simple_dq_score(df: pd.DataFrame) -> float:
    """
    A simple, version-stable DQ score in [0,1]:
    1 - (mean missing fraction across columns).
    """
    if df.empty:
        return 0.0
    missing_rate = float(df.isna().mean().mean())
    score = max(0.0, min(1.0, 1.0 - missing_rate))
    return score


def write_prom_metrics_atomic(metrics_path: str, metrics: dict) -> None:
    """
    Write Prometheus textfile metrics atomically to avoid duplicates/partial reads.
    One line per metric: "<name> <value>"
    """
    d = Path(metrics_path).parent
    d.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".__prom.", dir=str(d))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            for k, v in metrics.items():
                if isinstance(v, bool):
                    v = 1 if v else 0
                f.write(f"{k} {v}\n")
        os.replace(tmp, metrics_path)  # atomic replace
    except Exception:
        try:
            os.unlink(tmp)
        except Exception:
            pass
        raise


# ----------------------------
# Main
# ----------------------------
def main():
    cfg, args = load_cfg()

    offline_src = cfg["data_sources"]["offline_parquet"]
    dq_block = get_report_block(cfg, "data_quality")

    # default to the dashboards path so Nginx serves it out-of-the-box
    default_html = "/opt/airflow/monitoring/dashboards/last_data_quality.html"
    out_html = dq_block.get("output_html") or default_html

    print(f"[data_quality] config={args.config}")
    print(f"[data_quality] workspace={args.workspace}")
    print(f"[data_quality] prom_metrics={args.prom_metrics}")
    print(f"[data_quality] loading current batch: {offline_src}")

    df = read_parquet_maybe_s3(offline_src)

    # Run Evidently report (even if we compute a simple score, we still produce a rich HTML)
    report = Report(metrics=[DataQualityPreset()])
    report.run(reference_data=None, current_data=df)

    # Save HTML
    Path(args.workspace).mkdir(parents=True, exist_ok=True)
    Path(out_html).parent.mkdir(parents=True, exist_ok=True)
    report.save_html(out_html)
    print(f"[data_quality] ✅ saved HTML → {out_html}")

    # Optionally make it the landing page too
    try:
        idx = Path(out_html).with_name("index.html")
        if Path(out_html) != idx:
            Path(idx).write_bytes(Path(out_html).read_bytes())
    except Exception as e:
        print(f"[data_quality] (non-fatal) index.html copy failed: {e}")

    # --- Metrics ---
    dq_score = calc_simple_dq_score(df)
    metrics = {
        "fraud_data_quality_score": float(dq_score),  # 0..1
        "fraud_dq_row_count": int(len(df)),
        "fraud_dq_missing_rate": float(1.0 - dq_score),
        # A freshness gauge can be added if you have a true ingest timestamp; using "now" as a placeholder:
        "fraud_dq_last_ingest_ts_seconds": int(time.time()),
    }
    write_prom_metrics_atomic(args.prom_metrics, metrics)
    print(f"[data_quality] ✅ updated metrics → {args.prom_metrics}")


if __name__ == "__main__":
    main()
