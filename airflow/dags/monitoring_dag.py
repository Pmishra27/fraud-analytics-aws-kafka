#airflow/dags/monitoring_dag.py
from datetime import timedelta
import os
import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

TZ = "Asia/Kolkata"
LOCAL_TZ = pendulum.timezone(TZ)

DEFAULT_ARGS = {
    "owner": "monitoring",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

MON_ROOT   = "/opt/airflow/monitoring"
JOBS       = f"{MON_ROOT}/jobs"
WORKSPACE  = f"{MON_ROOT}/workspace"
PROM_DIR   = f"{MON_ROOT}/metrics"   # per-job .prom files live here

COMMON_ENV = {
    "TZ": TZ,
    "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", ""),
    "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", ""),
    "AWS_DEFAULT_REGION": os.getenv("AWS_DEFAULT_REGION", "ap-south-1"),
    "AWS_SESSION_TOKEN": os.getenv("AWS_SESSION_TOKEN", ""),
}

def job(pyfile: str, task_id: str, prom_name: str):
    return BashOperator(
        task_id=task_id,
        bash_command=f"""
        set -euo pipefail
        mkdir -p {PROM_DIR}
        python -u {pyfile} \
          --workspace {WORKSPACE} \
          --prom-metrics {PROM_DIR}/{prom_name}
        """,
        env=COMMON_ENV,
    )

# ---------------- Hourly ----------------
with DAG(
    dag_id="monitoring_hourly",
    description="Hourly monitoring: offline drift + online parity checks",
    default_args=DEFAULT_ARGS,
    start_date=pendulum.datetime(2025, 9, 23, tz=LOCAL_TZ),
    schedule="15 * * * *",
    catchup=False,
    tags=["evidently", "monitoring"],
) as dag_hourly:
    offline_drift = job(f"{JOBS}/offline_drift_report.py", "offline_drift_report", "offline_drift.prom")
    online_parity = job(f"{JOBS}/online_parity_check.py", "online_parity_check", "online_parity.prom")
    offline_drift >> online_parity

# ---------------- Daily ----------------
with DAG(
    dag_id="monitoring_daily",
    description="Daily monitoring: data quality + target drift reports",
    default_args=DEFAULT_ARGS,
    start_date=pendulum.datetime(2025, 9, 23, tz=LOCAL_TZ),
    schedule="0 2 * * *",  # 2 AM IST
    catchup=False,
    tags=["evidently", "monitoring"],
) as dag_daily:
    data_quality = job(f"{JOBS}/data_quality_report.py", "data_quality_report", "data_quality.prom")
    target_drift = job(f"{JOBS}/target_drift_report.py", "target_drift_report", "target_drift.prom")
    data_quality >> target_drift

# ---------------- Debug (every 5 minutes) ----------------
with DAG(
    dag_id="monitoring_debug",
    description="Debug Evidently jobs quickly (every 5 minutes)",
    default_args=DEFAULT_ARGS,
    start_date=pendulum.datetime(2025, 9, 29, tz=LOCAL_TZ),
    schedule="*/5 * * * *",
    catchup=False,
    tags=["debug", "evidently"],
) as dag_debug:
    debug_quality = job(f"{JOBS}/data_quality_report.py", "data_quality_report", "data_quality.prom")
