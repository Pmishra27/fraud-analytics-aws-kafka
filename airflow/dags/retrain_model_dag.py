#airflow/dags/retrain_model_dag.py
# -*- coding: utf-8 -*-
"""
Weekly model retraining pipeline
Steps:
  1) prepare_training_data.py
  2) train.py (logs to MLflow, can register)
  3) smoke_test_model.py
  4) promote_if_better.py (compare metrics & promote)
"""

from datetime import timedelta
import os
import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

TZ = "Asia/Kolkata"
LOCAL_TZ = pendulum.timezone(TZ)

DEFAULT_ARGS = {
    "owner": "mlops",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}

# Absolute paths (inside Airflow containers)
TRAIN_ROOT = "/opt/airflow/training"
TESTS_ROOT = "/opt/airflow/tests"

# External services
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")

COMMON_ENV = {
    "TZ": TZ,
    "MLFLOW_TRACKING_URI": MLFLOW_TRACKING_URI,
    # Add cloud creds if needed by training scripts
    # "AWS_ACCESS_KEY_ID": "",
    # "AWS_SECRET_ACCESS_KEY": "",
    # "AWS_DEFAULT_REGION": "ap-south-1",
}

with DAG(
    dag_id="model_retrain_weekly",
    description="Weekly model retraining & promotion via MLflow",
    default_args=DEFAULT_ARGS,
    start_date=pendulum.datetime(2025, 9, 23, tz=LOCAL_TZ),
    schedule="0 3 * * 1",    # Mondays 03:00 IST
    catchup=False,
    tags=["mlflow", "training"],
) as dag:

    prepare = BashOperator(
        task_id="prepare_data",
        bash_command=f"""
            set -euo pipefail
            echo "[retrain] prepare_data: $(date -u)"
            python -u {TRAIN_ROOT}/prepare_training_data.py
        """,
        env=COMMON_ENV,
    )

    train = BashOperator(
        task_id="train_xgb",
        bash_command=f"""
            set -euo pipefail
            echo "[retrain] train_xgb: $(date -u)"
            python -u {TRAIN_ROOT}/train.py \
              --autolog 1 \
              --register 1 \
              --stage Staging
        """,
        env=COMMON_ENV,
    )

    smoke = BashOperator(
        task_id="smoke_test_model",
        bash_command=f"""
            set -euo pipefail
            echo "[retrain] smoke_test_model: $(date -u)"
            python -u {TESTS_ROOT}/smoke_test_model.py
        """,
        env=COMMON_ENV,
    )

    promote = BashOperator(
        task_id="promote_if_better",
        bash_command=f"""
            set -euo pipefail
            echo "[retrain] promote_if_better: $(date -u)"
            python -u {TRAIN_ROOT}/promote_if_better.py --stage Production
        """,
        env=COMMON_ENV,
    )

    prepare >> train >> smoke >> promote
