#orchestration/dags/weekly_train_register.py
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import subprocess, sys, os

def train_and_register():
    # Assumes credentials are available (e.g., MWAA with appropriate role)
    subprocess.check_call([sys.executable, "training/train.py"])

with DAG(
    dag_id="weekly_train_register",
    start_date=datetime(2025, 1, 1),
    schedule="@weekly",
    catchup=False,
    default_args={"retries": 0},
    tags=["fraud","ml"],
):
    PythonOperator(task_id="train_register", python_callable=train_and_register)
