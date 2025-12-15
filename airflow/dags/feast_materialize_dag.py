#airflow/dags/feast_materialize_dag.py
from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.bash import BashOperator

# Materialize the last hour into Redis
default_args = {"owner": "fraud", "retries": 1, "retry_delay": timedelta(minutes=5)}
DAG_ID = "feast_materialize_hourly"

with DAG(
    DAG_ID,
    default_args=default_args,
    start_date=datetime(2025, 9, 23),
    schedule_interval="0 * * * *",  # at minute 0 every hour
    catchup=False,
    tags=["feast","features"],
) as dag:

    # Adjust repo path to your Feast repo
    FEAST_REPO = os.getenv("FEAST_REPO", "/opt/airflow/dags/../..//features")

    # Last hour window in ISO (Airflow runtime aware)
    mat = BashOperator(
        task_id="materialize_last_hour",
        bash_command=(
            'START=$(date -u -d "1 hour ago" +"%Y-%m-%dT%H:00:00"); '
            'END=$(date -u +"%Y-%m-%dT%H:00:00"); '
            f'cd {FEAST_REPO} && feast materialize $START $END'
        ),
        env={"FEAST_USAGE": "airflow"},
    )
