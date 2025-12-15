#orchestration/dags/daily_feature_build.py
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

def build_features():
    print("Run Spark job to compute features and write to S3...")
    print("Materialize Feast offline->online ...")

with DAG(
    dag_id="daily_feature_build",
    start_date=datetime(2025, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["fraud","features"],
):
    PythonOperator(task_id="build_features", python_callable=build_features)
