# airflow/dags/retrain_promote.py
from __future__ import annotations
from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

MODEL_NAME = "fraud_xgb_model"
MLFLOW_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
TRAINING_SCRIPT = "/opt/airflow/training/train_baseline_model.py"
DATA_PATH = "/opt/airflow/data/simulated_training.parquet"
PROMOTE_MIN_DELTA = float(os.getenv("PROMOTE_MIN_DELTA", "0.0"))
MODEL_SERVER_RELOAD_URL = os.getenv("MODEL_SERVER_RELOAD_URL", "http://model_server:9004/v1/reload")

default_args = {
    "owner": "fraud-ml",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="fraud_retrain_promote",
    default_args=default_args,
    start_date=datetime(2025, 10, 1),
    schedule="0 6 * * *",   # 06:00 IST (your Airflow TZ is already Asia/Kolkata)
    catchup=False,
    max_active_runs=1,
    tags=["fraud", "ml", "mlflow"],
) as dag:

    echo_data_path = BashOperator(
        task_id="echo_data_path",
        bash_command=f"echo Using training data at: {DATA_PATH}",
        env={"MLFLOW_TRACKING_URI": MLFLOW_URI},
        do_xcom_push=False,
    )

    train_cand_a = BashOperator(
        task_id="train_cand_a",
        bash_command=(
            "set -euo pipefail; "
            f"python3 {TRAINING_SCRIPT} "
            f"--data {DATA_PATH} "
            "--experiment fraud_baselines "
            f"--model-name {MODEL_NAME} "
            "--register "
            "--write-runid /tmp/run_a.txt "
            "--random_state 7 "
            "--xgb-max-depth 7 --xgb-n-estimators 500 --xgb-lr 0.05 "
            ">/dev/null 2>&1; "
            "cat /tmp/run_a.txt"
        ),
        env={"MLFLOW_TRACKING_URI": MLFLOW_URI},
        do_xcom_push=True,  # captures the run_id
    )

    train_cand_b = BashOperator(
        task_id="train_cand_b",
        bash_command=(
            "set -euo pipefail; "
            f"python3 {TRAINING_SCRIPT} "
            f"--data {DATA_PATH} "
            "--experiment fraud_baselines "
            f"--model-name {MODEL_NAME} "
            "--register "
            "--write-runid /tmp/run_b.txt "
            "--random_state 123 "
            "--xgb-max-depth 4 --xgb-n-estimators 700 --xgb-lr 0.03 "
            ">/dev/null 2>&1; "
            "cat /tmp/run_b.txt"
        ),
        env={"MLFLOW_TRACKING_URI": MLFLOW_URI},
        do_xcom_push=True,
    )

    def pick_best_and_set_challenger(ti, **_):
        from mlflow.tracking import MlflowClient
        client = MlflowClient(tracking_uri=MLFLOW_URI)

        run_id_a = (ti.xcom_pull(task_ids="train_cand_a") or "").strip()
        run_id_b = (ti.xcom_pull(task_ids="train_cand_b") or "").strip()
        assert run_id_a and run_id_b, "Missing run_ids from training tasks."

        def version_and_f1(run_id: str):
            mvs = client.search_model_versions(f"name='{MODEL_NAME}' and run_id='{run_id}'")
            assert mvs, f"No model version for run_id={run_id}"
            ver = max(int(m.version) for m in mvs)
            f1 = float(client.get_run(run_id).data.metrics.get("val_f1_at_0_5", 0.0))
            return ver, f1

        ver_a, f1_a = version_and_f1(run_id_a)
        ver_b, f1_b = version_and_f1(run_id_b)

        cand_ver, cand_f1 = (ver_a, f1_a) if f1_a >= f1_b else (ver_b, f1_b)
        client.set_registered_model_alias(MODEL_NAME, "challenger", str(cand_ver))

        return {
            "ver_a": ver_a, "f1_a": f1_a,
            "ver_b": ver_b, "f1_b": f1_b,
            "cand_ver": cand_ver, "cand_f1": cand_f1,
        }

    choose_and_set_challenger = PythonOperator(
        task_id="choose_and_set_challenger",
        python_callable=pick_best_and_set_challenger,
    )

    def maybe_promote_champion(ti, **_):
        from mlflow.tracking import MlflowClient
        client = MlflowClient(tracking_uri=MLFLOW_URI)

        s = ti.xcom_pull(task_ids="choose_and_set_challenger")
        assert s, "Missing candidate summary."

        cand_ver = int(s["cand_ver"])
        cand_f1 = float(s["cand_f1"])

        champ_mv = client.get_model_version_by_alias(MODEL_NAME, "champion")
        champ_run = client.get_run(champ_mv.run_id)
        champ_f1 = float(champ_run.data.metrics.get("val_f1_at_0_5", 0.0))

        improved = cand_f1 >= champ_f1 + PROMOTE_MIN_DELTA
        if improved:
            client.set_registered_model_alias(MODEL_NAME, "champion", str(cand_ver))
            action = f"PROMOTED champion -> v{cand_ver}"
        else:
            action = "kept existing champion"

        return {
            "cand_ver": cand_ver,
            "cand_f1": cand_f1,
            "champ_ver": int(champ_mv.version),
            "champ_f1": champ_f1,
            "promoted": bool(improved),
            "action": action,
        }

    evaluate_and_promote = PythonOperator(
        task_id="evaluate_and_promote",
        python_callable=maybe_promote_champion,
    )

    reload_model_server = BashOperator(
        task_id="reload_model_server",
        bash_command=f"curl -s -X POST {MODEL_SERVER_RELOAD_URL} || true",
        do_xcom_push=False,
    )

    echo_data_path >> [train_cand_a, train_cand_b] >> choose_and_set_challenger >> evaluate_and_promote >> reload_model_server
