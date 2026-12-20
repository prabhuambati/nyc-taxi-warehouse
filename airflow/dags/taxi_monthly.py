
from datetime import datetime, timedelta
from pathlib import Path
import json

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


LOG_FILE = Path("/opt/airflow/logs/taxi_run_log.jsonl")


def write_run_log(status, context):
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)

    record = {
        "dag_id": context["dag"].dag_id,
        "run_id": context["run_id"],
        "month": context["params"].get("month"),
        "status": status,
        "timestamp": datetime.now().isoformat(),
    }

    with LOG_FILE.open("a") as file:
        file.write(json.dumps(record) + "\n")


def success_log(**context):
    write_run_log("success", context)


def failure_log(context):
    write_run_log("failure", context)


default_args = {
    "owner": "lakehouse",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="taxi_monthly",
    default_args=default_args,
    description="Monthly NYC Taxi Lakehouse pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"month": "2026-01"},
    on_failure_callback=failure_log,
    tags=["nyc-taxi", "lakehouse"],
) as dag:

    download = BashOperator(
        task_id="download",
        bash_command="python -m lakehouse.ingest --month '{{ params.month }}'",
        cwd="/opt/airflow",
    )

    bronze = BashOperator(
        task_id="bronze",
        bash_command="python -m lakehouse.bronze --month '{{ params.month }}'",
        cwd="/opt/airflow",
    )

    silver = BashOperator(
        task_id="silver",
        bash_command="python -m lakehouse.silver --month '{{ params.month }}'",
        cwd="/opt/airflow",
    )

    reconcile = BashOperator(
        task_id="reconcile",
        bash_command="python -m lakehouse.quality --month '{{ params.month }}'",
        cwd="/opt/airflow",
    )

    load_postgres = BashOperator(
        task_id="load_postgres",
        bash_command="python -m lakehouse.load_postgres --month '{{ params.month }}'",
        cwd="/opt/airflow",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "dbt build "
            "--project-dir /opt/airflow/nyc_taxi_dbt "
            """--vars '{"month": "{{ params.month }}"}'"""
        ),
        cwd="/opt/airflow",
    )

    run_log = PythonOperator(
        task_id="write_run_log",
        python_callable=success_log,
    )

    download >> bronze >> silver >> reconcile
    reconcile >> load_postgres >> dbt_build >> run_log
