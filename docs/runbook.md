# Runbook

## Start the local stack

1. Start the PostgreSQL instance used by the project on port `5433`, with the `airflow` and `taxi_warehouse` databases.
2. Copy `.env.example` to `.env` and set local credentials. Never commit `.env`.
3. Start Airflow with `docker compose up --build -d`.
4. Open `http://localhost:8080`, select `taxi_monthly`, and trigger it with a month such as `2026-01`.

The DAG runs download, Bronze, Silver, reconciliation, PostgreSQL load, dbt build, and the success logger in that order. It has two retries with a five-minute delay. A failure callback appends a JSON record to `airflow/logs/taxi_run_log.jsonl`.

## Verify a run

- Check the task states in the Airflow UI or run `docker compose exec airflow-webserver airflow dags list-runs -d taxi_monthly`.
- Read the task log under `airflow/logs/dag_id=taxi_monthly/`.
- Confirm the run log has the run ID, month, final status, and timestamp.
- Confirm Silver reconciliation passes before accepting the warehouse load.
- For a completed month, check staging/fact row counts and distinct `trip_key` counts in PostgreSQL.
- Check the dbt build output for failed data tests.

## Retry and recovery

- Read the first failing task log before clearing anything; preserve the failed run for diagnosis.
- In the Airflow UI, clear the specific failed task with upstream and downstream selection disabled. Airflow will retry that task; clear downstream tasks separately only if they must run after it succeeds.
- If Silver was interrupted, rerun Silver for the same month. It replaces that month before rebuilding it; run reconciliation before continuing to the PostgreSQL load.
- If a PostgreSQL or dbt step fails, rerun from that task after confirming its input month is complete. Both warehouse loads replace one month, and the fact model deletes the selected month before appending.
- If any real credential was ever committed, rotate it. `.gitignore` does not remove secrets from prior Git commits.

## Observed recovery cases

- The original full-month Silver task was killed with exit code `-9`. Reading the entire Delta month at once also failed with exit code `137`. Silver was converted to bounded Arrow batches and cross-batch key tracking.
- A later Airflow DAG attempt still exited `-9` in Silver. Reducing the Silver batch size from 50,000 to 10,000 rows allowed the next January Airflow Silver task and reconciliation to complete: 3,724,889 Bronze rows, 3,639,656 valid rows, 85,233 rejected rows, zero duplicates dropped.
- Bronze originally loaded the whole Parquet file into memory and an Airflow task exited `-9`. It now reads and writes bounded Parquet batches while replacing only the requested month. The January Bronze task passed on its retry.
- The first dbt month refresh duplicated January because the conditional pre-hook was empty at execution time. A runtime macro now deletes the selected month before append. January was later verified with 3,639,656 rows and 3,639,656 distinct keys.

The portfolio guide also asks for a deliberate wrong-URL failure test followed by a task-only retry. Perform that test in a disposable month/run before declaring the Airflow phase complete; do not change the default TLC URL for a real backfill.
