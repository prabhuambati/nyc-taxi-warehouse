# NYC Taxi Lakehouse

[![CI](https://github.com/prabhuambati/nyc-taxi-warehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/prabhuambati/nyc-taxi-warehouse/actions/workflows/ci.yml)

A monthly batch pipeline for NYC TLC yellow taxi data:

1. Download Parquet files and record their SHA-256 checksums in a manifest.
2. Write source-month partitions to a Bronze Delta table.
3. Validate and normalize trips into Silver Delta tables, keeping reason-coded rejects and run metrics.
4. Load Silver data into PostgreSQL and build the dbt dimensions, fact, and daily zone mart.
5. Orchestrate the stages with a manually triggered Airflow DAG.

![NYC Taxi Lakehouse architecture](docs/architecture.svg)

## Requirements

- Python with the packages in `requirements.txt`
- Docker Compose
- PostgreSQL reachable at `host.docker.internal:5433`, with `airflow` and `taxi_warehouse` databases
- A local `.env` containing `POSTGRES_USER`, `POSTGRES_PASSWORD`, and `AIRFLOW_ADMIN_PASSWORD`

The Compose file starts Airflow; it expects PostgreSQL to be running separately. Copy `.env.example` to `.env` and replace the placeholder values. Never commit `.env`.

## Run locally

Run commands from the repository root. Create and activate a virtual environment and install the requirements before running tests; the test target sets `PYTHONPATH=src` for the `lakehouse` package.

Pytest discovery is limited to `tests/`. The root-level `test_silver_merge.py` is a manual, full-data integration check that rewrites the local Silver Delta files; it is intentionally excluded from the routine unit-test run.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
test -f .env || cp .env.example .env
make test
```

Run one month through the lakehouse stages:

```bash
PYTHONPATH=src python -m lakehouse.ingest --month 2026-01
PYTHONPATH=src python -m lakehouse.bronze --month 2026-01
PYTHONPATH=src python -m lakehouse.silver --month 2026-01
PYTHONPATH=src python -m lakehouse.quality --month 2026-01
```

For a direct host-side PostgreSQL load, export the connection settings from `.env` first:

```bash
set -a
source .env
set +a
export PGHOST=localhost PGPORT=5433 PGDATABASE=taxi_warehouse
export PGUSER="$POSTGRES_USER" PGPASSWORD="$POSTGRES_PASSWORD"
PYTHONPATH=src python -m lakehouse.load_postgres --month 2026-01
```

Build the warehouse models from the Airflow webserver container:

```bash
docker compose exec airflow-webserver \
  dbt build --project-dir /opt/airflow/nyc_taxi_dbt \
  --vars '{"month": "2026-01"}'
```

Start Airflow and Metabase with `docker compose up --build -d`, then open `http://localhost:8080` and trigger `taxi_monthly` with a `month` parameter such as `2026-01`. The DAG has no automatic schedule. Its database and warehouse connection settings are read from `.env`.

Open Metabase at `http://localhost:3000`. During first-time setup, add a PostgreSQL database using host `host.docker.internal`, port `5433`, database `taxi_warehouse`, and the local credentials in `.env`. The dashboard queries and metric definitions are in `docs/dashboard_queries.sql` and `docs/metrics.md`.

## Current project status

- **Ingestion and Bronze:** implemented; complete Airflow runs downloaded and wrote January (3,724,889 rows), February (3,399,866), and March (3,952,451).
- **Silver and reconciliation:** January produced 3,639,656 valid rows and 85,233 rejects; February 3,331,781 valid and 68,085 rejected; March 3,881,830 valid and 70,621 rejected. All three reconciled with zero duplicates dropped. Silver uses 10,000-row Arrow batches and a temporary SQLite index for cross-batch deduplication.
- **PostgreSQL and dbt:** all three months were loaded. Each monthly fact row count matched its accepted Silver count and `trip_key`s were unique. Each monthly `dbt build` passed 48/48 nodes, including 39 data tests. The January `mart_daily_zone_trips` contained 7,546 rows.
- **Airflow:** the `taxi_monthly` DAG is discoverable with no import errors. Complete January–March runs passed all tasks. The deliberate wrong-URL/task-only recovery exercise remains pending.
- **CI:** a GitHub Actions workflow runs Ruff, Python tests, and a sample PostgreSQL/dbt build. It has not yet been confirmed green on GitHub.
- **Dashboard:** Metabase, weekday/hour and rejection marts, query examples, and metric definitions are included. Metabase is healthy at `http://localhost:3000`; first-admin setup, warehouse connection, and dashboard screenshots remain pending. On this ARM64 host, keep Metabase paused during large pipeline runs to limit memory pressure.
- **Performance and backfill:** the three-month backfill is complete. Airflow wall-clock durations were about 15m26s (January), 20m51s (February), and 15m27s (March). These are separate month runs, not three controlled repeats of one performance experiment.

## Problems observed and resolutions

- **Pytest could not import `lakehouse`:** tests initially failed collection when `src` was not on the Python import path. The `make test` target now supplies `PYTHONPATH=src`; activate the project virtual environment so `python3` uses the installed dependencies. The full Python suite passed: 19 tests.
- **`pandas` was missing in the active virtual environment:** a one-off command importing pandas could not run. The project pipeline uses PyArrow/Delta and does not require pandas; use `DeltaTable(...).to_pyarrow_table()` for inspection, or install pandas only if a workflow specifically needs it.
- **“End of file expected” on a Delta log:** `_delta_log/*.json` files are newline-delimited JSON, with one JSON object per line. A standard single-document JSON editor may flag later lines; the Delta transaction log is not malformed, and its lines must not be wrapped in an array.
- **Airflow could not initially find the Bronze Parquet file:** two Bronze attempts logged `FileNotFoundError` for the January file, and a later retry succeeded in the same DAG run. The logs do not establish why the file was temporarily unavailable; check the task working directory and mounted `data/` volume if this recurs.
- **PostgreSQL connection refused during an earlier dbt check:** that attempt used `localhost:5433`. The container profile targets `host.docker.internal:5433`, where the local PostgreSQL service is exposed; the current dbt test run connected successfully.
- **A starter dbt test failed:** an earlier run showed the starter model's `not_null` test failing while the project fact and mart tests passed. The starter example models are disabled in `dbt_project.yml`; the subsequent dbt run found only project models and all 15 data tests passed.
- **Airflow Silver task was killed:** earlier attempts exited with code `-9` while processing January; a whole-month materialization also exited with code 137. Silver now scans filtered Arrow data in 10,000-row batches and uses a temporary SQLite index to deduplicate keys across batches. The complete January Airflow run and reconciliation succeeded.
- **dbt rebuilt the entire fact on an incremental run:** the model had no month filter; an attempted build therefore spent 20 minutes in a full-table key delete and was canceled. `fact_trip` now requires a month variable on incremental runs, deletes that month's existing rows, and appends the rebuilt month.
- **The first month-scoped dbt refresh duplicated January trips:** the conditional delete hook was empty because `is_incremental()` was evaluated while dbt parsed the model. A runtime macro now evaluates the hook when dbt executes the model. The January fact was refreshed and verified at 3,639,656 rows and distinct keys, its dependent mart was rebuilt, and `dbt build --select fact_trip+` passed all 15 data tests.
- **Recovery after an interrupted Silver run:** Silver clears the target month before rebuilding it, so a failed run may leave that month incomplete. Rerun Silver for the same month and verify reconciliation before continuing to the PostgreSQL load; the Airflow dependency chain prevents downstream tasks from running after a Silver failure.
- **Environment file hygiene:** `.env` is ignored now, but repository history shows it was committed in the initial setup and removed in a later commit. `.gitignore` does not erase old commits. Rotate any real credentials that were in that file; remove secrets from Git history if required before making the repository public.

Complete January (`manual__silver_10k_20261220`), February (`manual__2026-12-20T10:56:36+00:00`), and March (`manual__2026-12-20T11:18:12+00:00`) DAG runs succeeded end to end. The guide's deliberate wrong-URL/task-only recovery exercise remains pending.

## Project documentation

- [Runbook](docs/runbook.md)
- [Problems and resolutions report (PDF)](docs/problems_and_resolutions.pdf)
- [Problems and resolutions report (Markdown)](docs/problems_and_resolutions.md)
- [Data dictionary](docs/data_dictionary.md)
- [Dashboard metrics](docs/metrics.md)
- [Dashboard queries](docs/dashboard_queries.sql)
