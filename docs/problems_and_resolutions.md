# NYC Taxi Lakehouse: problems and resolutions

This report records issues evidenced by project tests, task logs, or database checks. It does not treat an unverified hypothesis as a root cause.

## Pipeline and development issues

### Monthly rejected-row counts

**Measured:** the successful January Silver rerun processed 3,724,889 Bronze rows and wrote 3,639,656 valid rows plus 85,233 rejected rows; no duplicates were dropped. Reason matches were 45,070 `dropoff_not_after_pickup`, 40,002 `negative_fare_or_total`, 162 `invalid_trip_distance`, and 7 `pickup_outside_source_month`. The reason totals exceed rejected rows by 8 because some trips had multiple reason codes.

The completed February run processed 3,399,866 Bronze rows into 3,331,781 valid rows and 68,085 rejects. It dropped no duplicates; reason-match counts were 40,598 dropoff-time, 27,304 fare/total, 172 distance, and 16 source-month violations.

The completed March run processed 3,952,451 Bronze rows into 3,881,830 valid rows and 70,621 rejects. It dropped no duplicates; reason-match counts were 49,133 dropoff-time, 21,317 fare/total, 161 distance, and 19 source-month violations.

### Tests could not import `lakehouse`

**Observed:** pytest collection failed when the `src` directory was not on Python's import path.

**Resolution:** the Makefile test target now sets `PYTHONPATH=src`. The project virtual environment is required because the system Python did not have `deltalake`. The latest full local suite passed 19 tests.

### Pytest discovery ran a full-data merge script

**Observed:** default pytest discovery imported the root-level `test_silver_merge.py`, which executes a production-size Delta merge at module import instead of defining test cases. The routine test command spent over eight minutes in this data-writing check.

**Resolution:** `pytest.ini` restricts normal discovery to `tests/`. The 19 unit and regression tests pass through `make test`; the full-data script remains separate and should be run only when intentionally validating local Delta data.

### One-off inspection required missing `pandas`

**Observed:** an inspection command raised `ModuleNotFoundError: No module named 'pandas'`.

**Resolution:** pandas is not a pipeline dependency. Inspect Delta data through PyArrow, for example `DeltaTable(path).to_pyarrow_table()`, or install pandas only when a specific analysis needs it.

### Delta transaction log looked like invalid JSON

**Observed:** an editor reported “End of file expected” while opening a Delta `_delta_log/*.json` file.

**Resolution:** Delta transaction log files are newline-delimited JSON, not one JSON document. The editor diagnostic does not mean the transaction log is malformed.

### Bronze Parquet reads exceeded task memory

**Observed:** an Airflow Bronze attempt exited with code `-9`. The prior implementation loaded the entire monthly Parquet file into one Arrow table.

**Resolution:** Bronze now iterates over 50,000-row Parquet batches. Month replacement happens on the first batch and later batches append to the same Delta table; a focused test verifies month isolation and rerun replacement. The January Airflow Bronze retry completed successfully.

### Silver month processing exceeded Airflow memory

**Observed:** earlier Airflow Silver attempts exited with code `-9`; a whole-month materialization attempt exited with code `137`. A manual full-size streaming run completed and reconciled, but a later Airflow task still exited `-9` with 50,000-row batches.

**Resolution:** Silver processes a filtered Arrow dataset in batches, deduplicates keys across batches using temporary SQLite, and now defaults to 10,000 rows per batch. The January 10,000-row Airflow Silver task and reconciliation completed successfully with 3,639,656 valid rows, 85,233 rejects, and no duplicates dropped. The subsequent complete January DAG run, PostgreSQL load, and dbt build also succeeded.

### A Bronze Parquet file was temporarily missing

**Observed:** two earlier Bronze attempts logged `FileNotFoundError`; a later retry succeeded in that DAG run.

**Resolution:** the available logs do not establish the cause. Check the task working directory, download task result, and mounted `data/` volume before retrying.

### PostgreSQL connection was refused during an earlier dbt check

**Observed:** an earlier connection attempt used `localhost:5433` and was refused.

**Resolution:** the Airflow container profile uses `host.docker.internal:5433`, where the local PostgreSQL service is exposed. Verify that PostgreSQL is running and that the same host/port is used by the process making the connection.

### dbt starter model test failed

**Observed:** a starter example model's `not_null` test failed; project fact and mart tests passed.

**Resolution:** dbt starter example models were disabled in `dbt_project.yml`; the project models and their tests are kept enabled.

### Incremental fact refresh scanned the full table

**Observed:** an incremental build attempted a full-table key delete, ran for about 20 minutes, and was canceled.

**Resolution:** the fact model now filters to a required month variable and deletes only that month before appending.

### First month-scoped refresh duplicated trips

**Observed:** January's fact table reached 7,279,312 rows but only 3,639,656 distinct keys.

**Cause:** a conditional pre-hook was empty because `is_incremental()` was evaluated during model parsing.

**Resolution:** the fact model calls a runtime macro that deletes the requested month before insertion. The subsequent January refresh was verified at 3,639,656 rows and 3,639,656 distinct keys; the dependent mart rebuilt, and the then-current 15 dbt tests passed.

### Payment-type accepted values omitted code zero

**Observed:** querying the existing January fact table returned payment type keys `0` through `4`.

**Resolution:** the new dbt accepted-values checks include codes `0` through `6`, rather than rejecting an observed code. The current dimension labels codes not explicitly named in its `CASE` expression as `Other`.

### Rejection mart initially grouped multi-rule rows together

**Observed:** the first rejection mart summed to 85,233, the rejected-row total, instead of counting each applicable reason separately.

**Cause:** Silver stores multiple rejection reasons for one trip as a semicolon-separated string.

**Resolution:** the mart now splits the string into individual reason codes before grouping. Its four January reason counts sum to 85,241 matches: 45,070 dropoff-time violations, 40,002 fare/total violations, 162 distance violations, and 7 source-month violations. This exceeds the rejected-row count because 8 rows have multiple reasons.

### `.env` had been committed historically

**Observed:** Git history shows `.env` was committed during initial setup and removed later. It is ignored in the current worktree.

**Resolution:** keep `.env` out of commits, use `.env.example` for placeholders, and rotate any real credentials that were ever present. `.gitignore` does not remove secrets from old commits.

### Metabase initialization competed for Docker memory

**Observed:** Metabase v0.52.9 ran under emulation on this ARM64 host, consumed about 1.1 GiB, and spent extended time initializing its embedded H2 database and syncing bundled sample content. Its health endpoint remained at `initializing` progress 0.7 while that work continued.

**Mitigation:** Metabase was paused during the large Airflow backfills to leave memory for Spark and Silver processing, then restarted after those runs. Its persistent volume was retained; after restart, initialization completed and `/api/health` returned `ok`. Keep it paused during future large loads if memory pressure returns. First-admin setup, the PostgreSQL connection, and saved dashboard cards are still pending; no dashboard completion is claimed.

## Current validation limits

- Complete January (`manual__silver_10k_20261220`), February (`manual__2026-12-20T10:56:36+00:00`), and March (`manual__2026-12-20T11:18:12+00:00`) Airflow runs succeeded. All three passed reconciliation and PostgreSQL loading; each full dbt build passed 48/48 nodes, including 39 data tests. Per-month fact row counts matched accepted Silver rows, with all trip keys unique. The full Python suite passed 19 tests and Ruff passed.
- Measured whole-DAG durations were 15m26s for January, 20m51s for February, and 15m27s for March. These distinct monthly workloads are not controlled repeat performance trials; the guide's repeated benchmark experiments remain incomplete.
- Task-only recovery from a deliberate wrong-URL failure has not been verified.
- The new CI workflow must pass on a pull request before claiming GitHub CI is green.
- Metabase health is `ok`. First-admin setup, the PostgreSQL connection, saved dashboard cards, and screenshots remain unverified.
