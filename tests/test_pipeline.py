
import pytest

from deltalake import DeltaTable

from lakehouse.silver import (
    split_valid_and_rejected,
    merge_silver_trips,
    write_rejected_trips,
)


def test_month_rerun_is_idempotent(sample_trips, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    valid, rejected, duplicates = split_valid_and_rejected(
        sample_trips,
        "2026-01",
        {100, 101, 200, 201},
        max_distance=100.0,
    )

    # First run
    merge_silver_trips(valid)
    write_rejected_trips(rejected, "2026-01")

    first_valid = DeltaTable(
        "data/silver/trips"
    ).to_pyarrow_table().num_rows

    first_rejected = DeltaTable(
        "data/silver/trips_rejected"
    ).to_pyarrow_table().num_rows

    # Second run with identical data
    merge_silver_trips(valid)
    write_rejected_trips(rejected, "2026-01")

    second_valid = DeltaTable(
        "data/silver/trips"
    ).to_pyarrow_table().num_rows

    second_rejected = DeltaTable(
        "data/silver/trips_rejected"
    ).to_pyarrow_table().num_rows

    assert first_valid == second_valid
    assert first_rejected == second_rejected

    assert first_valid == valid.num_rows
    assert first_rejected == rejected.num_rows
    assert duplicates == 0
