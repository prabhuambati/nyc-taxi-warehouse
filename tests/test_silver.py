
import hashlib
import json

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from lakehouse.silver import (
    split_valid_and_rejected,
    build_trip_key,
    drop_batch_duplicates,
    TRIP_KEY_COLUMNS,
    process_silver_month,
)


ZONES = {100, 101, 200, 201}



def process(table):
    return split_valid_and_rejected(
        table,
        "2026-01",
        ZONES,
        max_distance=100.0,
    )


def test_valid_and_rejected_counts(sample_trips):
    valid, rejected, duplicates = process(sample_trips)

    assert valid.num_rows == 2
    assert rejected.num_rows == 2
    assert duplicates == 0


def test_negative_distance_rejected(sample_trips):
    _, rejected, _ = process(sample_trips)

    reasons = rejected["rejection_reason"].to_pylist()

    assert any("invalid_trip_distance" in r for r in reasons)


def test_negative_fare_rejected(sample_trips):
    _, rejected, _ = process(sample_trips)

    reasons = rejected["rejection_reason"].to_pylist()

    assert any("negative_fare_or_total" in r for r in reasons)


def test_dropoff_before_pickup(sample_trips):
    index = sample_trips.schema.get_field_index(
        "tpep_dropoff_datetime"
    )

    modified = sample_trips.set_column(
        index,
        "tpep_dropoff_datetime",
        pa.array([
            "2026-01-10T09:00:00+00:00",
            "2026-01-10T11:20:00+00:00",
            "2026-01-10T12:20:00+00:00",
            "2026-01-10T13:20:00+00:00",
        ]),
    )

    _, rejected, _ = process(modified)

    reasons = rejected["rejection_reason"].to_pylist()

    assert any("dropoff_not_after_pickup" in r for r in reasons)


def test_pickup_outside_source_month(sample_trips):
    index = sample_trips.schema.get_field_index(
        "tpep_pickup_datetime"
    )

    modified = sample_trips.set_column(
        index,
        "tpep_pickup_datetime",
        pa.array([
            "2026-02-10T10:00:00+00:00",
            "2026-01-10T11:00:00+00:00",
            "2026-01-10T12:00:00+00:00",
            "2026-01-10T13:00:00+00:00",
        ]),
    )

    _, rejected, _ = process(modified)

    reasons = rejected["rejection_reason"].to_pylist()

    assert any("pickup_outside_source_month" in r for r in reasons)


def test_invalid_location_rejected(sample_trips):
    index = sample_trips.schema.get_field_index("PULocationID")

    modified = sample_trips.set_column(
        index,
        "PULocationID",
        pa.array([999, 100, 101, 101]),
    )

    _, rejected, _ = process(modified)

    assert rejected.num_rows >= 1


def test_zero_passenger_is_flagged(sample_trips):
    index = sample_trips.schema.get_field_index("passenger_count")

    modified = sample_trips.set_column(
        index,
        "passenger_count",
        pa.array([0, 1, 2, 2]),
    )

    valid, _, _ = process(modified)

    flags = valid["zero_or_missing_passenger_flag"].to_pylist()

    assert True in flags


def test_trip_key_is_deterministic(sample_trips):
    valid, _, _ = process(sample_trips)

    key_input = valid.drop(["trip_key"])

    first = build_trip_key(key_input)
    second = build_trip_key(key_input)

    assert first["trip_key"].to_pylist() == second["trip_key"].to_pylist()


def test_trip_key_is_stable_across_batches(sample_trips):
    valid, _, _ = process(sample_trips)
    one_trip = valid.slice(0, 1).drop(["trip_key"])
    row = one_trip.select(TRIP_KEY_COLUMNS).to_pylist()[0]
    expected_key = hashlib.sha256(
        json.dumps(row, default=str, separators=(",", ":")).encode("utf-8")
    ).hexdigest()

    expanded = pa.concat_tables([one_trip] * 10_001)
    keyed = build_trip_key(expanded)

    assert keyed["trip_key"][0].as_py() == expected_key
    assert keyed["trip_key"][10_000].as_py() == expected_key


def test_null_distance_is_rejected(sample_trips):
    index = sample_trips.schema.get_field_index("trip_distance")
    modified = sample_trips.set_column(
        index,
        "trip_distance",
        pa.array([None, 5.2, 5.0, 8.0], type=pa.float64()),
    )

    _, rejected, _ = process(modified)

    assert "invalid_trip_distance" in rejected["rejection_reason"][0].as_py()


def test_streaming_rejects_invalid_month_before_opening_bronze(tmp_path):
    with pytest.raises(ValueError, match="Invalid source month: 2026-13"):
        process_silver_month(
            tmp_path / "does-not-exist",
            "2026-13",
            ZONES,
            tmp_path / "metrics.json",
        )


def test_streaming_month_processing_is_idempotent(
    sample_trips,
    tmp_path,
    monkeypatch,
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("lakehouse.silver.SILVER_BATCH_SIZE", 2)
    bronze_path = tmp_path / "bronze"
    metrics_path = tmp_path / "run_metrics" / "2026-01.json"
    bronze_with_cross_batch_duplicate = pa.concat_tables(
        [sample_trips, sample_trips.slice(0, 1)]
    )
    write_deltalake(
        str(bronze_path),
        bronze_with_cross_batch_duplicate,
        partition_by=["source_month"],
    )

    first_metrics = process_silver_month(
        bronze_path,
        "2026-01",
        ZONES,
        metrics_path,
    )
    first_valid_count = DeltaTable("data/silver/trips").to_pyarrow_dataset().count_rows()
    first_rejected_count = DeltaTable(
        "data/silver/trips_rejected"
    ).to_pyarrow_dataset().count_rows()

    second_metrics = process_silver_month(
        bronze_path,
        "2026-01",
        ZONES,
        metrics_path,
    )
    second_valid_count = DeltaTable("data/silver/trips").to_pyarrow_dataset().count_rows()
    second_rejected_count = DeltaTable(
        "data/silver/trips_rejected"
    ).to_pyarrow_dataset().count_rows()

    assert first_metrics == second_metrics
    assert first_metrics == {
        "month": "2026-01",
        "bronze_count": 5,
        "valid_count": 2,
        "rejected_count": 2,
        "duplicates_dropped": 1,
        "rejection_reason_counts": {
            "invalid_trip_distance": 1,
            "negative_fare_or_total": 1,
        },
    }
    assert first_valid_count == second_valid_count == 2
    assert first_rejected_count == second_rejected_count == 2

    with pytest.raises(ValueError, match="No Bronze data found for 2026-02"):
        process_silver_month(
            bronze_path,
            "2026-02",
            ZONES,
            metrics_path,
        )

    assert DeltaTable("data/silver/trips").to_pyarrow_dataset().count_rows() == 2


def test_duplicate_removal(sample_trips):
    valid, _, _ = process(sample_trips)

    duplicated = pa.concat_tables([
        valid,
        valid.slice(0, 1),
    ])

    unique, dropped = drop_batch_duplicates(duplicated)

    assert unique.num_rows == valid.num_rows
    assert dropped == 1
