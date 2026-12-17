
import pyarrow as pa
import pytest

from lakehouse.silver import (
    split_valid_and_rejected,
    build_trip_key,
    drop_batch_duplicates,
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


def test_duplicate_removal(sample_trips):
    valid, _, _ = process(sample_trips)

    duplicated = pa.concat_tables([
        valid,
        valid.slice(0, 1),
    ])

    unique, dropped = drop_batch_duplicates(duplicated)

    assert unique.num_rows == valid.num_rows
    assert dropped == 1
