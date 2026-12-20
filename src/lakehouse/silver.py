import hashlib
import json
import re
import sqlite3
import tempfile
from array import array
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from deltalake import DeltaTable, write_deltalake

COLUMN_RENAME_MAP = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "RatecodeID": "rate_code_id",
    "store_and_fwd_flag": "store_and_fwd_flag",
    "PULocationID": "pickup_location_id",
    "DOLocationID": "dropoff_location_id",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "extra": "extra",
    "mta_tax": "mta_tax",
    "tip_amount": "tip_amount",
    "tolls_amount": "tolls_amount",
    "improvement_surcharge": "improvement_surcharge",
    "total_amount": "total_amount",
    "congestion_surcharge": "congestion_surcharge",
    "Airport_fee": "airport_fee",
    "cbd_congestion_fee": "cbd_congestion_fee",
}


def normalize_and_cast(table: pa.Table) -> pa.Table:
    new_names = [COLUMN_RENAME_MAP.get(name, name.lower()) for name in table.column_names]
    table = table.rename_columns(new_names)

    casts = {
        "vendor_id": pa.int32(),
        "pickup_datetime": pa.timestamp("us", tz="UTC"),
        "dropoff_datetime": pa.timestamp("us", tz="UTC"),
        "passenger_count": pa.int32(),
        "trip_distance": pa.float64(),
        "pickup_location_id": pa.int32(),
        "dropoff_location_id": pa.int32(),
        "payment_type": pa.int32(),
        "fare_amount": pa.float64(),
        "total_amount": pa.float64(),
    }
    for col, target_type in casts.items():
        if col in table.column_names:
            table = table.set_column(
                table.schema.get_field_index(col),
                col,
                pc.cast(table[col], target_type, safe=False),
            )
    return table


TRIP_KEY_COLUMNS = [
    "vendor_id",
    "pickup_datetime",
    "dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "rate_code_id",
    "store_and_fwd_flag",
    "pickup_location_id",
    "dropoff_location_id",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
]


TRIP_KEY_BATCH_SIZE = 10_000
SILVER_BATCH_SIZE = 10_000
SEEN_KEY_INSERT_BATCH_SIZE = 500


def build_trip_key(table: pa.Table) -> pa.Table:
    trip_key_chunks = []
    key_columns = table.select(TRIP_KEY_COLUMNS)

    for offset in range(0, table.num_rows, TRIP_KEY_BATCH_SIZE):
        rows = key_columns.slice(offset, TRIP_KEY_BATCH_SIZE).to_pylist()
        trip_keys = [
            hashlib.sha256(
                json.dumps(
                    row,
                    default=str,
                    separators=(",", ":"),
                ).encode("utf-8")
            ).hexdigest()
            for row in rows
        ]
        trip_key_chunks.append(pa.array(trip_keys, type=pa.string()))

    return table.append_column(
        "trip_key",
        pa.chunked_array(trip_key_chunks, type=pa.string()),
    )



def _month_bounds_utc(source_month: str) -> tuple[datetime, datetime]:
    year_str, month_str = source_month.split("-")
    year, month = int(year_str), int(month_str)
    start = datetime(year, month, 1, tzinfo=timezone.utc)
    if month == 12:
        end = datetime(year + 1, 1, 1, tzinfo=timezone.utc)
    else:
        end = datetime(year, month + 1, 1, tzinfo=timezone.utc)
    return start, end


def split_valid_and_rejected(
    bronze_table: pa.Table,
    source_month: str,
    valid_zone_ids: set[int],
    max_distance: float = 100.0,
) -> tuple[pa.Table, pa.Table, int]:
    table = normalize_and_cast(bronze_table)
    for field in table.schema:
        if str(field.type) == "string_view":
            index = table.schema.get_field_index(field.name)
            table = table.set_column(
                index,
                field.name,
                pc.cast(table[field.name], pa.string()),
            )

    n = table.num_rows
    month_start, month_end = _month_bounds_utc(source_month)

    pickup = table["pickup_datetime"]
    dropoff = table["dropoff_datetime"]
    passengers = (
        table["passenger_count"]
        if "passenger_count" in table.column_names
        else pa.nulls(n, type=pa.int32())
    )
    distances = table["trip_distance"]
    fares = table["fare_amount"]
    totals = table["total_amount"]
    pickup_locations = table["pickup_location_id"]
    dropoff_locations = table["dropoff_location_id"]

    pickup_after_dropoff = pc.invert(
        pc.fill_null(pc.greater(dropoff, pickup), False)
    )
    pickup_outside_month = pc.invert(
        pc.fill_null(
            pc.and_(
                pc.greater_equal(
                    pickup,
                    pa.scalar(month_start, type=pickup.type),
                ),
                pc.less(
                    pickup,
                    pa.scalar(month_end, type=pickup.type),
                ),
            ),
            False,
        )
    )
    invalid_distance = pc.invert(
        pc.fill_null(
            pc.and_(
                pc.greater_equal(distances, 0),
                pc.less_equal(distances, max_distance),
            ),
            False,
        )
    )
    invalid_fare_or_total = pc.invert(
        pc.fill_null(
            pc.and_(
                pc.greater_equal(fares, 0),
                pc.greater_equal(totals, 0),
            ),
            False,
        )
    )
    valid_zone_ids_array = pa.array(
        sorted(valid_zone_ids),
        type=pickup_locations.type,
    )
    unknown_location = pc.invert(
        pc.fill_null(
            pc.and_(
                pc.is_in(
                    pickup_locations,
                    value_set=valid_zone_ids_array,
                ),
                pc.is_in(
                    dropoff_locations,
                    value_set=valid_zone_ids_array,
                ),
            ),
            False,
        )
    )

    reason_conditions = [
        (pickup_after_dropoff, "dropoff_not_after_pickup"),
        (pickup_outside_month, "pickup_outside_source_month"),
        (invalid_distance, "invalid_trip_distance"),
        (invalid_fare_or_total, "negative_fare_or_total"),
        (unknown_location, "unknown_location_id"),
    ]

    invalid_mask = reason_conditions[0][0]
    for condition, _ in reason_conditions[1:]:
        invalid_mask = pc.or_(invalid_mask, condition)

    valid_mask = pc.invert(invalid_mask)
    rejected_mask = pc.invert(valid_mask)

    passenger_flag = pc.or_(
        pc.is_null(passengers),
        pc.fill_null(pc.equal(passengers, 0), False),
    )
    table = table.append_column(
        "zero_or_missing_passenger_flag",
        passenger_flag,
    )

    filtered_reason_conditions = [
        pc.filter(condition, rejected_mask).to_pylist()
        for condition, _ in reason_conditions
    ]
    rejection_reasons = [
        ";".join(
            reason
            for index, (_, reason) in enumerate(reason_conditions)
            if filtered_reason_conditions[index][row_index]
        )
        for row_index in range(pc.sum(pc.cast(rejected_mask, pa.int64())).as_py())
    ]

    valid_table = table.filter(valid_mask)
    rejected_table = table.filter(rejected_mask).append_column(
        "rejection_reason",
        pa.array(rejection_reasons, type=pa.string()),
    )

    valid_table = build_trip_key(valid_table)
    rejected_table = build_trip_key(rejected_table)

    valid_table, duplicates_dropped = drop_batch_duplicates(valid_table)

    return valid_table, rejected_table, duplicates_dropped


def merge_silver_trips(valid_table: pa.Table):
    target_path = "data/silver/trips"

    if not Path(target_path).exists():
        write_deltalake(
            target_path,
            valid_table,
            mode="overwrite",
            partition_by=["source_month"],
        )
        return

    target = DeltaTable(target_path)

    (
        target.merge(
            source=valid_table,
            predicate="target.trip_key = source.trip_key AND target.source_month = source.source_month",
            source_alias="source",
            target_alias="target",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )

def drop_batch_duplicates(table: pa.Table):
    seen: set[str] = set()
    indices = array("q")
    offset = 0

    for key_chunk in table["trip_key"].chunks:
        for index, key in enumerate(key_chunk.to_pylist()):
            if key not in seen:
                seen.add(key)
                indices.append(offset + index)
        offset += len(key_chunk)

    unique_table = table.take(
        pa.array(indices, type=pa.int64())
    )

    duplicates_dropped = table.num_rows - len(indices)

    return unique_table, duplicates_dropped


def _drop_previously_seen_trip_keys(
    table: pa.Table,
    seen_keys: sqlite3.Connection,
) -> tuple[pa.Table, int]:
    keys = table["trip_key"].to_pylist()
    indices = array("q")

    for offset in range(0, len(keys), SEEN_KEY_INSERT_BATCH_SIZE):
        key_batch = keys[offset : offset + SEEN_KEY_INSERT_BATCH_SIZE]
        placeholders = ",".join("(?)" for _ in key_batch)
        inserted_keys = {
            row[0]
            for row in seen_keys.execute(
                "INSERT OR IGNORE INTO seen_trip_keys (trip_key) "
                f"VALUES {placeholders} RETURNING trip_key",
                key_batch,
            )
        }
        indices.extend(
            offset + index
            for index, key in enumerate(key_batch)
            if key in inserted_keys
        )

    seen_keys.commit()
    unique_table = table.take(pa.array(indices, type=pa.int64()))
    return unique_table, table.num_rows - len(indices)


def _delete_month(path: Path, source_month: str) -> None:
    if path.exists():
        DeltaTable(str(path)).delete(
            predicate=f"source_month = '{source_month}'"
        )


def _append_delta_batch(path: Path, table: pa.Table) -> None:
    if not table.num_rows:
        return

    if path.exists():
        write_deltalake(str(path), table, mode="append")
    else:
        write_deltalake(
            str(path),
            table,
            mode="overwrite",
            partition_by=["source_month"],
        )


def process_silver_month(
    bronze_path: str | Path,
    source_month: str,
    valid_zone_ids: set[int],
    metrics_path: str | Path,
) -> dict[str, int | str | dict[str, int]]:
    if re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", source_month) is None:
        raise ValueError(f"Invalid source month: {source_month}")
    _month_bounds_utc(source_month)

    bronze_delta = DeltaTable(str(bronze_path))
    bronze_dataset = bronze_delta.to_pyarrow_dataset()
    source_filter = ds.field("source_month") == source_month
    if not list(bronze_dataset.get_fragments(filter=source_filter)):
        raise ValueError(f"No Bronze data found for {source_month}.")

    scanner = bronze_dataset.scanner(
        filter=source_filter,
        batch_size=SILVER_BATCH_SIZE,
        batch_readahead=1,
        fragment_readahead=1,
        use_threads=False,
    )

    valid_path = Path("data/silver/trips")
    rejected_path = Path("data/silver/trips_rejected")
    _delete_month(valid_path, source_month)
    _delete_month(rejected_path, source_month)

    bronze_count = 0
    valid_count = 0
    rejected_count = 0
    duplicates_dropped = 0
    rejection_reason_counts: dict[str, int] = {}

    with tempfile.TemporaryDirectory(prefix="nyc-taxi-seen-") as temp_dir:
        seen_keys = sqlite3.connect(Path(temp_dir) / "seen_trip_keys.sqlite")
        try:
            seen_keys.execute("PRAGMA journal_mode=OFF")
            seen_keys.execute("PRAGMA synchronous=OFF")
            seen_keys.execute("PRAGMA cache_size=-65536")
            seen_keys.execute(
                "CREATE TABLE seen_trip_keys (trip_key TEXT PRIMARY KEY) "
                "WITHOUT ROWID"
            )

            for batch in scanner.to_batches():
                bronze_batch = pa.Table.from_batches([batch])
                bronze_count += bronze_batch.num_rows
                valid, rejected, batch_duplicates = split_valid_and_rejected(
                    bronze_batch,
                    source_month,
                    valid_zone_ids,
                )
                valid, cross_batch_duplicates = _drop_previously_seen_trip_keys(
                    valid,
                    seen_keys,
                )
                duplicates_dropped += (
                    batch_duplicates + cross_batch_duplicates
                )
                valid_count += valid.num_rows
                rejected_count += rejected.num_rows
                for reason_list in rejected["rejection_reason"].to_pylist():
                    for reason in reason_list.split(";"):
                        rejection_reason_counts[reason] = (
                            rejection_reason_counts.get(reason, 0) + 1
                        )

                _append_delta_batch(valid_path, valid)
                _append_delta_batch(rejected_path, rejected)
        finally:
            seen_keys.close()

    metrics = {
        "month": source_month,
        "bronze_count": bronze_count,
        "valid_count": valid_count,
        "rejected_count": rejected_count,
        "duplicates_dropped": duplicates_dropped,
        "rejection_reason_counts": dict(sorted(rejection_reason_counts.items())),
    }

    metrics_file = Path(metrics_path)
    metrics_file.parent.mkdir(parents=True, exist_ok=True)
    metrics_file.write_text(json.dumps(metrics, indent=2))

    return metrics


def write_silver(
    valid_table: pa.Table,
    rejected_table: pa.Table,
    source_month: str,
) -> None:

    valid_path = (
        Path("data/silver/valid/yellow_tripdata")
        / f"source_month={source_month}"
    )

    rejected_path = (
        Path("data/silver/rejected/yellow_tripdata")
        / f"source_month={source_month}"
    )

    valid_path.mkdir(parents=True, exist_ok=True)
    rejected_path.mkdir(parents=True, exist_ok=True)

    pq.write_table(
        valid_table,
        valid_path / "part-000.parquet",
        compression="snappy",
    )

    pq.write_table(
        rejected_table,
        rejected_path / "part-000.parquet",
        compression="snappy",
    )

    print(f"Valid records saved: {valid_path}")
    print(f"Rejected records saved: {rejected_path}")

def write_rejected_trips(rejected_table: pa.Table, source_month: str):
    target_path = "data/silver/trips_rejected"

    if not Path(target_path).exists():
        write_deltalake(
            target_path,
            rejected_table,
            mode="overwrite",
            partition_by=["source_month"],
        )
    else:
        write_deltalake(
            target_path,
            rejected_table,
            mode="overwrite",
            predicate=f"source_month = '{source_month}'",
        )


if __name__ == "__main__":
    import argparse
    import csv

    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    args = parser.parse_args()

    bronze_path = "data/bronze/yellow_tripdata"

    with open("data/taxi_zone_lookup.csv", newline="") as f:
        valid_zone_ids = {
            int(row["LocationID"])
            for row in csv.DictReader(f)
        }

    metrics = process_silver_month(
        bronze_path,
        args.month,
        valid_zone_ids,
        Path("data/run_metrics") / f"{args.month}.json",
    )

    print(f"Silver processing completed for {args.month}")
    print(f"Bronze: {metrics['bronze_count']}")
    print(f"Valid: {metrics['valid_count']}")
    print(f"Rejected: {metrics['rejected_count']}")
    print(f"Duplicates dropped: {metrics['duplicates_dropped']}")
    print(f"Rejected by reason: {metrics['rejection_reason_counts']}")
    print(f"Metrics saved: data/run_metrics/{args.month}.json")