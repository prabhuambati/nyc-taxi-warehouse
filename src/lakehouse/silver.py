from datetime import datetime, timezone
from pathlib import Path
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from deltalake import DeltaTable
import hashlib
import json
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


def build_trip_key(table: pa.Table) -> pa.Table:
    columns = table.select(TRIP_KEY_COLUMNS).to_pylist()

    trip_keys = []

    for row in columns:
        serialized = json.dumps(row,default=str,separators=(",", ":"),)

        key = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
        trip_keys.append(key)

    return table.append_column(
        "trip_key",
        pa.array(trip_keys, type=pa.string()),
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
) -> tuple[pa.Table, pa.Table]:
    table = normalize_and_cast(bronze_table)
    n = table.num_rows
    month_start, month_end = _month_bounds_utc(source_month)

    pickup = table["pickup_datetime"].to_pylist()
    dropoff = table["dropoff_datetime"].to_pylist()
    passengers = table["passenger_count"].to_pylist() if "passenger_count" in table.column_names else [None] * n
    distances = table["trip_distance"].to_pylist()
    fares = table["fare_amount"].to_pylist()
    totals = table["total_amount"].to_pylist()
    pu_locs = table["pickup_location_id"].to_pylist()
    do_locs = table["dropoff_location_id"].to_pylist()

    passenger_flag: list[bool] = []
    reasons_per_row: list[str] = []
    is_valid: list[bool] = []

    for i in range(n):
        reasons: list[str] = []

        pax = passengers[i]
        passenger_flag.append(pax is None or pax == 0)

        pu, do = pickup[i], dropoff[i]
        if pu is None or do is None or not (do > pu):
            reasons.append("dropoff_not_after_pickup")

        if pu is None or not (month_start <= pu < month_end):
            reasons.append("pickup_outside_source_month")

        dist = distances[i]
        if dist is None or dist < 0 or dist > max_distance:
            reasons.append("invalid_trip_distance")

        fare, total = fares[i], totals[i]
        if fare is None or total is None or fare < 0 or total < 0:
            reasons.append("negative_fare_or_total")

        pu_id, do_id = pu_locs[i], do_locs[i]
        if pu_id is None or do_id is None or pu_id not in valid_zone_ids or do_id not in valid_zone_ids:
            reasons.append("unknown_location_id")

        if reasons:
            is_valid.append(False)
            reasons_per_row.append(";".join(reasons))
        else:
            is_valid.append(True)
            reasons_per_row.append("")

    table = table.append_column(
        "zero_or_missing_passenger_flag",
        pa.array(passenger_flag, type=pa.bool_()),
    )
    table = table.append_column(
        "rejection_reason",
        pa.array(reasons_per_row, type=pa.string()),
    )

    valid_mask = pa.array(is_valid, type=pa.bool_())
    rejected_mask = pc.invert(valid_mask)
    
    for field in table.schema:
        if str(field.type) == "string_view":
            idx = table.schema.get_field_index(field.name)
            table = table.set_column(
            idx,
            field.name,
            pc.cast(table[field.name], pa.string())
        )
            
    for field in table.schema:
        print(field.name, field.type)

    valid_table = table.filter(valid_mask).drop(["rejection_reason"])
    rejected_table = table.filter(rejected_mask)
    
    valid_table=build_trip_key(valid_table)
    rejected_table=build_trip_key(rejected_table)
    
    valid_table,duplicates_dropped=drop_batch_duplicates(valid_table)
    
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
    keys = table["trip_key"].to_pylist()

    seen = set()
    indices = []

    for i, key in enumerate(keys):
        if key not in seen:
            seen.add(key)
            indices.append(i)

    unique_table = table.take(
        pa.array(indices, type=pa.int64())
    )

    duplicates_dropped = len(keys) - len(indices)

    return unique_table, duplicates_dropped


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