import csv
from deltalake import DeltaTable
from lakehouse.quality import check_reconciliation
from lakehouse.silver import (
    split_valid_and_rejected,
    merge_silver_trips,
    write_rejected_trips
)

with open("data/taxi_zone_lookup.csv", newline="", encoding="utf-8") as f:
    zones = {
        int(row["LocationID"])
        for row in csv.DictReader(f)
        if row.get("LocationID")
    }

bronze = DeltaTable(
    "data/bronze/yellow_tripdata"
).to_pyarrow_table(engine="datafusion")

valid, rejected, duplicates_dropped = split_valid_and_rejected(
    bronze, "2026-01", zones, max_distance=100.0
)

check_reconciliation(
    bronze.num_rows,
    valid.num_rows,
    duplicates_dropped,
    rejected.num_rows,
)

# First merge
merge_silver_trips(valid)

target = DeltaTable("data/silver/trips")
count_first = target.to_pyarrow_table().num_rows

print("After first merge:", count_first)

# Second merge - same data
merge_silver_trips(valid)
write_rejected_trips(rejected, "2026-01")

target = DeltaTable("data/silver/trips")
count_second = target.to_pyarrow_table().num_rows

print("After second merge:", count_second)

assert count_first == count_second, "Duplicate records detected!"
print("MERGE rerun test passed!")

