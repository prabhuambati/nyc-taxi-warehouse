
from pathlib import Path
import re
import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import DeltaTable, write_deltalake
from uuid import uuid4
from datetime import datetime, timezone

BRONZE_BATCH_SIZE = 50_000


def write_bronze_delta(
    parquet_path: str | Path,
    source_month: str,
    delta_table_path: str | Path = "data/bronze/yellow_tripdata",
    batch_id: str | None = None,
) -> None:

    parquet_path = Path(parquet_path)
    if re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", source_month) is None:
        raise ValueError(f"Invalid source month: {source_month}")

    source_file = parquet_path.name
    ingested_at = datetime.now(timezone.utc)
    batch_id = batch_id or str(uuid4())
    target_path = Path(delta_table_path)
    rows_written = 0

    for batch_number, record_batch in enumerate(
        pq.ParquetFile(parquet_path).iter_batches(
            batch_size=BRONZE_BATCH_SIZE
        )
    ):
        table = pa.Table.from_batches([record_batch])
        table = table.append_column(
            "source_month",
            pa.array([source_month] * table.num_rows, type=pa.string()),
        )
        table = table.append_column(
            "_source_file",
            pa.array([source_file] * table.num_rows, type=pa.string()),
        )
        table = table.append_column(
            "_ingested_at",
            pa.array(
                [ingested_at] * table.num_rows,
                type=pa.timestamp("us", tz="UTC"),
            ),
        )
        table = table.append_column(
            "_batch_id",
            pa.array([batch_id] * table.num_rows, type=pa.string()),
        )

        if batch_number == 0:
            if DeltaTable.is_deltatable(str(target_path)):
                write_deltalake(
                    str(target_path),
                    table,
                    mode="overwrite",
                    partition_by=["source_month"],
                    predicate=f"source_month = '{source_month}'",
                )
            else:
                write_deltalake(
                    str(target_path),
                    table,
                    mode="overwrite",
                    partition_by=["source_month"],
                )
        else:
            write_deltalake(str(target_path), table, mode="append")

        rows_written += table.num_rows

    if rows_written == 0:
        raise ValueError(f"No rows found in Parquet file: {parquet_path}")

    print(
        f"Wrote {rows_written} rows for {source_month} "
        f"| batch_id={batch_id}"
    )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parents[2]

    parquet_path = (
        project_root / "data" / f"yellow_tripdata_{args.month}.parquet"
    )

    write_bronze_delta(
        parquet_path=parquet_path,
        source_month=args.month,
    )
