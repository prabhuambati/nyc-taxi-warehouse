
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import write_deltalake
from uuid import uuid4
from datetime import datetime, timezone


def write_bronze_delta(
    parquet_path: str | Path,
    source_month: str,
    delta_table_path: str | Path = "data/bronze/yellow_tripdata",
    batch_id: str | None = None,
) -> None:

    parquet_path = Path(parquet_path)

    source_file = parquet_path.name
    table = pq.read_table(parquet_path)

    ingested_at = datetime.now(timezone.utc)
    batch_id = batch_id or str(uuid4())

    # Add source_month
    table = table.append_column(
        "source_month",
        pa.array([source_month] * table.num_rows, type=pa.string())
    )

    # Add audit columns
    table = table.append_column(
        "_source_file",
        pa.array([source_file] * table.num_rows, type=pa.string())
    )

    table = table.append_column(
        "_ingested_at",
        pa.array(
            [ingested_at] * table.num_rows,
            type=pa.timestamp("us", tz="UTC")
        )
    )

    table = table.append_column(
        "_batch_id",
        pa.array([batch_id] * table.num_rows, type=pa.string())
    )

    write_deltalake(
        str(delta_table_path),
        table,
        mode="overwrite",
        partition_by=["source_month"],
        predicate=f"source_month = '{source_month}'",
    )

    print(
        f"Wrote {table.num_rows} rows for {source_month} "
        f"| batch_id={batch_id}"
    )
