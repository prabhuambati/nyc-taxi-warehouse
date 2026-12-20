import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from deltalake import DeltaTable
import pytest

from lakehouse.bronze import write_bronze_delta


def _write_source(path, record_ids):
    pq.write_table(pa.table({"record_id": record_ids}), path)


def test_bronze_streams_batches_and_replaces_only_the_requested_month(
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr("lakehouse.bronze.BRONZE_BATCH_SIZE", 1)
    delta_path = tmp_path / "bronze"
    january_file = tmp_path / "yellow_tripdata_2026-01.parquet"
    february_file = tmp_path / "yellow_tripdata_2026-02.parquet"
    replacement_file = tmp_path / "replacement.parquet"

    _write_source(january_file, [1, 2])
    _write_source(february_file, [3])
    _write_source(replacement_file, [4, 5, 6])

    write_bronze_delta(january_file, "2026-01", delta_path, "january-1")
    write_bronze_delta(february_file, "2026-02", delta_path, "february")
    write_bronze_delta(
        replacement_file,
        "2026-01",
        delta_path,
        "january-2",
    )

    table = DeltaTable(str(delta_path)).to_pyarrow_table()
    january = table.filter(pc.equal(table["source_month"], "2026-01"))
    february = table.filter(pc.equal(table["source_month"], "2026-02"))

    assert sorted(january["record_id"].to_pylist()) == [4, 5, 6]
    assert february["record_id"].to_pylist() == [3]
    assert set(january["_batch_id"].to_pylist()) == {"january-2"}
    assert set(january["_source_file"].to_pylist()) == {"replacement.parquet"}
    assert january["_ingested_at"].null_count == 0


def test_bronze_rejects_invalid_month_before_writing(tmp_path):
    source_file = tmp_path / "source.parquet"
    _write_source(source_file, [1])

    with pytest.raises(ValueError, match="Invalid source month: 2026-13"):
        write_bronze_delta(source_file, "2026-13", tmp_path / "bronze")
