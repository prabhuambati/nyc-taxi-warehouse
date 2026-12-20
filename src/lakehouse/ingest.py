import hashlib
from pathlib import Path
import json
from datetime import datetime, timezone
import pyarrow.parquet as pq
import argparse
import re
import urllib.request



def sha256_file(path: str | Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()

def ingest_parquet( parquet_path: str | Path, manifest_path: str | Path = "data/manifest.json",) -> dict:
    
    file_path = Path(parquet_path)
    manifest = Path(manifest_path)
    checksum = sha256_file(file_path)

    manifest.parent.mkdir(parents=True, exist_ok=True)
    entries = (
        json.loads(manifest.read_text(encoding="utf-8"))
        if manifest.exists()
        else []
    )

    for entry in entries:
        if entry.get("sha256") == checksum:
            print(f"Skipping {file_path.name}: SHA-256 already in manifest.")
            return entry

    record = {
        "file_name": file_path.name,
        "sha256": checksum,
        "size_bytes": file_path.stat().st_size,
        "row_count": pq.read_metadata(file_path).num_rows,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }

    entries.append(record)
    manifest.write_text(json.dumps(entries, indent=2), encoding="utf-8")
    print(f"Recorded {file_path.name} in manifest.")
    return record




def download_month(month: str) -> Path:
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month):
        raise ValueError(f"Invalid month: {month}")

    data_dir = Path("data")
    data_dir.mkdir(parents=True, exist_ok=True)

    file_path = data_dir / f"yellow_tripdata_{month}.parquet"

    if file_path.exists():
        print(f"File already exists: {file_path}")
        ingest_parquet(file_path)
        return file_path

    url = (
        "https://d37ci6vzurychx.cloudfront.net/trip-data/"
        f"yellow_tripdata_{month}.parquet"
    )

    print(f"Downloading {url}")
    urllib.request.urlretrieve(url, file_path)

    record = ingest_parquet(file_path)
    print(f"Downloaded and recorded: {record['file_name']}")

    return file_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    args = parser.parse_args()

    download_month(args.month)