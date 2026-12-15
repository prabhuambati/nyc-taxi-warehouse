import hashlib
from pathlib import Path
import json
from datetime import datetime, timezone
import pyarrow.parquet as pq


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


