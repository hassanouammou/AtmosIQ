"""Archive the complete Intel dataset and prepare batch Bronze JSON files."""
import argparse
import hashlib
import json
import os
import sys
from io import BytesIO
from pathlib import Path

from storage_config import minio_client


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="/opt/atmosiq/ingestion/mqtt/data/data.txt")
    parser.add_argument("--batch-size", type=int, default=10000)
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("batch-size must be positive")
    path = Path(args.input)
    root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(root / "ingestion" / "mqtt"))
    from replay import intel_records

    os.environ["INTEL_SORT"] = "false"
    client = minio_client()
    prefix = "datasets/intel-berkeley"
    # Preserve every original line, including those that the parser cannot read.
    client.fput_object("bronze", f"{prefix}/source/data.txt", str(path), content_type="text/plain")
    sha = hashlib.sha256()
    lines = 0
    with path.open("rb") as source:
        for line in source:
            sha.update(line)
            lines += 1
    source_hash = sha.hexdigest()
    # Content-addressed directory avoids mixing imports of different source files.
    bronze_prefix = f"{prefix}/measurements/{source_hash}"
    count = 0
    batch = []
    stations = set()
    first = last = None

    def upload(rows, number):
        raw = json.dumps(rows, allow_nan=False, separators=(",", ":")).encode()
        client.put_object("bronze", f"{bronze_prefix}/part-{number:05d}.json",
                          BytesIO(raw), len(raw), content_type="application/json")

    part = 0
    for row in intel_records(str(path), str(path.parent / "mote_locs.txt")):
        batch.append(row)
        count += 1
        stations.add(row["station_id"])
        first = row["ts"] if first is None or row["ts"] < first else first
        last = row["ts"] if last is None or row["ts"] > last else last
        if len(batch) == args.batch_size:
            upload(batch, part)
            part += 1
            batch = []
            if part % 20 == 0:
                print(f"Archived {count:,} measurements", flush=True)
    if batch:
        upload(batch, part)
        part += 1
    manifest = {
        "dataset": "Intel Berkeley Lab", "source_sha256": source_hash,
        "source_lines": lines, "source_bytes": path.stat().st_size,
        "parsed_measurements": count, "unreadable_lines": lines - count,
        "raw_station_ids": len(stations), "first_measurement": first,
        "last_measurement": last, "bronze_files": part,
        "bronze_path": f"s3a://bronze/{bronze_prefix}/",
        "source_path": f"s3a://bronze/{prefix}/source/data.txt",
    }
    raw = json.dumps(manifest, indent=2).encode()
    client.put_object("bronze", f"{prefix}/manifest.json", BytesIO(raw), len(raw), content_type="application/json")
    print(json.dumps(manifest, indent=2), flush=True)


if __name__ == "__main__":
    main()
