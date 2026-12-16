"""Upload the JSON demonstration measurement to Bronze."""
from pathlib import Path
from datetime import datetime, timezone
from storage_config import minio_client


def main():
    client = minio_client()
    if not client.bucket_exists("bronze"):
        raise RuntimeError("Run init_storage.py first")
    name = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
    destination = f"meteo/ST01/{name}.json"
    client.fput_object("bronze", destination,
                       str(Path(__file__).resolve().parent / "test_meteo.json"),
                       content_type="application/json")
    print(f"Uploaded bronze/{destination}")


if __name__ == "__main__":
    main()
