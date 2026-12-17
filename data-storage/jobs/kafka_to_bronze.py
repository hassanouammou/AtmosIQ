"""Archive each Kafka payload before acknowledging its offset."""
from pathlib import Path
import sys
import json
import logging
import os
from io import BytesIO
from urllib.parse import quote
from confluent_kafka import Consumer, KafkaException
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.config import minio_client

LOG = logging.getLogger(__name__)


def object_destination(message):
    """Invalid payloads remain traceable outside the valid measurements prefix."""
    try:
        data = json.loads(message.value())
        station = data.get("station_id") if isinstance(data, dict) else None
        if station is None or not str(station).strip():
            raise ValueError("Missing station_id")
        prefix = f"meteo/{quote(str(station).strip(), safe='')}"
        if data.get("replay_id"):
            prefix = f"replays/{quote(str(data['replay_id']), safe='')}/{prefix}"
    except (ValueError, TypeError, UnicodeDecodeError):
        prefix = "rejected/invalid"
    topic = quote(message.topic(), safe="")
    return "bronze", f"{prefix}/{topic}_partition_{message.partition()}_offset_{message.offset()}.json"


def store_message(client, consumer, message):
    bucket, name = object_destination(message)
    payload = message.value()
    payload = payload if payload is not None else b""
    client.put_object(bucket, name, BytesIO(payload), length=len(payload), content_type="application/json")
    consumer.commit(message=message, asynchronous=False)
    return name


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    client = minio_client()
    if not client.bucket_exists("bronze"):
        raise RuntimeError("Run jobs/create_buckets.py before starting the consumer")
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
        "group.id": os.getenv("KAFKA_GROUP_ID", "atmosiq-storage-v1"),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    count = 0
    try:
        consumer.subscribe([os.getenv("KAFKA_TOPIC", "meteo")])
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            # Fail before consuming later offsets; restarting reuses the same object name.
            store_message(client, consumer, message)
            count += 1
            if count <= 3 or count % 1000 == 0:
                LOG.info("Archived %s messages", count)
    except KeyboardInterrupt:
        LOG.info("Consumer stopped")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
