import json
import logging
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure

from .transport import KAFKA, TOPIC


def persist(collection, record):
    key = f"{record.topic()}:{record.partition()}:{record.offset()}"
    raw_bytes = record.value()
    try:
        payload = json.loads(raw_bytes)
    except (json.JSONDecodeError, TypeError):
        payload = {"_corrupt_raw": raw_bytes.decode("utf-8", errors="replace")}
    document = dict(
        raw_payload=payload,
        kafka_topic=record.topic(),
        kafka_partition=record.partition(),
        kafka_offset=record.offset(),
        ingested_at=datetime.now(timezone.utc),
    )
    collection.update_one({"_id": key}, {"$setOnInsert": document}, upsert=True)


def main():
    client = MongoClient("mongodb://mongodb:27017", serverSelectionTimeoutMS=3000)
    consumer = Consumer({
        "bootstrap.servers": KAFKA,
        "group.id": "pid2b-raw-v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    try:
        while True:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                logging.warning("Kafka poll: %s", msg.error())
                continue
            while True:
                try:
                    persist(client.pid2b_raw.telemetry, msg)
                    break
                except ConnectionFailure as exc:
                    logging.warning("MongoDB unavailable: %s", exc)
                    time.sleep(1)
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()
        client.close()


if __name__ == "__main__":
    main()
