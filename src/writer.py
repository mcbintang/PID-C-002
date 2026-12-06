import json
import logging
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException
from confluent_kafka.admin import AdminClient
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure

from .config import mongo_config
from .transport import KAFKA, TOPIC, kafka_topic_id


def persist(collection, record, topic_id):
    offset_key = f"{record.topic()}:{record.partition()}:{record.offset()}"
    key = f"{offset_key}:{topic_id}"
    raw_bytes = record.value()
    try:
        payload = json.loads(raw_bytes)
    except (json.JSONDecodeError, TypeError):
        payload = {"_corrupt_raw": raw_bytes.decode("utf-8", errors="replace")}
    timestamp_ms = record.timestamp()[1]
    if timestamp_ms >= 0:
        published_at = datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)
        legacy = collection.update_one(
            {
                "_id": offset_key,
                "raw_payload": payload,
                "$or": [
                    {"kafka_topic_id": topic_id},
                    {"kafka_topic_id": {"$exists": False}, "ingested_at": {"$gte": published_at}},
                ],
            },
            {"$set": {"kafka_topic_id": topic_id}},
        )
        if legacy.matched_count:
            return

    document = dict(
        raw_payload=payload,
        kafka_topic=record.topic(),
        kafka_topic_id=topic_id,
        kafka_partition=record.partition(),
        kafka_offset=record.offset(),
        ingested_at=datetime.now(timezone.utc),
    )
    collection.update_one({"_id": key, "raw_payload": payload}, {"$setOnInsert": document}, upsert=True)


def wait_for_topic_id(admin):
    while True:
        try:
            return kafka_topic_id(admin, TOPIC)
        except KafkaException as exc:
            if exc.args[0].fatal():
                raise
            logging.warning("Kafka topic metadata: %s", exc)
            time.sleep(1)


def consume_topic(collection, admin, topic_id):
    consumer = Consumer({
        "bootstrap.servers": KAFKA,
        "group.id": f"pid2b-raw-v2-{topic_id}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    try:
        while True:
            messages = consumer.consume(num_messages=100, timeout=1)
            current_topic_id = wait_for_topic_id(admin)
            if current_topic_id != topic_id:
                return current_topic_id
            for msg in messages:
                if msg.error():
                    logging.warning("Kafka poll: %s", msg.error())
                    continue
                while True:
                    try:
                        persist(collection, msg, topic_id)
                        break
                    except ConnectionFailure as exc:
                        logging.warning("MongoDB unavailable: %s", exc)
                        time.sleep(1)
                consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()


def main():
    mcfg = mongo_config()
    admin = AdminClient({"bootstrap.servers": KAFKA})
    with MongoClient(mcfg["uri"], serverSelectionTimeoutMS=3000) as client:
        collection = client[mcfg["db"]][mcfg["collection"]]
        collection.create_index([("ingested_at", -1)], name="live_ingest_time",
                                partialFilterExpression={"kafka_partition": {"$exists": True}})
        topic_id = wait_for_topic_id(admin)
        while True:
            topic_id = consume_topic(collection, admin, topic_id)


if __name__ == "__main__":
    main()
