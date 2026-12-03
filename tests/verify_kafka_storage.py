import json
import sys
import time
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicCollection, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from pymongo import MongoClient

from scripts.verify_phase1 import trace
from src.transport import KAFKA, TOPIC


def fixture(event):
    return json.dumps({"event_id": event, "data": {"flow_m3h": 150.0}}).encode()


def publish(event):
    producer = Producer({"bootstrap.servers": KAFKA})
    delivered = []
    producer.produce(TOPIC, fixture(event), callback=lambda error, msg: delivered.append((error, msg)))
    assert producer.flush(20) == 0 and delivered, "Kafka tidak mengakui publikasi"
    error, record = delivered[0]
    assert error is None, error
    assert (record.partition(), record.offset()) == (0, 0)


def verify_offset(collection, event):
    reader = Consumer({"bootstrap.servers": KAFKA, "group.id": f"test-{uuid4()}",
                       "enable.auto.commit": False, "auto.offset.reset": "error"})
    try:
        partition = TopicPartition(TOPIC, 0, 0)
        low, high = reader.get_watermark_offsets(partition, timeout=8)
        assert low == 0 and high > 0, f"Record Kafka offset 0 hilang: watermark={(low, high)}"
        reader.assign([partition])
        trace(reader, collection, [("", fixture(event))])
    finally:
        reader.close()


def recreate_topic():
    admin = AdminClient({"bootstrap.servers": KAFKA})
    topics = TopicCollection([TOPIC])
    old_id = admin.describe_topics(topics, request_timeout=8)[TOPIC].result().topic_id
    admin.delete_topics([TOPIC], operation_timeout=10, request_timeout=15)[TOPIC].result()
    deadline = time.monotonic() + 15
    while TOPIC in admin.list_topics(timeout=3).topics:
        assert time.monotonic() < deadline, "Topik Kafka lama belum hilang"
        time.sleep(0.25)
    admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1)],
                        operation_timeout=10, request_timeout=15)[TOPIC].result()
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            new_id = admin.describe_topics(topics, request_timeout=5)[TOPIC].result().topic_id
            if new_id != old_id:
                return
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                raise
        time.sleep(0.25)
    raise AssertionError("Kafka tidak membuat generasi topik baru")


def main():
    initial_event, later_event = "before-kafka-recreate", "reused-kafka-offset"
    with MongoClient("mongodb://mongodb:27017", serverSelectionTimeoutMS=5000) as mongo:
        collection = mongo.pid2b_raw.telemetry
        mode = sys.argv[1]
        if mode == "seed":
            publish(initial_event)
            collection.insert_one({
                "_id": f"{TOPIC}:0:0",
                "kafka_topic": TOPIC,
                "kafka_partition": 0,
                "kafka_offset": 0,
                "raw_payload": json.loads(fixture(initial_event)),
                "ingested_at": datetime.now(timezone.utc),
            })
        elif mode == "initial":
            verify_offset(collection, initial_event)
        elif mode == "retained":
            verify_offset(collection, initial_event)
        elif mode == "reuse":
            recreate_topic()
            publish(later_event)
            verify_offset(collection, later_event)
            for event in (initial_event, later_event):
                count = collection.count_documents({"raw_payload.event_id": event})
                assert count == 1, f"Expected one raw document for {event}, found {count}"
        else:
            raise ValueError(mode)
        print(f"PASS Kafka storage: {mode}")


if __name__ == "__main__":
    main()
