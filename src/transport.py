import logging
import time

from confluent_kafka import TopicCollection
from paho.mqtt import client as mqtt

MQTT_ROOT = "pid/2b/telemetry"
TOPIC = "pump.telemetry.raw"
KAFKA = "kafka:9092"


def kafka_topic_id(admin, topic):
    topics = admin.describe_topics(TopicCollection([topic]), request_timeout=8)
    return str(topics[topic].result().topic_id)


def mqtt_client(**options):
    return mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, **options)


def connect(client):
    while True:
        try:
            client.connect("mqtt", 1883, keepalive=300)
            return
        except OSError as exc:
            logging.warning("MQTT connection: %s", exc)
            time.sleep(2)
