import logging
import time

from paho.mqtt import client as mqtt

MQTT_ROOT = "pid/2b/telemetry"
TOPIC = "pump.telemetry.raw"
KAFKA = "kafka:9092"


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
