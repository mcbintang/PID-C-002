import logging
from pathlib import Path

from confluent_kafka import Producer

from .transport import KAFKA, MQTT_ROOT, TOPIC, connect, mqtt_client


def main():
    ready = Path("/tmp/subscribed")
    ready.unlink(missing_ok=True)
    producer = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True,
                         "message.timeout.ms": 180000, "linger.ms": 0})
    client = mqtt_client(client_id="pid2b-bridge", clean_session=False, manual_ack=True)

    def on_connect(client, userdata, flags, reason, properties):
        if reason.is_failure:
            logging.error("MQTT connect: %s", reason)
            return
        client.subscribe(f"{MQTT_ROOT}/#", qos=1)

    def on_subscribe(client, userdata, mid, reasons, properties):
        if any(code.is_failure for code in reasons):
            raise RuntimeError(f"MQTT subscribe: {reasons}")
        ready.touch()

    def forward(client, userdata, message):
        errors = []
        producer.produce(TOPIC, message.payload, key=message.topic.split("/")[-2],
                         on_delivery=lambda error, record: errors.append(error) if error else None)
        if producer.flush(185) or errors:
            # Exit before PUBACK. Persistent MQTT session redelivers on reconnect.
            raise RuntimeError(f"Kafka delivery failed: {errors}")
        client.ack(message.mid, message.qos)

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_disconnect = lambda *_: ready.unlink(missing_ok=True)
    client.on_message = forward
    connect(client)
    try:
        client.loop_forever()
    finally:
        ready.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
