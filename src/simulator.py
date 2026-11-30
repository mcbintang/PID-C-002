import argparse
import json
import logging
import os
import signal
import threading
import time
from datetime import datetime, timezone

from paho.mqtt import client as mqtt

from .model import Station
from .transport import MQTT_ROOT, mqtt_client


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--ticks", type=int, help="stop after this many ticks")
    args = parser.parse_args()
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    percentages = tuple(float(os.getenv(name, 0)) for name in
                        ("DIRTY_MISSING_PCT", "DIRTY_OUT_OF_RANGE_PCT", "DIRTY_FORMAT_PCT"))
    station = Station(int(os.getenv("SIM_SEED", 42)), os.getenv("SIM_PROFILE", "demo"),
                      percentages, float(os.getenv("CAVITATION_THRESHOLD_BAR", 0.5)))
    client = mqtt_client(client_id=f"sim-{station.run_id}")
    acknowledgements = threading.Semaphore(0)
    client.on_publish = lambda *_: acknowledgements.release()
    client.connect_async("mqtt", 1883)
    client.loop_start()
    try:
        while not stop.is_set() and (args.ticks is None or station.tick_id < args.ticks):
            if not client.is_connected():
                stop.wait(0.2)
                continue
            start = time.monotonic()
            timestamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            messages, audit = station.step(timestamp)
            print(json.dumps(audit), flush=True)
            for msg in messages:
                topic = f"{MQTT_ROOT}/{msg['machine_id']}/{msg['device_id']}"
                info = client.publish(topic, json.dumps(msg), qos=1)
                # Paho queues QoS 1 locally even on a concurrent disconnect.
                if info.rc not in (mqtt.MQTT_ERR_SUCCESS, mqtt.MQTT_ERR_NO_CONN):
                    raise RuntimeError(f"MQTT publish failed: {info.rc}")
            for _ in messages:
                while not stop.is_set():
                    if acknowledgements.acquire(timeout=0.2):
                        break
            stop.wait(max(0, start + 1 - time.monotonic()))
    finally:
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
