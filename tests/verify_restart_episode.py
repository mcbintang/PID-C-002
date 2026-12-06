"""Kafka input and MySQL output for tests/verify_restart_episode.sh."""
import json
import sys
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer, TopicPartition
from confluent_kafka.admin import AdminClient
from scripts.verify_e2e import _connect
from src.model import Station

TOPIC = "pid2b-recovery-fixture"


def main():
    stage, epoch = sys.argv[1:]
    start = datetime.fromtimestamp(int(epoch), timezone.utc)
    producer = Producer({"bootstrap.servers": "kafka:9092"})
    if stage == "expire":
        admin = AdminClient({"bootstrap.servers": "kafka:9092"})
        from confluent_kafka import Consumer
        reader = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "recovery-check"})
        part = TopicPartition(TOPIC, 0)
        _, end = reader.get_watermark_offsets(part, timeout=10)
        reader.close()
        admin.delete_records([TopicPartition(TOPIC, 0, end)])[part].result(timeout=20)
        return

    ticks, expected_mean, episodes = {
        "before": (range(4), 6, 1),
        "after": (range(4, 8), 7, 1),
        "recovered": (range(8, 13), 9.23, 2),
    }[stage]
    station = Station(profile="normal")
    station.run_id = "recovery-" + epoch
    for tick in ticks:
        station.tick_id = tick
        readings, _ = station.step((start + timedelta(seconds=tick)).isoformat())
        for row in readings:
            if row["machine_id"] != "PUMP-02":
                continue
            data = row["data"]
            if "flow_m3h" in data:
                data["flow_m3h"] = 100 if tick == 8 else 0
            if "current_a" in data:
                data["current_a"] = 40 if tick == 8 else (8 if 4 <= tick < 8 else 6)
            producer.produce(TOPIC, json.dumps(row).encode(), partition=0)
    assert producer.flush(10) == 0

    for _ in range(75):
        with _connect() as conn, conn.cursor() as cur:
            cur.execute("""SELECT avg_current_a FROM stream_window_metrics
                WHERE machine_id='PUMP-02' AND window_type='1m' AND window_start=%s""",
                (start.replace(tzinfo=None),))
            mean = cur.fetchone()
            cur.execute("SELECT COUNT(*) FROM fact_alert WHERE episode_key LIKE %s",
                        ("stream:" + station.run_id + ":PUMP-02:DRY_RUN:%",))
            count = cur.fetchone()[0]
        if mean and float(mean[0]) == expected_mean and count == episodes:
            print(f"PASS {stage}: current={mean[0]}, distinct episodes={count}")
            return
        if count > episodes or (stage == "after" and mean and float(mean[0]) == 8):
            break
        time.sleep(2)
    raise AssertionError(f"{stage}: mean={mean}, episodes={count}, expected {expected_mean}/{episodes}")


if __name__ == "__main__":
    main()

