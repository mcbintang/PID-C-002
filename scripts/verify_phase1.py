"""Acceptance probes. Run inside the Compose network via scripts/verify.sh."""
import json
import os
import statistics
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime
from threading import Event
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient
from pymongo import MongoClient

from src.transport import KAFKA, MQTT_ROOT, TOPIC, kafka_topic_id, mqtt_client


def require(ok, detail):
    if not ok:
        raise AssertionError(detail)


def sample_mqtt(seconds):
    ready = Event()
    messages = []
    client = mqtt_client()
    client.on_connect = lambda c, *_: c.subscribe(f"{MQTT_ROOT}/#", qos=1)
    client.on_subscribe = lambda *_: ready.set()
    client.on_message = lambda c, u, msg: messages.append((msg.topic, msg.payload))
    client.connect("mqtt", 1883)
    client.loop_start()
    try:
        require(ready.wait(10), "MQTT subscription timed out")
        time.sleep(seconds)
    finally:
        client.disconnect()
        client.loop_stop()
    require(messages, "empty MQTT sample")
    return messages


def follow_kafka():
    reader = Consumer({"bootstrap.servers": KAFKA, "group.id": f"verify-{uuid4()}",
                       "enable.auto.commit": False})
    deadline = time.monotonic() + 240
    while True:
        try:
            meta = reader.list_topics(TOPIC, timeout=5).topics[TOPIC]
            detail = meta.error
            if meta.error is None and meta.partitions:
                parts = []
                for number in meta.partitions:
                    tp = TopicPartition(TOPIC, number)
                    _, high = reader.get_watermark_offsets(tp, timeout=10)
                    parts.append(TopicPartition(TOPIC, number, high))
                reader.assign(parts)
                return reader
        except KafkaException as exc:
            detail = exc
        require(time.monotonic() < deadline, f"Kafka offsets unavailable: {detail}")
        time.sleep(1)


def trace(reader, collection, expected):
    """Match MQTT bytes against Kafka and the raw documents for the same topic generation."""
    topic_id = kafka_topic_id(AdminClient({"bootstrap.servers": KAFKA}), TOPIC)
    needed = Counter(payload for _, payload in expected)
    records = {}
    deadline = time.monotonic() + 90
    while needed and time.monotonic() < deadline:
        msg = reader.poll(0.5)
        if msg is None:
            continue
        require(not msg.error(), f"Kafka: {msg.error()}")
        payload = msg.value()
        if payload in needed:
            key = f"{TOPIC}:{msg.partition()}:{msg.offset()}"
            records[key] = json.loads(payload)
            needed[payload] -= 1
            if needed[payload] == 0:
                del needed[payload]
    require(not needed, f"unmatched MQTT publications in Kafka: {sum(needed.values())}")
    expected_keys = {}
    for offset_key in records:
        expected_keys[offset_key] = offset_key
        expected_keys[f"{offset_key}:{topic_id}"] = offset_key

    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        docs = list(collection.find({"kafka_topic_id": topic_id, "_id": {"$in": list(expected_keys)}}))
        if len(docs) == len(records):
            break
        time.sleep(1)
    require(len(docs) == len(records), f"MongoDB {len(docs)}/{len(records)} matched offsets")
    seen = set()
    for doc in docs:
        offset_key = f"{doc['kafka_topic']}:{doc['kafka_partition']}:{doc['kafka_offset']}"
        require(offset_key == expected_keys[doc["_id"]], "offset metadata mismatch")
        require(doc["raw_payload"] == records[offset_key], f"changed payload at {doc['_id']}")
        require(offset_key not in seen, f"duplicate raw document for {offset_key}")
        seen.add(offset_key)
    print(f"PASS MQTT={len(expected)} Kafka={len(records)} MongoDB={len(docs)}")


def check_demo(messages, threshold):
    groups = defaultdict(dict)
    runs, devices, machines = set(), set(), set()
    types = {"PS": "pressure_suction", "PD": "pressure_discharge",
             "FLOW": "flowmeter", "MOTOR": "motor"}
    for topic, payload in messages:
        msg = json.loads(payload)
        require(set(msg) == {"run_id", "machine_id", "tick_id", "device_id", "device_type",
                             "event_id", "timestamp", "data"}, "unexpected payload schema")
        run, machine, tick = msg["run_id"], msg["machine_id"], msg["tick_id"]
        device = msg["device_id"]
        suffix = device.rsplit("-", 1)[1]
        require(msg["device_type"] == types[suffix] and device == f"{machine}-{suffix}", device)
        require(msg["event_id"] == f"{run}:{device}:{tick}", "invalid event_id")
        require(topic == f"{MQTT_ROOT}/{machine}/{device}", topic)
        require(msg["timestamp"].endswith("Z"), "timestamp must be UTC")
        datetime.fromisoformat(msg["timestamp"])
        group = groups[(run, machine, tick)]
        if suffix in group:
            require(msg == group[suffix], "event_id reused for changed reading")
        group[suffix] = msg
        machines.add(machine)
        runs.add(run)
        devices.add(device)
    require(machines == {f"PUMP-{i:02d}" for i in range(1, 6)} and len(devices) == 20,
            f"unexpected inventory: {machines}, {devices}")
    require(len(runs) == 1, "clean test needs one active simulator session")
    first, last = min(k[2] for k in groups), max(k[2] for k in groups)
    states = defaultdict(dict)
    run = next(iter(runs))
    for tick in range(first + 1, last):
        for machine in machines:
            group = groups[(run, machine, tick)]
            require(set(group) == set(types), f"incomplete cycle: {machine}/{tick}")
            require(len({m["timestamp"] for m in group.values()}) == 1, "mixed timestamps")
            state = {}
            for msg in group.values():
                state.update(msg["data"])
            require(state["current_a"] is not None and state["flow_m3h"] < 1000 and
                    state["status"] in {"RUN", "DOWN"}, "expected clean demo")
            states[machine][tick] = state

    pump = states["PUMP-02"]
    baseline = [s["current_a"] for s in pump.values() if s["status"] == "RUN" and s["flow_m3h"] >= 50]
    require(baseline, "no healthy same-pump baseline")
    dry = [t for t, s in pump.items() if s["status"] == "RUN" and s["flow_m3h"] < 1 and
           s["current_a"] < statistics.median(baseline) / 2]
    cav = []
    pump = states["PUMP-03"]
    for t in sorted(pump)[3:]:
        window = [pump[n] for n in range(t - 3, t + 1)]
        if (all(s["suction_bar"] < threshold for s in window) and
                statistics.pstdev(s["flow_m3h"] for s in window) > 30):
            cav.append(t)
    down = [t for t, s in states["PUMP-04"].items() if s["status"] == "DOWN" and
            s.get("downtime_type") == "unplanned" and s["current_a"] < 1 and s["flow_m3h"] < 1]
    require(dry and cav and down, f"missing scenario evidence: {dry}, {cav}, {down}")
    print(f"PASS 5 pumps, 20 devices, {last-first-1} full ticks; "
          f"dry-run tick={dry[0]}, cavitation window ends={cav[0]}, DOWN tick={down[0]}")
    print("clean sample", messages[0][1].decode())


def compare_audit(collection):
    audit = [json.loads(line) for line in sys.stdin if line.strip()]
    require(audit, "no audit input")
    run = audit[0]["run_id"]
    require([row["tick_id"] for row in audit] == list(range(len(audit))) and
            all(row["run_id"] == run for row in audit), "incomplete audit/session changed")
    expected_count = len(audit) * 20
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        rows = {doc["raw_payload"]["event_id"]: doc["raw_payload"] for doc in
                collection.find({"raw_payload.run_id": run})}
        if len(rows) >= expected_count:
            break
        time.sleep(1)
    require(len(rows) == expected_count, f"MongoDB unique dirty readings {len(rows)}/{expected_count}")
    expected = {event: categories for tick in audit for event, categories in tick["injections"].items()}
    counts = Counter()
    for event, msg in rows.items():
        data = msg["data"]
        actual = []
        if "current_a" in data and data["current_a"] is None:
            actual.append("missing")
        if data.get("flow_m3h") == 99999:
            actual.append("out_of_range")
        if data.get("status") == "running":
            actual.append("inconsistent_format")
        require(actual == expected.get(event, []), f"audit mismatch at {event}")
        counts.update(actual)
    require(set(expected) <= rows.keys(), "audit event absent from raw storage")
    final = audit[-1]["counts"]
    require(final["generated"] == expected_count, "incorrect generated count")
    for category in ("missing", "out_of_range", "inconsistent_format"):
        require(counts[category] == final[f"injected_{category}"] > 0, category)
    overlap = next((r for r in audit if r["scenarios"]["PUMP-02"] == "dry_run" and
                    "missing" in r["injections"].get(f"{run}:PUMP-02-MOTOR:{r['tick_id']}", [])), None)
    require(overlap is not None, "missing overlap between physical scenario and injection")
    sample = rows[f"{run}:PUMP-02-MOTOR:{overlap['tick_id']}"]
    print(f"PASS dirty MongoDB={len(rows)}, audit={dict(counts)}, scenarios={overlap['scenarios']}")
    print("dirty sample", json.dumps(sample))


def main():
    mode = sys.argv[1]
    with MongoClient("mongodb://mongodb:27017", serverSelectionTimeoutMS=5000) as mongo:
        collection = mongo.pid2b_raw.telemetry
        if mode == "audit":
            compare_audit(collection)
            return
        reader = follow_kafka()
        try:
            if mode == "live":
                messages = sample_mqtt(30)
                rate = len(messages) / 30
                require(16 <= rate <= 24, f"throughput {rate:.2f}/s outside [16,24]")
                print(f"PASS {rate:.2f} messages/s over 30 s")
                check_demo(messages, float(os.getenv("CAVITATION_THRESHOLD_BAR", "0.5")))
                trace(reader, collection, messages)
            elif mode == "retransmit":
                sample = sample_mqtt(2)[0]
                client = mqtt_client()
                client.connect("mqtt", 1883)
                client.loop_start()
                try:
                    for _ in range(2):
                        result = client.publish(*sample, qos=1)
                        result.wait_for_publish(timeout=10)
                        require(result.is_published(), "retransmission timed out")
                finally:
                    client.disconnect()
                    client.loop_stop()
                trace(reader, collection, [sample] * 3)
                print("PASS writer after restart, same event_id at three offsets")
            else:
                raise ValueError(mode)
        finally:
            reader.close()


if __name__ == "__main__":
    main()
