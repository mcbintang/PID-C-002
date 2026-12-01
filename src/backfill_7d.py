import os
import random
import uuid
from datetime import datetime, timedelta, timezone
from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "pid2b_raw")
MONGO_COLL = os.getenv("MONGO_COLL", "telemetry")

PUMPS = {
    "PUMP-01": {"flow": 155.0, "curr": 39.5, "suc": 1.40, "dis": 4.20},
    "PUMP-02": {"flow": 102.0, "curr": 26.8, "suc": 1.35, "dis": 3.80},
    "PUMP-03": {"flow": 172.0, "curr": 39.8, "suc": 1.25, "dis": 4.40},
    "PUMP-04": {"flow": 115.0, "curr": 25.0, "suc": 1.30, "dis": 3.90},
    "PUMP-05": {"flow": 195.0, "curr": 42.0, "suc": 1.45, "dis": 4.60},
}


def main():
    client = MongoClient(MONGO_URI)
    coll = client[MONGO_DB][MONGO_COLL]
    coll.delete_many({"raw_payload.run_id": {"$regex": "^backfill-7d"}})

    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start_dt = now - timedelta(days=7)
    step = timedelta(minutes=5)
    total_steps = int((now - start_dt) / step)

    run_id = f"backfill-7d-{uuid.uuid4().hex[:8]}"
    docs = []
    rng = random.Random(42)
    # Hitung data kotor yang BENAR-BENAR disisipkan (untuk dibandingkan dengan yang tertangkap ETL)
    injected = {"duplicate": 0, "missing": 0, "out_of_range": 0,
                "inconsistent_format": 0, "stuck_rows": 0, "stuck_episodes": 0}

    for idx in range(total_steps):
        ts = start_dt + idx * step
        ts_str = ts.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        day_offset = idx // 288  # 288 steps per day (5-min interval)
        step_in_day = idx % 288

        for m_id, base in PUMPS.items():
            status = "RUN"
            flow = round(base["flow"] + rng.uniform(-6.0, 6.0), 2)
            curr = round(base["curr"] + rng.uniform(-1.5, 1.5), 2)
            suc = round(base["suc"] + rng.uniform(-0.08, 0.08), 2)
            dis = round(base["dis"] + rng.uniform(-0.15, 0.15), 2)

            # Injeksi Skenario 1: Cavitation pada PUMP-03 (Hari ke-2 & Hari ke-5 selama 2 jam = 24 step)
            if m_id == "PUMP-03" and day_offset in (1, 4) and 100 <= step_in_day < 124:
                status = "FAULT_CAVITATION"
                suc = round(rng.uniform(0.18, 0.35), 2)
                flow = round(base["flow"] + rng.choice([-45.0, 42.0, -38.0, 35.0]), 2)

            # Injeksi Skenario 2: Dry-Run pada PUMP-02 (Hari ke-4 selama 1.5 jam = 18 step)
            if m_id == "PUMP-02" and day_offset == 3 and 160 <= step_in_day < 178:
                status = "FAULT_DRY_RUN"
                flow = round(rng.uniform(0.0, 0.6), 2)
                curr = round(rng.uniform(8.5, 12.0), 2)
                suc = round(rng.uniform(0.05, 0.15), 2)

            # Injeksi DQ-1: Stuck sensor pada PUMP-04 (Hari ke-6 selama 1 jam = 12 step nilai identik)
            if m_id == "PUMP-04" and day_offset == 5 and 50 <= step_in_day < 62:
                flow = 114.77
                injected["stuck_rows"] += 1
                if step_in_day == 50:
                    injected["stuck_episodes"] += 1

            # Injeksi DQ-2: Inconsistent format pada status (~2% data)
            if status == "RUN" and rng.random() < 0.02:
                status = rng.choice(["run ", " Run", "RUNNING"])
                injected["inconsistent_format"] += 1

            # Injeksi DQ-3: Out-of-range reading (~0.5% data)
            if rng.random() < 0.005:
                flow = rng.choice([-15.0, 999.9])
                injected["out_of_range"] += 1

            # Injeksi DQ-4: Missing value (~0.5% data)
            if rng.random() < 0.005:
                curr = None
                injected["missing"] += 1

            sensors = [
                ("FL", "flow_meter", {"flow_m3h": flow}),
                ("CR", "motor_current", {"current_a": curr}),
                ("PS", "pressure_suction", {"suction_bar": suc}),
                ("PD", "pressure_discharge", {"discharge_bar": dis}),
                ("ST", "pump_status", {"status": status}),
            ]

            for suffix, dtype, payload_data in sensors:
                ev_id = f"{run_id}:{m_id}-{suffix}:{idx}"
                doc = {
                    "_id": f"backfill:{ev_id}",
                    "ingested_at": ts,
                    "kafka_topic": "pump.telemetry.raw",
                    "raw_payload": {
                        "run_id": run_id,
                        "event_id": ev_id,
                        "tick_id": idx,
                        "machine_id": m_id,
                        "device_id": f"{m_id}-{suffix}",
                        "device_type": dtype,
                        "timestamp": ts_str,
                        "data": payload_data,
                    },
                }
                docs.append(doc)

                # Injeksi DQ-5: Duplicate event_id (~0.3% data)
                if rng.random() < 0.003:
                    dup_doc = dict(doc)
                    dup_doc["_id"] = f"backfill-dup:{ev_id}:{rng.randint(1, 9999)}"
                    docs.append(dup_doc)
                    injected["duplicate"] += 1

    if docs:
        coll.insert_many(docs, ordered=False)
    # Simpan ground truth injeksi; dibaca oleh batch_etl untuk laporan "disisipkan vs tertangkap"
    audit_coll = client[MONGO_DB]["injection_audit"]
    audit_coll.delete_many({})
    audit_coll.insert_one({"run_id": run_id, "created_at": datetime.now(timezone.utc),
                           "total_docs": len(docs), **injected})
    print(f"[BACKFILL] Data kotor disisipkan: {injected}")
    print(f"[BACKFILL] Berhasil menyisipkan {len(docs):,} dokumen telemetri historis 7 hari ke MongoDB ({MONGO_DB}.{MONGO_COLL}).")


if __name__ == "__main__":
    main()