"""Generator riwayat 7 hari yang selaras penuh dengan skema live (20 perangkat, RUN/DOWN)."""
from datetime import datetime, timedelta, timezone
import os
import random
import uuid

from .config import mongo_config
from .model import DEVICES
from .streaming_rules import WIB

PUMPS = {
    "PUMP-01": {"flow": 155.0, "curr": 39.5, "suc": 1.40, "dis": 4.20, "temp": 50.0},
    "PUMP-02": {"flow": 135.0, "curr": 36.8, "suc": 1.35, "dis": 4.10, "temp": 49.0},
    "PUMP-03": {"flow": 172.0, "curr": 39.8, "suc": 1.25, "dis": 4.40, "temp": 52.0},
    "PUMP-04": {"flow": 145.0, "curr": 35.0, "suc": 1.30, "dis": 4.00, "temp": 48.0},
    "PUMP-05": {"flow": 195.0, "curr": 42.0, "suc": 1.45, "dis": 4.60, "temp": 51.0},
}


def generate_backfill_docs(
    now_utc=None,
    days: int = 7,
    step_minutes: int = 5,
    seed: int = 42,
    cavitation_threshold: float = 0.5,
    missing_pct: float = 0.5,
    out_of_range_pct: float = 0.5,
    format_pct: float = 2.0,
    duplicate_pct: float = 0.3,
) -> tuple:
    """Menghasilkan dokumen mentah 7 hari dengan skema identik live dan ground truth injeksi."""
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    end_dt = now_utc.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start_dt = end_dt - timedelta(days=days)
    step = timedelta(minutes=step_minutes)
    steps_per_day = int(timedelta(days=1) / step)
    total_steps = int((end_dt - start_dt) / step) + 1  # inklusif agar rentang penuh >= 7 hari

    run_id = f"backfill-7d-{uuid.uuid4().hex[:8]}"
    rng = random.Random(seed)
    injected = {
        "run_id": run_id,
        "counting_unit": "reading",
        "duplicate": 0,
        "missing": 0,
        "out_of_range": 0,
        "inconsistent_format": 0,
        "stuck_rows": 0,
        "stuck_episodes": 0,
    }
    docs = []

    # Tanggal WIB acuan untuk skenario lintas tengah malam (23:45-00:30 WIB)
    midnight_wib_day1 = (start_dt + timedelta(days=4)).astimezone(WIB).date()
    midnight_wib_day2 = midnight_wib_day1 + timedelta(days=1)

    for idx in range(total_steps):
        ts = start_dt + idx * step
        ts_str = ts.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        ts_wib = ts.astimezone(WIB)
        day_offset = idx // steps_per_day
        step_in_day = idx % steps_per_day

        for m_id, base in PUMPS.items():
            status = "RUN"
            downtime_type = None
            is_fault_window = False
            is_stuck_window = False

            flow = round(base["flow"] + rng.uniform(-6.0, 6.0), 2)
            curr = round(base["curr"] + rng.uniform(-1.5, 1.5), 2)
            suc = round(base["suc"] + rng.uniform(-0.08, 0.08), 2)
            dis = round(base["dis"] + rng.uniform(-0.15, 0.15), 2)
            temp = round(base["temp"] + rng.uniform(-2.0, 2.0), 2)

            # Skenario 1: Kavitasi pada PUMP-03 (Hari ke-2 & Hari ke-5 selama 2 jam, motor tetap RUN)
            if m_id == "PUMP-03" and day_offset in (1, 4) and 100 <= step_in_day < 124:
                is_fault_window = True
                suc = round(cavitation_threshold * rng.uniform(0.35, 0.60), 2)
                flow = round(base["flow"] + (65.0 if step_in_day % 2 == 0 else -65.0), 2)

            # Skenario 2: Dry-Run pada PUMP-02 (Hari ke-4, 1 jam) diikuti trip unplanned DOWN (1.5 jam)
            if m_id == "PUMP-02" and day_offset == 3 and 120 <= step_in_day < 132:
                is_fault_window = True
                status = "RUN"
                flow = round(rng.uniform(0.05, 0.35), 2)
                curr = round(rng.uniform(6.2, 8.5), 2)
                dis = 0.40
            elif m_id == "PUMP-02" and day_offset == 3 and 132 <= step_in_day < 150:
                is_fault_window = True
                status = "DOWN"
                downtime_type = "unplanned"
                flow, curr, dis = 0.0, 0.0, 0.20

            # Skenario 3: PUMP-04 planned downtime (Hari ke-1, 1 jam), unplanned DOWN (Hari ke-3, 2 jam),
            # dan unplanned DOWN lintas tengah malam WIB (23:45-00:30 WIB, independen dari jam UTC eksekusi)
            in_midnight_wib_down = (
                (ts_wib.date() == midnight_wib_day1 and ts_wib.hour == 23 and ts_wib.minute >= 45)
                or (ts_wib.date() == midnight_wib_day2 and ts_wib.hour == 0 and ts_wib.minute < 30)
            )
            if m_id == "PUMP-04" and day_offset == 0 and 40 <= step_in_day < 52:
                is_fault_window = True
                status = "DOWN"
                downtime_type = "planned"
                flow, curr, dis = 0.0, 0.0, 0.20
            elif m_id == "PUMP-04" and day_offset == 2 and 140 <= step_in_day < 164:
                is_fault_window = True
                status = "DOWN"
                downtime_type = "unplanned"
                flow, curr, dis = 0.0, 0.0, 0.20
            elif m_id == "PUMP-04" and in_midnight_wib_down:
                is_fault_window = True
                status = "DOWN"
                downtime_type = "unplanned"
                flow, curr, dis = 0.0, 0.0, 0.20

            # Injeksi DQ-1: Stuck flowmeter pada PUMP-04 saat operasi normal (Hari ke-6, 12 step = 1 jam)
            if m_id == "PUMP-04" and day_offset == 5 and 50 <= step_in_day < 62:
                is_stuck_window = True
                flow = 114.77
                # Pastikan arus tetap bervariasi agar jelas motor berjalan normal dan hanya flowmeter macet
                curr = round(base["curr"] + (step_in_day - 50) * 0.4, 2)
                injected["stuck_rows"] += 1
                if step_in_day == 50:
                    injected["stuck_episodes"] += 1

            # Injeksi DQ-2..4 (persentase dapat diatur; hindari menimpa episode stuck agar rekonsiliasi tepat)
            if status == "RUN" and not is_fault_window and rng.random() * 100.0 < format_pct:
                status = rng.choice(["run ", " Run", "running"])
                injected["inconsistent_format"] += 1

            if not is_fault_window and not is_stuck_window and rng.random() * 100.0 < out_of_range_pct:
                flow = rng.choice([-15.0, 999.9])
                injected["out_of_range"] += 1

            if not is_fault_window and not is_stuck_window and rng.random() * 100.0 < missing_pct:
                curr = None
                injected["missing"] += 1

            motor_data = {"current_a": curr, "motor_temp_c": temp, "status": status}
            if downtime_type is not None:
                motor_data["downtime_type"] = downtime_type

            readings = (
                {"suction_bar": suc},
                {"discharge_bar": dis},
                {"flow_m3h": flow},
                motor_data,
            )

            for (suffix, dtype), payload_data in zip(DEVICES, readings):
                device_id = f"{m_id}-{suffix}"
                ev_id = f"{run_id}:{device_id}:{idx}"
                doc = {
                    "_id": f"backfill:{ev_id}",
                    "ingested_at": ts,
                    "kafka_topic": "pump.telemetry.raw",
                    "raw_payload": {
                        "run_id": run_id,
                        "event_id": ev_id,
                        "tick_id": idx,
                        "machine_id": m_id,
                        "device_id": device_id,
                        "device_type": dtype,
                        "timestamp": ts_str,
                        "data": payload_data,
                    },
                }
                docs.append(doc)

                # Injeksi DQ-5: Duplicate event_id
                if rng.random() * 100.0 < duplicate_pct:
                    dup_doc = dict(doc)
                    dup_doc["_id"] = f"backfill-dup:{ev_id}:{rng.randint(1, 99999)}"
                    docs.append(dup_doc)
                    injected["duplicate"] += 1

    injected["total_docs"] = len(docs)
    return docs, injected


def main():
    from pymongo import MongoClient

    mcfg = mongo_config()
    client = MongoClient(mcfg["uri"])
    coll = client[mcfg["db"]][mcfg["collection"]]
    # Idempoten: hapus backfill lama sebelum menyisipkan backfill terbaru
    coll.delete_many({"raw_payload.run_id": {"$regex": "^backfill-7d"}})

    docs, injected = generate_backfill_docs(
        seed=int(os.getenv("BACKFILL_SEED", "42")),
        cavitation_threshold=float(os.getenv("CAVITATION_THRESHOLD_BAR", "0.5")),
        missing_pct=float(os.getenv("BACKFILL_MISSING_PCT", "0.5")),
        out_of_range_pct=float(os.getenv("BACKFILL_OUT_OF_RANGE_PCT", "0.5")),
        format_pct=float(os.getenv("BACKFILL_FORMAT_PCT", "2.0")),
        duplicate_pct=float(os.getenv("BACKFILL_DUPLICATE_PCT", "0.3")),
    )
    if docs:
        coll.insert_many(docs, ordered=False)

    audit_coll = client[mcfg["db"]]["injection_audit"]
    audit_coll.delete_many({})
    audit_coll.insert_one({
        "created_at": datetime.now(timezone.utc),
        **injected,
    })
    print(f"[BACKFILL] Data kotor disisipkan (per reading): {injected}")
    print(f"[BACKFILL] Berhasil menyisipkan {len(docs):,} dokumen riwayat 7 hari ke {mcfg['db']}.{mcfg['collection']}.")


if __name__ == "__main__":
    main()
