"""Integration benchmark for the isolated warehouse. Measures ETL child RSS on Linux."""
import os
import resource
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from pymongo import MongoClient
from scripts.verify_e2e import _connect
from src.config import mongo_config
from src.model import Station


def main():
    if os.getenv("PID_DISPOSABLE_WAREHOUSE") != "1":
        raise RuntimeError("Run via tests/verify_regressions.sh with an isolated warehouse")
    cfg = mongo_config()
    start = (datetime.now(timezone.utc) - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    name = "benchmark_" + uuid4().hex
    db = MongoClient(cfg["uri"])[cfg["db"]]
    def emit(profile, times, down):
        station = Station(profile=profile)
        docs = []
        for offset in times:
            dt = start + timedelta(seconds=offset)
            readings, _ = station.step(dt.isoformat())
            for reading in readings:
                if down and reading["device_type"] == "motor":
                    reading["data"]["status"] = "DOWN"
                docs.append({"raw_payload": reading, "ingested_at": dt})
            if len(docs) >= 1000:
                db[name].insert_many(docs)
                docs.clear()
        if docs:
            db[name].insert_many(docs)
    try:
        emit("normal", [0, 60], True)
        emit("normal", range(30, 3030), False)
        t = time.monotonic()
        subprocess.run([sys.executable, "-m", "src.batch_etl"], env={**os.environ, "MONGO_COLL": name}, check=True)
        seconds = time.monotonic() - t
        mib = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024
        with _connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT run_seconds, unplanned_down_seconds, availability_pct FROM fact_machine_daily WHERE date_wib=%s", (start.date(),))
            rows = cur.fetchall()
            assert len(rows) == 5 and all(tuple(map(float, r)) == (3000, 30, 99.01) for r in rows), rows
        print(f"ETL 60040 readings: {seconds:.2f}s, peak RSS {mib:.1f} MiB", flush=True)
        assert mib < 200, "ETL exceeded 200 MiB fixture budget"
    finally:
        db.drop_collection(name)


if __name__ == "__main__":
    main()

