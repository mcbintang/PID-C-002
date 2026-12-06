"""Run in the isolated Compose network with simulator injection rates set to 100%."""
import json
import subprocess
import sys
import time
from urllib.request import urlopen

from pymongo import MongoClient

from src.config import mongo_config


def main():
    result = subprocess.check_output([sys.executable, "-m", "src.simulator", "--ticks", "2"], text=True)
    run = json.loads(result.splitlines()[-1])["run_id"]
    cfg = mongo_config()
    with MongoClient(cfg["uri"]) as client:
        raw = client[cfg["db"]][cfg["collection"]]
        for _ in range(60):
            if raw.count_documents({"raw_payload.run_id": run}) >= 40:
                break
            time.sleep(1)
        else:
            raise AssertionError("40 readings did not reach MongoDB")
    subprocess.run([sys.executable, "-m", "src.batch_etl"], check=True)
    with urlopen("http://dashboard:5000/api/overview") as response:
        audits = json.load(response)["dq_audit"]
    row = next((a for a in audits if a["scope_run_id"] == run), None)
    assert row is not None, "live run missing from dashboard DQ audit"
    assert row["total_raw_records"] == 40
    for inj, caught in (("missing_injected", "missing_fixed"), ("out_of_range_injected", "out_of_range_fixed"),
                        ("inconsistent_format_injected", "inconsistent_format_fixed")):
        assert (row[inj], row[caught]) == (10, 10), (inj, row)
    assert any(a["scope_run_id"].startswith("backfill-7d") for a in audits)
    print("PASS live audit: 40 readings; injected/detected 10/10 for all three types")


if __name__ == "__main__":
    main()

