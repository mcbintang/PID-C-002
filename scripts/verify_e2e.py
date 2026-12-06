"""Verifikasi End-to-End Pipeline Penuh (Spark, Airflow Terjadwal, Warehouse Star Schema, Flask).

Dipisahkan secara tegas dari scripts/verify_phase1.py (yang hanya menguji jalur ingestion Fase 1).
Dijalankan di dalam jaringan Docker Compose melalui scripts/verify.sh.
"""
from datetime import datetime, timedelta
import json
import os
import subprocess
import sys
import time
import urllib.request

import pymysql

from src.availability import verify_warehouse_coverage
from src.config import mysql_config
from src.streaming_rules import WIB


def require(ok: bool, detail: str):
    if not ok:
        raise AssertionError(detail)


def _connect():
    cfg = mysql_config()
    return pymysql.connect(
        host=cfg["host"],
        port=cfg["port"],
        user=cfg["user"],
        password=cfg["password"],
        database=cfg["database"],
    )


def verify_master_and_warehouse(deadline_sec: int = 120):
    print("[E2E] Memeriksa master data MySQL, star schema 7 hari, dan audit DQ...")
    end = time.monotonic() + deadline_sec
    last_err = None
    while time.monotonic() < end:
        try:
            conn = _connect()
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT COUNT(*), COUNT(DISTINCT location) FROM dim_machine")
                    n_pumps, n_locs = cur.fetchone()
                    require(n_pumps == 5 and n_locs >= 3, f"dim_machine tidak lengkap: pumps={n_pumps}, locs={n_locs}")

                    cur.execute("SELECT COUNT(*) FROM dim_sensor")
                    n_sensors = cur.fetchone()[0]
                    require(n_sensors == 20, f"dim_sensor harus 20 perangkat, ditemukan {n_sensors}")

                    cur.execute("SELECT COUNT(*) FROM master_thresholds")
                    require(cur.fetchone()[0] >= 1, "master_thresholds kosong")

                    covered, coverage = verify_warehouse_coverage(cur)
                    require(covered, f"Cakupan 7 hari gagal: {coverage}")

                    cur.execute("SELECT COUNT(DISTINCT machine_id) FROM fact_downtime_event WHERE downtime_type='unplanned'")
                    down_pumps = cur.fetchone()[0]
                    require(down_pumps >= 2, f"Minimal 2 pompa dengan unplanned downtime, ditemukan {down_pumps}")

                    cur.execute("SELECT COUNT(*) FROM dq_audit_log WHERE counting_unit='reading'")
                    require(cur.fetchone()[0] >= 1, "dq_audit_log belum terisi dengan satuan 'reading'")

                print(f"PASS [WAREHOUSE] 5 pompa (lokasi terisi), 20 sensor, cakupan >=7 hari, unplanned_pumps={down_pumps}")
                return
            finally:
                conn.close()
        except Exception as exc:
            last_err = exc
            time.sleep(3)
    raise AssertionError(f"Verifikasi warehouse timeout: {last_err}")


def verify_streaming_and_alerts(deadline_sec: int = 180):
    print("[E2E] Menunggu metrik jendela Spark (1m & 10m) dan alert live (DRY_RUN PUMP-02 & CAVITATION PUMP-03)...")
    end = time.monotonic() + deadline_sec
    last_state = None
    while time.monotonic() < end:
        try:
            conn = _connect()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT window_type, COUNT(*), COUNT(DISTINCT machine_id) "
                        "FROM stream_window_metrics GROUP BY window_type"
                    )
                    wins = {w: (int(c), int(p)) for w, c, p in cur.fetchall()}
                    cur.execute(
                        """
                        SELECT machine_id, failure_code, COUNT(*),
                               SUM(CASE WHEN detected_at < event_time THEN 1 ELSE 0 END)
                        FROM fact_alert
                        WHERE source='stream'
                        GROUP BY machine_id, failure_code
                        """
                    )
                    rows = cur.fetchall()
                    pairs = {(r[0], r[1]) for r in rows}
                    bad_ts = sum(int(r[3] or 0) for r in rows)
                    healthy_alerts = [r for r in rows if r[0] in ("PUMP-01", "PUMP-05")]
                    last_state = f"windows={wins}, stream_alerts={pairs}"
                    has_1m = wins.get("1m", (0, 0))[1] >= 5
                    has_10m = wins.get("10m", (0, 0))[1] >= 5
                    if has_1m and has_10m and ("PUMP-02", "DRY_RUN") in pairs and ("PUMP-03", "CAVITATION") in pairs:
                        require(bad_ts == 0, "Ditemukan alert dengan detected_at < event_time")
                        require(not healthy_alerts, f"Pompa sehat memicu alert palsu: {healthy_alerts}")
                        print(f"PASS [SPARK] {last_state}")
                        return
            finally:
                conn.close()
        except Exception as exc:
            last_state = str(exc)
        time.sleep(5)
    raise AssertionError(f"Verifikasi Spark streaming timeout ({last_state})")


def verify_flask_dashboard(base_url: str = "http://dashboard:5000"):
    print(f"[E2E] Memeriksa endpoint Dashboard Flask di {base_url}...")
    with urllib.request.urlopen(f"{base_url}/health", timeout=10) as resp:
        require(resp.status == 200, f"/health status {resp.status}")
        health = json.loads(resp.read().decode("utf-8"))
        require(health.get("status") == "ok" and health.get("pumps") == 5 and health.get("sensors") == 20,
                f"Health tidak sesuai: {health}")

    with urllib.request.urlopen(f"{base_url}/", timeout=10) as resp:
        require(resp.status == 200, f"/ status {resp.status}")
        html = resp.read().decode("utf-8")
        require("PUMP-02" in html and "PUMP-03" in html and "Audit Kualitas Data" in html and "<svg" in html,
                "Konten utama / grafik tren SVG dashboard tidak lengkap")

    with urllib.request.urlopen(f"{base_url}/api/overview?days=7", timeout=10) as resp:
        require(resp.status == 200, f"/api/overview status {resp.status}")
        api_data = json.loads(resp.read().decode("utf-8"))
        require(api_data.get("error") is None, f"API error: {api_data.get('error')}")
        require(len(api_data.get("daily", [])) >= 35, f"Data harian 7 hari < 35 baris: {len(api_data.get('daily', []))}")
        require(len(api_data.get("alerts", [])) >= 2, "Alert di API Flask < 2")

    conn = _connect()
    try:
        with conn.cursor() as cur:
            last_day = max(row["date_wib"] for row in api_data["daily"])
            cur.execute(
                "SELECT COUNT(*) FROM fact_alert WHERE date_wib BETWEEN DATE_SUB(%s, INTERVAL 6 DAY) AND %s "
                "OR (source='stream' AND date_wib > %s)",
                (last_day, last_day, last_day),
            )
            db_alerts = cur.fetchone()[0]
    finally:
        conn.close()
    require(api_data["kpi"]["total_alerts"] == db_alerts,
            f"Selisih alert Flask ({api_data['kpi']['total_alerts']}) vs MySQL ({db_alerts})")
    require(sum(row["alert_count"] for row in api_data["rankings"]) == db_alerts,
            "Jumlah alert pada peringkat berbeda dari total periode")
    print(f"PASS [FLASK] /health, /, /api/overview cocok dengan MySQL (alerts={db_alerts}, daily={len(api_data['daily'])})")


def _historical_fact_counts():
    """Hitung baris fakta historis (< hari ini WIB) agar uji idempotensi tidak terpengaruh tick live baru."""
    yesterday_wib = (datetime.now(WIB).date() - timedelta(days=1)).strftime("%Y-%m-%d")
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM fact_machine_daily WHERE date_wib <= %s", (yesterday_wib,))
            daily_cnt = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM fact_downtime_event WHERE source='batch' AND date_wib <= %s", (yesterday_wib,))
            dt_cnt = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM fact_alert WHERE source='batch'")
            alert_cnt = cur.fetchone()[0]
            return {"daily_hist": daily_cnt, "downtime_hist": dt_cnt, "alert_batch": alert_cnt}
    finally:
        conn.close()


def verify_etl_idempotency():
    print("[E2E] Menguji idempotensi pengulangan Batch ETL pada fakta historis...")
    before = _historical_fact_counts()
    subprocess.run([sys.executable, "-m", "src.batch_etl"], check=True)
    after = _historical_fact_counts()
    require(after == before, f"Pengulangan ETL mengubah jumlah baris fakta historis: {before} -> {after}")
    print(f"PASS [IDEMPOTENSI] Fakta historis tetap konsisten setelah ETL diulang: {after}")


def verify_scheduled_run():
    from airflow.models import DagRun
    from airflow.utils import timezone
    from airflow.utils.session import create_session
    from airflow.utils.types import DagRunType

    interval_end = timezone.utcnow().replace(minute=0, second=0, microsecond=0)
    logical_date = interval_end - timedelta(hours=1)
    deadline = time.monotonic() + int(os.getenv("VERIFY_DAG_TIMEOUT", "240"))
    required = {"check_sources", "batch_etl", "verify_warehouse"}
    while True:
        states = {}
        with create_session() as session:
            run = (
                session.query(DagRun)
                .filter(
                    DagRun.dag_id == "pid2b_etl",
                    DagRun.run_type == DagRunType.SCHEDULED,
                    DagRun.execution_date >= logical_date,
                )
                .order_by(DagRun.execution_date.desc())
                .first()
            )
            if run:
                states = {task.task_id: task.state for task in run.get_task_instances(session=session)}
                if run.state == "success":
                    require(required <= states.keys() and all(v == "success" for v in states.values()),
                            f"{run.run_id}: {states}")
                    print(f"PASS [AIRFLOW] {run.run_id}: {states}")
                    return
                require(run.state != "failed", f"{run.run_id}: {states}")
        require(time.monotonic() < deadline, f"Timeout waiting for scheduled pid2b_etl {logical_date}: {states}")
        time.sleep(3)


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "all"
    if mode == "scheduled":
        verify_scheduled_run()
        return
    require(mode in {"all", "warehouse", "idempotency", "streaming", "flask"}, f"Unknown mode: {mode}")
    if mode in ("all", "warehouse"):
        verify_master_and_warehouse()
    if mode in ("all", "idempotency"):
        verify_etl_idempotency()
    if mode in ("all", "streaming"):
        verify_streaming_and_alerts()
    if mode in ("all", "flask"):
        verify_flask_dashboard(os.getenv("DASHBOARD_URL", "http://dashboard:5000"))
    print("PASS [PIPELINE PENUH] Seluruh pemeriksaan end-to-end (Warehouse, Idempotensi, Spark, Flask) lulus.")


if __name__ == "__main__":
    main()
