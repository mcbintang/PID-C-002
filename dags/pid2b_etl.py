"""DAG Airflow PID Topik 2B (Stasiun Pompa Air).

pid2b_etl           : terjadwal tiap jam -> cek sumber -> ETL Pandas + data quality -> cek warehouse
pid2b_backfill_7d   : dijalankan manual (sekali) -> generate data historis 7 hari ke MongoDB

Konfigurasi koneksi dibaca dari environment container Airflow
(MONGO_URI, MYSQL_HOST, ...), sama seperti skrip src/batch_etl.py.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PROJECT_DIR = "/opt/pid2b"  # tempat ./src di-mount (lihat docker-compose.yml)

DEFAULT_ARGS = {
    "owner": "pid2b",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def check_sources():
    """Pastikan MongoDB berisi data mentah sebelum ETL dijalankan."""
    from pymongo import MongoClient

    uri = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
    coll = MongoClient(uri, serverSelectionTimeoutMS=5000)["pid2b_raw"]["telemetry"]
    total = coll.estimated_document_count()
    print(f"[check_sources] dokumen di pid2b_raw.telemetry: {total:,}")
    if total == 0:
        raise ValueError("MongoDB kosong: jalankan DAG pid2b_backfill_7d atau nyalakan simulator.")


def verify_warehouse():
    """Pastikan tabel fakta terisi dan audit DQ terbaru tercatat."""
    import pymysql

    conn = pymysql.connect(
        host=os.getenv("MYSQL_HOST", "mysql"),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", "pid2b_root"),
        database=os.getenv("MYSQL_DB", "pid2b_dw"),
    )
    try:
        with conn.cursor() as cur:
            counts = {}
            for table in ("fact_machine_hourly", "fact_downtime_event", "dq_audit_log"):
                cur.execute(f"SELECT COUNT(*) FROM {table}")
                counts[table] = cur.fetchone()[0]
    finally:
        conn.close()
    print(f"[verify_warehouse] {counts}")
    if counts["fact_machine_hourly"] == 0 or counts["dq_audit_log"] == 0:
        raise ValueError(f"Warehouse belum terisi dengan benar: {counts}")


with DAG(
    dag_id="pid2b_etl",
    description="ETL Pandas + data quality ke warehouse star schema (MySQL)",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["pid2b", "etl"],
) as etl_dag:
    t_check = PythonOperator(task_id="check_sources", python_callable=check_sources)
    t_etl = BashOperator(
        task_id="batch_etl",
        bash_command=f"cd {PROJECT_DIR} && python -m src.batch_etl",
    )
    t_verify = PythonOperator(task_id="verify_warehouse", python_callable=verify_warehouse)

    t_check >> t_etl >> t_verify


with DAG(
    dag_id="pid2b_backfill_7d",
    description="Generate data historis 7 hari ke MongoDB (manual trigger)",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["pid2b", "backfill"],
) as backfill_dag:
    BashOperator(
        task_id="backfill_7d",
        bash_command=f"cd {PROJECT_DIR} && python -m src.backfill_7d",
    )