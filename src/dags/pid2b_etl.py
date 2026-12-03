"""DAG Airflow PID Topik 2B (Stasiun Pompa Air).

pid2b_etl         : terjadwal otomatis tiap jam (@hourly) -> cek sumber -> ETL Pandas + DQ -> verifikasi cakupan 7 hari
pid2b_backfill_7d : manual trigger (idempoten) -> generate riwayat 7 hari ke MongoDB -> jalankan ETL
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PROJECT_DIR = "/opt/pid2b"

DEFAULT_ARGS = {
    "owner": "pid2b",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def check_sources():
    """Pastikan MongoDB berisi data mentah sebelum ETL dijalankan."""
    from pymongo import MongoClient
    from src.config import mongo_config

    mcfg = mongo_config()
    with MongoClient(mcfg["uri"], serverSelectionTimeoutMS=5000) as client:
        total = client[mcfg["db"]][mcfg["collection"]].estimated_document_count()
    print(f"[check_sources] dokumen di {mcfg['db']}.{mcfg['collection']}: {total:,}")
    if total == 0:
        raise ValueError("MongoDB kosong: jalankan DAG pid2b_backfill_7d atau nyalakan simulator.")


def verify_warehouse():
    """Verifikasi kelengkapan rentang waktu >= 7 hari untuk seluruh pompa dan keberadaan audit DQ."""
    import pymysql
    from src.availability import verify_warehouse_coverage
    from src.config import mysql_config

    dbcfg = mysql_config()
    conn = pymysql.connect(
        host=dbcfg["host"],
        port=dbcfg["port"],
        user=dbcfg["user"],
        password=dbcfg["password"],
        database=dbcfg["database"],
    )
    try:
        with conn.cursor() as cur:
            counts = {}
            for table in ("fact_machine_hourly", "fact_machine_daily", "fact_downtime_event", "fact_alert", "dq_audit_log"):
                cur.execute(f"SELECT COUNT(*) FROM {table}")
                counts[table] = cur.fetchone()[0]

            covered, coverage = verify_warehouse_coverage(cur)
    finally:
        conn.close()

    print(f"[verify_warehouse] counts={counts}")
    print(f"[verify_warehouse] coverage={coverage}")
    if counts["fact_machine_daily"] == 0 or counts["dq_audit_log"] == 0:
        raise ValueError(f"Warehouse belum terisi dengan benar: {counts}")
    if not covered:
        raise ValueError(f"Cakupan 7 hari belum terpenuhi: {coverage}")


with DAG(
    dag_id="pid2b_etl",
    description="ETL Pandas terjadwal + data quality + availability harian WIB ke star schema MySQL",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["pid2b", "etl", "scheduled"],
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
    description="Generate riwayat 7 hari (idempoten) ke MongoDB lalu jalankan ETL",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["pid2b", "backfill"],
) as backfill_dag:
    t_bf = BashOperator(
        task_id="backfill_7d",
        bash_command=f"cd {PROJECT_DIR} && python -m src.backfill_7d",
    )
    t_load = BashOperator(
        task_id="batch_etl_after_backfill",
        bash_command=f"cd {PROJECT_DIR} && python -m src.batch_etl",
    )
    t_v = PythonOperator(task_id="verify_warehouse", python_callable=verify_warehouse)
    t_bf >> t_load >> t_v
