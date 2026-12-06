"""Tahap 2 ETL: Pemuatan star schema MySQL, availability harian WIB, dan derivasi alert historis idempoten."""
from itertools import groupby
from datetime import datetime, timedelta, timezone
import os
import pandas as pd
import pymysql
from pymongo import MongoClient

from .availability import compute_daily_wib_and_downtime, verify_seven_day_coverage
from .config import mongo_config, mysql_config
from .dq_cleaning import clean_readings_and_audit, reconcile_live_injection_truth
from .streaming_rules import AlertDetector, load_master_rules_from_mysql, time_key_and_dim_row


def _ensure_dim_time_rows(cur, datetimes_utc: list):
    unique_hours = {dt.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0) for dt in datetimes_utc}
    rows = [time_key_and_dim_row(h) for h in sorted(unique_hours)]
    if rows:
        cur.executemany(
            """
            INSERT IGNORE INTO dim_time
            (time_key, full_datetime, date_val, date_wib, hour_val, hour_wib, day_name)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            rows,
        )


def main():
    mcfg = mongo_config()
    dbcfg = mysql_config()
    lookback_days = int(os.getenv("ETL_LOOKBACK_DAYS", "8"))
    end = datetime.now(timezone.utc)
    cutoff_utc = end - timedelta(days=lookback_days)

    print(f"[ETL] Membaca data telemetri {lookback_days} hari terakhir dari MongoDB...")
    client = MongoClient(mcfg["uri"], serverSelectionTimeoutMS=5000)
    try:
        coll = client[mcfg["db"]][mcfg["collection"]]
        coll.create_index([("ingested_at", 1)], name="etl_ingested_at")
        journal = client[mcfg["db"]]["live_injection_ticks"]
        injection_truth = client[mcfg["db"]]["injection_audit"].find_one(
            {}, {"_id": 0}, sort=[("created_at", -1)]
        ) or {}
        truths = {injection_truth.get("run_id"): injection_truth}
    except Exception:
        client.close()
        raise

    conn = pymysql.connect(
        host=dbcfg["host"],
        port=dbcfg["port"],
        user=dbcfg["user"],
        password=dbcfg["password"],
        database=dbcfg["database"],
        autocommit=False,
    )
    try:
        rules = load_master_rules_from_mysql(conn)

        # Tahap 1: Cleaning pra-agregasi & audit DQ pada cakupan sesi & satuan konsisten
        cursor = coll.find(
            {"ingested_at": {"$gte": cutoff_utc, "$lt": end}}, {"raw_payload": 1, "_id": 0}
        ).sort([("raw_payload.machine_id", 1), ("raw_payload.run_id", 1),
                ("raw_payload.tick_id", 1), ("_id", 1)]).allow_disk_use(True).batch_size(1000)
        hourly_rows, daily_rows, downtime_events, historical_alerts = [], [], [], []
        reports_by_run = {}
        observed_ticks = {}
        columns = ["flow_m3h", "current_a", "suction_bar", "discharge_bar", "motor_temp_c"]
        with cursor:
            for machine, documents in groupby(cursor, key=lambda d: d["raw_payload"].get("machine_id")):
                cycles = []
                for run, series in groupby(documents, key=lambda d: d["raw_payload"].get("run_id")):
                    cleaned, report = clean_readings_and_audit(series, rules, run, truths.get(run))
                    if cleaned and machine and run and not str(run).startswith("backfill-7d"):
                        run_devices = observed_ticks.setdefault(run, {})
                        for cycle in cleaned:
                            tick = cycle.get("tick_id")
                            if tick is None:
                                continue
                            for device_id in cycle.get("devices", {}).values():
                                prev = run_devices.get(device_id)
                                run_devices[device_id] = (tick, tick) if prev is None else (min(prev[0], tick), max(prev[1], tick))
                    if run not in reports_by_run:
                        reports_by_run[run] = report
                    else:
                        for key, value in report.items():
                            if key == "total_raw_records" or key.endswith(("_fixed", "_dropped", "_flagged", "_detected")):
                                reports_by_run[run][key] += value
                    if str(run).startswith("backfill-7d"):
                        historical_alerts.extend(AlertDetector(rules, source="batch").process_cycles(cleaned))
                    if cleaned:
                        frame = pd.DataFrame.from_records(cleaned, columns=columns).ffill().bfill()
                        for cycle, values in zip(cleaned, frame.itertuples(index=False, name=None)):
                            for col, val in zip(columns, values):
                                cycle[col] = None if pd.isna(val) else float(val)
                    cycles.extend(cleaned)
                hours, days, events = compute_daily_wib_and_downtime(cycles)
                hourly_rows.extend(hours)
                daily_rows.extend(days)
                downtime_events.extend(events)
        for run, ranges in observed_ticks.items():
            journal_docs = list(journal.find(
                {"run_id": run, "event_time": {"$gte": cutoff_utc - timedelta(minutes=5), "$lt": end + timedelta(minutes=1)}},
                {"_id": 1, "run_id": 1, "tick_id": 1, "missing": 1, "out_of_range": 1,
                 "inconsistent_format": 1, "machines": 1, "devices": 1},
            ))
            if journal_docs:
                truth = reconcile_live_injection_truth(run, journal_docs, ranges)
                reports_by_run[run]["missing_injected"] = truth["missing"]
                reports_by_run[run]["out_of_range_injected"] = truth["out_of_range"]
                reports_by_run[run]["inconsistent_format_injected"] = truth["inconsistent_format"]
        if not reports_by_run:
            raise ValueError("Tidak ada dokumen mentah di MongoDB untuk diproses.")
        for run in truths.keys() - reports_by_run.keys() - {None}:
            _, reports_by_run[run] = clean_readings_and_audit([], rules, run, truths[run])
        reports = list(reports_by_run.values())

        ok_cov, cov_msg = verify_seven_day_coverage(hourly_rows, daily_rows)
        print(f"[ETL] Cek cakupan 7 hari: {cov_msg} (ok={ok_cov})")

        all_dts = (
            [r["hour_dt"] for r in hourly_rows]
            + [r["day_start_utc"] for r in daily_rows]
            + [e["start_time"] for e in downtime_events]
            + [a["event_time"] for a in historical_alerts]
        )

        with conn.cursor() as cur:
            _ensure_dim_time_rows(cur, all_dts)

            # Idempoten: upsert fact_machine_hourly (tidak menggandakan baris saat ETL diulang)
            if hourly_rows:
                cur.executemany(
                    """
                    INSERT INTO fact_machine_hourly
                    (time_key, machine_id, avg_flow_m3h, avg_current_a, avg_suction_bar, avg_discharge_bar,
                     run_seconds, unplanned_down_seconds, planned_down_seconds, availability_pct)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        avg_flow_m3h=VALUES(avg_flow_m3h),
                        avg_current_a=VALUES(avg_current_a),
                        avg_suction_bar=VALUES(avg_suction_bar),
                        avg_discharge_bar=VALUES(avg_discharge_bar),
                        run_seconds=VALUES(run_seconds),
                        unplanned_down_seconds=VALUES(unplanned_down_seconds),
                        planned_down_seconds=VALUES(planned_down_seconds),
                        availability_pct=VALUES(availability_pct)
                    """,
                    [
                        (
                            r["time_key"], r["machine_id"], r["avg_flow_m3h"], r["avg_current_a"],
                            r["avg_suction_bar"], r["avg_discharge_bar"], r["run_seconds"],
                            r["unplanned_down_seconds"], r["planned_down_seconds"], r["availability_pct"],
                        )
                        for r in hourly_rows
                    ],
                )

            # Idempoten: upsert fact_machine_daily (per pompa per tanggal WIB)
            if daily_rows:
                cur.executemany(
                    """
                    INSERT INTO fact_machine_daily
                    (date_wib, time_key, machine_id, avg_flow_m3h, avg_current_a, avg_suction_bar,
                     avg_discharge_bar, run_seconds, unplanned_down_seconds, planned_down_seconds, availability_pct)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        time_key=VALUES(time_key),
                        avg_flow_m3h=VALUES(avg_flow_m3h),
                        avg_current_a=VALUES(avg_current_a),
                        avg_suction_bar=VALUES(avg_suction_bar),
                        avg_discharge_bar=VALUES(avg_discharge_bar),
                        run_seconds=VALUES(run_seconds),
                        unplanned_down_seconds=VALUES(unplanned_down_seconds),
                        planned_down_seconds=VALUES(planned_down_seconds),
                        availability_pct=VALUES(availability_pct)
                    """,
                    [
                        (
                            r["date_wib"], r["time_key"], r["machine_id"], r["avg_flow_m3h"],
                            r["avg_current_a"], r["avg_suction_bar"], r["avg_discharge_bar"],
                            r["run_seconds"], r["unplanned_down_seconds"], r["planned_down_seconds"],
                            r["availability_pct"],
                        )
                        for r in daily_rows
                    ],
                )

            # Idempoten: ganti hanya baris batch downtime agar pengulangan tidak menggandakan
            cur.execute("DELETE FROM fact_downtime_event WHERE source = 'batch'")
            if downtime_events:
                cur.executemany(
                    """
                    INSERT INTO fact_downtime_event
                    (time_key, start_time, end_time, date_wib, machine_id, failure_code,
                     downtime_type, duration_seconds, source)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        end_time=VALUES(end_time),
                        duration_seconds=VALUES(duration_seconds),
                        downtime_type=VALUES(downtime_type)
                    """,
                    [
                        (
                            e["time_key"], e["start_time"].strftime("%Y-%m-%d %H:%M:%S"),
                            e["end_time"].strftime("%Y-%m-%d %H:%M:%S"), e["date_wib"],
                            e["machine_id"], e["failure_code"], e["downtime_type"],
                            e["duration_seconds"], e["source"],
                        )
                        for e in downtime_events
                    ],
                )

            # Idempoten: ganti hanya alert historis batch (pertahankan alert live stream)
            cur.execute("DELETE FROM fact_alert WHERE source = 'batch'")
            if historical_alerts:
                cur.executemany(
                    """
                    INSERT IGNORE INTO fact_alert
                    (time_key, event_time, detected_at, date_wib, machine_id, device_id,
                     failure_code, episode_key, source, detail)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    [
                        (
                            a["time_key"], a["event_time"].strftime("%Y-%m-%d %H:%M:%S"),
                            a["detected_at"].strftime("%Y-%m-%d %H:%M:%S"), a["date_wib"],
                            a["machine_id"], a["device_id"], a["failure_code"],
                            a["episode_key"], a["source"], a["detail"],
                        )
                        for a in historical_alerts
                    ],
                )

            # Catat log audit DQ terbaru (sesi & satuan konsisten)
            for dq_report in reports:
                cur.execute(
                    """
                    INSERT INTO dq_audit_log
                    (batch_run_time, scope_run_id, counting_unit, total_raw_records,
                     duplicate_dropped, missing_fixed, out_of_range_fixed,
                     inconsistent_format_fixed, stuck_sensor_flagged,
                     duplicate_injected, missing_injected, out_of_range_injected,
                     inconsistent_format_injected, stuck_sensor_injected, stuck_episodes_detected)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                        dq_report["scope_run_id"],
                        dq_report["counting_unit"],
                        dq_report["total_raw_records"],
                        dq_report["duplicate_dropped"],
                        dq_report["missing_fixed"],
                        dq_report["out_of_range_fixed"],
                        dq_report["inconsistent_format_fixed"],
                        dq_report["stuck_sensor_flagged"],
                        dq_report["duplicate_injected"],
                        dq_report["missing_injected"],
                        dq_report["out_of_range_injected"],
                        dq_report["inconsistent_format_injected"],
                        dq_report["stuck_sensor_injected"],
                        dq_report["stuck_episodes_detected"],
                    ),
                )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
        client.close()

    print(
        f"[ETL] Selesai! Hourly={len(hourly_rows):,} | Daily(WIB)={len(daily_rows):,} | "
        f"Downtime={len(downtime_events)} | HistoricalAlerts={len(historical_alerts)}"
    )
    for dq_report in reports:
        print(f"[DQ AUDIT] scope={dq_report['scope_run_id']} unit={dq_report['counting_unit']} raw={dq_report['total_raw_records']:,}")
        for label, inj_k, det_k in (
            ("duplikat", "duplicate_injected", "duplicate_dropped"),
            ("missing", "missing_injected", "missing_fixed"),
            ("out-of-range", "out_of_range_injected", "out_of_range_fixed"),
            ("format inkonsisten", "inconsistent_format_injected", "inconsistent_format_fixed"),
            ("stuck (baris)", "stuck_sensor_injected", "stuck_sensor_flagged"),
        ):
            inj = "n/a" if dq_report[inj_k] is None else dq_report[inj_k]
            print(f"[DQ AUDIT] {label:<20} disisipkan={inj} | tertangkap={dq_report[det_k]}")


if __name__ == "__main__":
    main()
