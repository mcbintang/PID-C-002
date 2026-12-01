import os
from datetime import datetime, timezone
import pandas as pd
import pymysql
from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "pid2b_raw")
MONGO_COLL = os.getenv("MONGO_COLL", "telemetry")

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "pid2b_root")
MYSQL_DB = os.getenv("MYSQL_DB", "pid2b_dw")

DAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def main():
    print("[ETL] Membaca data telemetri dari MongoDB...")
    client = MongoClient(MONGO_URI)
    cursor = client[MONGO_DB][MONGO_COLL].find({}, {"raw_payload": 1, "_id": 0})
    records = []
    for doc in cursor:
        p = doc.get("raw_payload", {})
        d = p.get("data", {}) or {}
        records.append({
            "event_id": p.get("event_id"),
            "machine_id": p.get("machine_id"),
            "timestamp": p.get("timestamp"),
            "flow_m3h": d.get("flow_m3h"),
            "current_a": d.get("current_a"),
            "suction_bar": d.get("suction_bar"),
            "discharge_bar": d.get("discharge_bar"),
            "status": d.get("status"),
        })

    injection = client[MONGO_DB]["injection_audit"].find_one({}, {"_id": 0}, sort=[("created_at", -1)]) or {}

    df = pd.DataFrame(records)
    total_raw = len(df)
    print(f"[ETL] Total raw records terbaca: {total_raw:,}")

    # 1. Deduplikasi berdasarkan event_id
    df = df.dropna(subset=["event_id", "machine_id", "timestamp"])
    before_dedup = len(df)
    df = df.drop_duplicates(subset=["event_id"], keep="first").copy()
    duplicate_dropped = before_dedup - len(df)

    # 2. Standarisasi format status
    inconsistent_fixed = 0
    if "status" in df.columns:
        mask_st = df["status"].notna()
        raw_st = df.loc[mask_st, "status"].astype(str)
        clean_st = raw_st.str.strip().str.upper().replace({"RUNNING": "RUN", "STOPPED": "STOP"})
        inconsistent_fixed = int((raw_st != clean_st).sum())
        df.loc[mask_st, "status"] = clean_st

    # 3. Parsing timestamp & pembulatan per 5-menit / 1-jam untuk menggabungkan multi-sensor per mesin
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df = df.dropna(subset=["ts"])
    df["slot_5m"] = df["ts"].dt.floor("5min")

    for col in ["flow_m3h", "current_a", "suction_bar", "discharge_bar"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Gabungkan sensor per (machine_id, slot_5m)
    merged = (
        df.groupby(["machine_id", "slot_5m"], as_index=False)
        .agg({
            "flow_m3h": "mean",
            "current_a": "mean",
            "suction_bar": "mean",
            "discharge_bar": "mean",
            "status": lambda s: s.dropna().iloc[0] if len(s.dropna()) > 0 else "RUN",
        })
        .sort_values(["machine_id", "slot_5m"])
    )

    # 3b. Hitung missing value ASLI (sebelum out-of-range dijadikan NaN agar tidak terhitung dobel)
    sensor_cols = ["flow_m3h", "current_a", "suction_bar", "discharge_bar"]
    missing_fixed = int(sum(merged[c].isna().sum() for c in sensor_cols))

    # 4. Deteksi & perbaikan Out-of-Range
    out_of_range_fixed = 0
    bounds = {
        "flow_m3h": (0.0, 500.0),
        "current_a": (0.0, 150.0),
        "suction_bar": (0.0, 10.0),
        "discharge_bar": (0.0, 15.0),
    }
    for col, (lo, hi) in bounds.items():
        bad = merged[col].notna() & ((merged[col] < lo) | (merged[col] > hi))
        out_of_range_fixed += int(bad.sum())
        merged.loc[bad, col] = pd.NA

    # 5. Deteksi Stuck Sensor: nilai flow_m3h identik >= STUCK_MIN_RUN slot berturut-turut pada mesin yang sama.
    #    Slot berstatus gangguan/DOWN dikecualikan karena debit konstan saat gangguan adalah anomali nyata, bukan sensor rusak.
    STUCK_MIN_RUN = 6
    fault_status = {"FAULT_CAVITATION", "FAULT_DRY_RUN", "FAULT", "DOWN"}
    stuck_flagged = 0       # jumlah baris (slot) yang ditandai stuck
    stuck_episodes = 0      # jumlah episode stuck terdeteksi
    merged["is_stuck"] = False
    for m_id, grp in merged.groupby("machine_id"):
        flow = grp["flow_m3h"]
        run_id_s = (flow != flow.shift()).cumsum()
        run_len = flow.groupby(run_id_s).transform("size")
        stuck_mask = flow.notna() & (run_len >= STUCK_MIN_RUN) & (~grp["status"].isin(fault_status))
        stuck_flagged += int(stuck_mask.sum())
        stuck_episodes += int(run_id_s[stuck_mask].nunique())
        merged.loc[grp.index[stuck_mask.values], "is_stuck"] = True
    # Penanganan: nilai stuck dianggap tidak valid lalu diimputasi bersama missing value
    merged.loc[merged["is_stuck"], "flow_m3h"] = float("nan")

    # 6. Imputasi Missing Values (forward/backward fill per mesin)
    for col in sensor_cols:
        merged[col] = merged.groupby("machine_id")[col].ffill().bfill()

    # 7. Ekstrak Downtime Events dari urutan status FAULT_* / STOP
    merged["is_unplanned_down"] = merged["status"].isin(["FAULT_CAVITATION", "FAULT_DRY_RUN", "FAULT"])
    downtime_events = []
    for m_id, grp in merged.groupby("machine_id"):
        grp = grp.sort_values("slot_5m").reset_index(drop=True)
        in_fault = False
        start_t = None
        f_code = None
        for i, row in grp.iterrows():
            if row["is_unplanned_down"] and not in_fault:
                in_fault = True
                start_t = row["slot_5m"]
                f_code = row["status"].replace("FAULT_", "")
            elif not row["is_unplanned_down"] and in_fault:
                end_t = row["slot_5m"]
                dur = int((end_t - start_t).total_seconds())
                if dur > 0:
                    downtime_events.append((
                        start_t.strftime("%Y-%m-%d %H:%M:%S"),
                        end_t.strftime("%Y-%m-%d %H:%M:%S"),
                        m_id,
                        f_code,
                        dur,
                    ))
                in_fault = False
        if in_fault and start_t is not None:
            end_t = grp.iloc[-1]["slot_5m"] + pd.Timedelta(minutes=5)
            dur = int((end_t - start_t).total_seconds())
            downtime_events.append((
                start_t.strftime("%Y-%m-%d %H:%M:%S"),
                end_t.strftime("%Y-%m-%d %H:%M:%S"),
                m_id,
                f_code,
                dur,
            ))

    # 8. Agregasi Hourly untuk dim_time dan fact_machine_hourly
    merged["hour_dt"] = merged["slot_5m"].dt.floor("1h")
    merged["run_sec"] = (~merged["is_unplanned_down"]).astype(int) * 300
    merged["down_sec"] = merged["is_unplanned_down"].astype(int) * 300

    hourly = (
        merged.groupby(["hour_dt", "machine_id"], as_index=False)
        .agg(
            avg_flow_m3h=("flow_m3h", "mean"),
            avg_current_a=("current_a", "mean"),
            avg_suction_bar=("suction_bar", "mean"),
            avg_discharge_bar=("discharge_bar", "mean"),
            run_seconds=("run_sec", "sum"),
            unplanned_down_seconds=("down_sec", "sum"),
        )
    )
    total_sec = (hourly["run_seconds"] + hourly["unplanned_down_seconds"]).clip(lower=1)
    hourly["availability_pct"] = ((hourly["run_seconds"] / total_sec) * 100.0).round(2)

    # 9. Tulis ke MySQL Data Warehouse
    conn = pymysql.connect(
        host=MYSQL_HOST, user=MYSQL_USER, password=MYSQL_PASSWORD, database=MYSQL_DB, autocommit=True
    )
    try:
        with conn.cursor() as cur:
            # Populate dim_time
            unique_hours = sorted(hourly["hour_dt"].unique())
            for h in unique_hours:
                h_ts = pd.Timestamp(h)
                t_key = int(h_ts.strftime("%Y%m%d%H"))
                cur.execute(
                    """
                    INSERT IGNORE INTO dim_time (time_key, full_datetime, date_val, hour_val, day_name)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (
                        t_key,
                        h_ts.strftime("%Y-%m-%d %H:%M:%S"),
                        h_ts.strftime("%Y-%m-%d"),
                        int(h_ts.hour),
                        DAY_NAMES[h_ts.weekday()],
                    ),
                )

            # Refresh fact_machine_hourly
            cur.execute("DELETE FROM fact_machine_hourly")
            hourly_rows = []
            for _, r in hourly.iterrows():
                h_ts = pd.Timestamp(r["hour_dt"])
                t_key = int(h_ts.strftime("%Y%m%d%H"))
                hourly_rows.append((
                    t_key,
                    r["machine_id"],
                    round(float(r["avg_flow_m3h"]), 2),
                    round(float(r["avg_current_a"]), 2),
                    round(float(r["avg_suction_bar"]), 2),
                    round(float(r["avg_discharge_bar"]), 2),
                    int(r["run_seconds"]),
                    int(r["unplanned_down_seconds"]),
                    float(r["availability_pct"]),
                ))
            cur.executemany(
                """
                INSERT INTO fact_machine_hourly
                (time_key, machine_id, avg_flow_m3h, avg_current_a, avg_suction_bar, avg_discharge_bar,
                 run_seconds, unplanned_down_seconds, availability_pct)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                hourly_rows,
            )

            # Refresh fact_downtime_event
            cur.execute("DELETE FROM fact_downtime_event")
            if downtime_events:
                cur.executemany(
                    """
                    INSERT INTO fact_downtime_event
                    (start_time, end_time, machine_id, failure_code, duration_seconds)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    downtime_events,
                )

            # Pastikan kolom ground truth ada (database lama dibuat sebelum kolom ini ditambahkan)
            cur.execute(
                "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'dq_audit_log'", (MYSQL_DB,))
            existing = {row[0] for row in cur.fetchall()}
            for col in ["duplicate_injected", "missing_injected", "out_of_range_injected",
                        "inconsistent_format_injected", "stuck_sensor_injected", "stuck_episodes_detected"]:
                if col not in existing:
                    cur.execute(f"ALTER TABLE dq_audit_log ADD COLUMN {col} INT DEFAULT NULL")

            # Insert ke dq_audit_log (tertangkap + disisipkan)
            cur.execute(
                """
                INSERT INTO dq_audit_log
                (batch_run_time, total_raw_records, duplicate_dropped, missing_fixed,
                 out_of_range_fixed, inconsistent_format_fixed, stuck_sensor_flagged,
                 duplicate_injected, missing_injected, out_of_range_injected,
                 inconsistent_format_injected, stuck_sensor_injected, stuck_episodes_detected)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                    total_raw,
                    duplicate_dropped,
                    missing_fixed,
                    out_of_range_fixed,
                    inconsistent_fixed,
                    stuck_flagged,
                    injection.get("duplicate"),
                    injection.get("missing"),
                    injection.get("out_of_range"),
                    injection.get("inconsistent_format"),
                    injection.get("stuck_rows"),
                    stuck_episodes,
                ),
            )
    finally:
        conn.close()

    print(f"[ETL] Selesai! Hourly rows: {len(hourly_rows):,} | Downtime events: {len(downtime_events)}")
    print(f"[DQ AUDIT] Raw={total_raw:,}")
    def line(name, injected, caught):
        inj = "n/a" if injected is None else injected
        print(f"[DQ AUDIT] {name:<20} disisipkan={inj} | tertangkap={caught}")
    line("duplikat", injection.get("duplicate"), duplicate_dropped)
    line("missing", injection.get("missing"), missing_fixed)
    line("out-of-range", injection.get("out_of_range"), out_of_range_fixed)
    line("format inkonsisten", injection.get("inconsistent_format"), inconsistent_fixed)
    line("stuck (baris)", injection.get("stuck_rows"), stuck_flagged)
    print(f"[DQ AUDIT] stuck episode terdeteksi={stuck_episodes} (disisipkan={injection.get('stuck_episodes', 'n/a')})")

if __name__ == "__main__":
    main()