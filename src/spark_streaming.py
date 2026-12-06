"""Spark Structured Streaming: satu tahap validasi pra-agregasi untuk KPI 1m/10m dan alert per siklus."""
from collections import defaultdict
from datetime import datetime, timezone
from time import sleep
from pathlib import Path
import json
import os

import pymysql
from pymysql.constants import ER
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, MapType

from src.config import kafka_config, mysql_config
from src.streaming_rules import (
    AlertDetector,
    compute_station_total_flow,
    correlate_cycles,
    load_master_rules_from_mysql,
    parse_utc,
    time_key_and_dim_row,
)

PAYLOAD_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("event_id", StringType()),
    StructField("tick_id", IntegerType()),
    StructField("machine_id", StringType()),
    StructField("device_id", StringType()),
    StructField("device_type", StringType()),
    StructField("timestamp", StringType()),
    StructField("data", MapType(StringType(), StringType())),
])


def _connect_mysql():
    cfg = mysql_config()
    return pymysql.connect(
        host=cfg["host"],
        port=cfg["port"],
        user=cfg["user"],
        password=cfg["password"],
        database=cfg["database"],
        autocommit=False,
    )


def _ensure_dim_time(cur, dt_utc: datetime) -> int:
    row = time_key_and_dim_row(dt_utc)
    cur.execute(
        """
        INSERT IGNORE INTO dim_time
        (time_key, full_datetime, date_val, date_wib, hour_val, hour_wib, day_name)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        row,
    )
    return row[0]


TRANSIENT_MYSQL_ERRORS = {ER.LOCK_DEADLOCK, ER.LOCK_WAIT_TIMEOUT, 2003, 2006, 2013}


def _retry_mysql(action):
    for attempt in range(1, 5):
        try:
            return action()
        except pymysql.err.OperationalError as exc:
            code = exc.args[0] if exc.args else None
            if code not in TRANSIENT_MYSQL_ERRORS or attempt == 4:
                raise
            sleep(0.2 * attempt)


def write_window_to_mysql(batch_df, batch_id, window_label: str):
    if batch_df.rdd.isEmpty():
        return
    rows = batch_df.collect()
    _retry_mysql(lambda: _write_window_rows(rows, window_label))


def _write_window_rows(rows, window_label: str):
    conn = _connect_mysql()
    try:
        with conn.cursor() as cur:
            for r in rows:
                cur.execute(
                    """
                    SELECT
                        MAX(CASE WHEN failure_code = 'DRY_RUN' THEN 1 ELSE 0 END),
                        MAX(CASE WHEN failure_code = 'CAVITATION' THEN 1 ELSE 0 END)
                    FROM fact_alert
                    WHERE machine_id = %s
                      AND event_time >= %s AND event_time < %s
                    """,
                    (r["machine_id"], r["win_start"], r["win_end"]),
                )
                flags = cur.fetchone()
                is_dry = int(flags[0] or 0) if flags else 0
                is_cav = int(flags[1] or 0) if flags else 0

                cur.execute(
                    """
                    INSERT INTO stream_window_metrics
                    (window_type, window_start, window_end, machine_id,
                     avg_current_a, max_current_a, avg_flow_m3h, std_flow_m3h,
                     min_suction_bar, station_total_flow_m3h, is_dry_run, is_cavitation)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        avg_current_a=VALUES(avg_current_a),
                        max_current_a=VALUES(max_current_a),
                        avg_flow_m3h=VALUES(avg_flow_m3h),
                        std_flow_m3h=VALUES(std_flow_m3h),
                        min_suction_bar=VALUES(min_suction_bar),
                        is_dry_run=GREATEST(is_dry_run, VALUES(is_dry_run)),
                        is_cavitation=GREATEST(is_cavitation, VALUES(is_cavitation))
                    """,
                    (
                        window_label,
                        r["win_start"],
                        r["win_end"],
                        r["machine_id"],
                        r["avg_current"],
                        r["max_current"],
                        r["avg_flow"],
                        r["std_flow"],
                        r["min_suction"],
                        None,
                        is_dry,
                        is_cav,
                    ),
                )

            # Hitung total debit stasiun dari SEMUA pompa yang sudah tertulis di jendela sama
            for start, end in {(r["win_start"], r["win_end"]) for r in rows}:
                cur.execute(
                    """
                    SELECT machine_id, avg_flow_m3h
                    FROM stream_window_metrics
                    WHERE window_type=%s AND window_start=%s AND window_end=%s
                    """,
                    (window_label, start, end),
                )
                pump_flows = {m: (float(v) if v is not None else None) for m, v in cur.fetchall()}
                total = compute_station_total_flow(pump_flows)
                cur.execute(
                    """
                    UPDATE stream_window_metrics
                    SET station_total_flow_m3h=%s
                    WHERE window_type=%s AND window_start=%s AND window_end=%s
                    """,
                    (total, window_label, start, end),
                )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


class CycleAlertBatchSink:
    """Mengkonsumsi aliran pembacaan yang sudah tervalidasi per (run_id, machine_id, tick_id)."""

    def __init__(self, rules, checkpoint_dir):
        self.detector = AlertDetector(rules, source="stream")
        self._pending = defaultdict(list)
        self.state_file = checkpoint_dir / "_episode_state.json"
        self.last_batch = -1
        if self.state_file.exists():
            with self.state_file.open() as stream:
                state = json.load(stream, object_hook=self._decode_time)
            self.last_batch = state["batch"]
            self.detector.restore(state["detector"])
            self._pending.update((tuple(k), v) for k, v in state["pending"])

    @staticmethod
    def _decode_time(value):
        if set(value) == {"utc_datetime"}:
            return datetime.fromisoformat(value["utc_datetime"])
        return value

    @staticmethod
    def _encode_time(value):
        if isinstance(value, datetime):
            return {"utc_datetime": value.isoformat()}
        raise TypeError(type(value).__name__)

    def __call__(self, batch_df, batch_id):
        rows = batch_df.collect()
        if batch_id <= self.last_batch or not rows:
            return
        self.process(rows)
        # Spark may retry after MySQL commits. Upserts are idempotent and the snapshot is replaced atomically.
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.state_file.with_suffix(".tmp")
        with temporary.open("w") as stream:
            json.dump({"batch": batch_id, "detector": self.detector.snapshot(),
                       "pending": list(self._pending.items())}, stream, default=self._encode_time)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, self.state_file)
        self.last_batch = batch_id

    def process(self, rows):
        for r in rows:
            dt = parse_utc(r["timestamp"])
            if not r["run_id"] or not r["machine_id"] or r["tick_id"] is None or dt is None:
                continue
            cleaned = {
                "run_id": str(r["run_id"]),
                "event_id": r["event_id"],
                "tick_id": int(r["tick_id"]),
                "machine_id": str(r["machine_id"]),
                "device_id": r["device_id"],
                "device_type": r["device_type"],
                "timestamp": r["timestamp"],
                "event_time": dt,
                "data": {
                    "flow_m3h": r["flow_m3h"],
                    "current_a": r["current_a"],
                    "suction_bar": r["suction_bar"],
                    "discharge_bar": r["discharge_bar"],
                    "motor_temp_c": r["motor_temp_c"],
                    "status": r["status"],
                    "downtime_type": r["downtime_type"],
                },
            }
            key = (cleaned["run_id"], cleaned["machine_id"], cleaned["tick_id"])
            self._pending[key].append(cleaned)

        max_tick = {}
        for run_id, machine_id, tick_id in self._pending:
            prev = max_tick.get((run_id, machine_id), -1)
            if tick_id > prev:
                max_tick[(run_id, machine_id)] = tick_id

        ready_readings = []
        done_keys = []
        for key, items in self._pending.items():
            run_id, machine_id, tick_id = key
            distinct_devices = {it["device_type"] for it in items if it.get("device_type")}
            if len(distinct_devices) >= 4 or tick_id <= max_tick[(run_id, machine_id)] - 2:
                ready_readings.extend(items)
                done_keys.append(key)
        for key in done_keys:
            self._pending.pop(key, None)

        if not ready_readings:
            return

        cycles = correlate_cycles(ready_readings)
        detected_now = datetime.now(timezone.utc)
        alerts = self.detector.process_cycles(cycles, detected_override=detected_now)
        if not alerts:
            return

        _retry_mysql(lambda: self._write_alerts(alerts))

    def _write_alerts(self, alerts):
        conn = _connect_mysql()
        try:
            with conn.cursor() as cur:
                for a in alerts:
                    _ensure_dim_time(cur, a["event_time"])
                    cur.execute(
                        """
                        INSERT IGNORE INTO fact_alert
                        (time_key, event_time, detected_at, date_wib, machine_id, device_id,
                         failure_code, episode_key, source, detail)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        (
                            a["time_key"],
                            a["event_time"].strftime("%Y-%m-%d %H:%M:%S"),
                            a["detected_at"].strftime("%Y-%m-%d %H:%M:%S"),
                            a["date_wib"],
                            a["machine_id"],
                            a["device_id"],
                            a["failure_code"],
                            a["episode_key"],
                            a["source"],
                            a["detail"],
                        ),
                    )
                    if a["failure_code"] in ("DRY_RUN", "CAVITATION"):
                        flag_col = "is_dry_run" if a["failure_code"] == "DRY_RUN" else "is_cavitation"
                        cur.execute(
                            f"""
                            UPDATE stream_window_metrics
                            SET {flag_col} = 1
                            WHERE machine_id = %s
                              AND window_start <= %s AND window_end > %s
                            """,
                            (
                                a["machine_id"],
                                a["event_time"].strftime("%Y-%m-%d %H:%M:%S"),
                                a["event_time"].strftime("%Y-%m-%d %H:%M:%S"),
                            ),
                        )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


def build_window_agg(clean_df, duration_str: str):
    win_col = F.window("event_time", duration_str)
    return (
        clean_df.groupBy(win_col.alias("w"), "machine_id")
        .agg(
            F.round(F.avg("current_a"), 2).alias("avg_current"),
            F.round(F.max("current_a"), 2).alias("max_current"),
            F.round(F.avg("flow_m3h"), 2).alias("avg_flow"),
            F.round(F.stddev_pop("flow_m3h"), 2).alias("std_flow"),
            F.round(F.min("suction_bar"), 2).alias("min_suction"),
        )
        .select(
            F.col("w.start").alias("win_start"),
            F.col("w.end").alias("win_end"),
            "machine_id",
            "avg_current",
            "max_current",
            "avg_flow",
            "std_flow",
            "min_suction",
        )
    )


def main():
    conn = _connect_mysql()
    try:
        rules = load_master_rules_from_mysql(conn)
    finally:
        conn.close()

    kcfg = kafka_config()
    spark = (
        SparkSession.builder.appName("PID2B-Pump-Streaming")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kcfg["bootstrap"])
        .option("subscribe", kcfg["topic"])
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    f_lo, f_hi = rules.flow_bounds
    c_lo, c_hi = rules.current_bounds
    s_lo, s_hi = rules.suction_bounds
    d_lo, d_hi = rules.discharge_bounds
    t_lo, t_hi = rules.motor_temp_bounds

    raw_status = F.upper(F.trim(F.col("data")["status"]))
    norm_status = (
        F.when(raw_status.isin("RUN", "RUNNING"), F.lit("RUN"))
        .when(raw_status.isin("DOWN", "STOP", "STOPPED"), F.lit("DOWN"))
        .when(raw_status.isin("PLANNED_DOWN", "MAINTENANCE"), F.lit("PLANNED_DOWN"))
        .otherwise(raw_status)
    )

    # Satu mekanisme validasi bersama (dedup, normalisasi status, batas fisik master data MySQL)
    # Dipakai bersama oleh KPI jendela 1m/10m dan deteksi alert per siklus
    validated = (
        raw_stream.select(F.from_json(F.col("value").cast("string"), PAYLOAD_SCHEMA).alias("j"))
        .select("j.*")
        .filter(F.col("event_id").isNotNull() & F.col("machine_id").isNotNull())
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .filter(F.col("event_time").isNotNull())
        .withWatermark("event_time", "30 seconds")
        .dropDuplicates(["event_id", "event_time"])
        .withColumn("raw_flow", F.col("data")["flow_m3h"].cast("double"))
        .withColumn("raw_current", F.col("data")["current_a"].cast("double"))
        .withColumn("raw_suction", F.col("data")["suction_bar"].cast("double"))
        .withColumn("raw_discharge", F.col("data")["discharge_bar"].cast("double"))
        .withColumn("raw_temp", F.col("data")["motor_temp_c"].cast("double"))
        .select(
            "run_id",
            "event_id",
            "tick_id",
            "machine_id",
            "device_id",
            "device_type",
            "timestamp",
            "event_time",
            F.when((F.col("raw_flow") >= f_lo) & (F.col("raw_flow") <= f_hi), F.col("raw_flow")).alias("flow_m3h"),
            F.when((F.col("raw_current") >= c_lo) & (F.col("raw_current") <= c_hi), F.col("raw_current")).alias("current_a"),
            F.when((F.col("raw_suction") >= s_lo) & (F.col("raw_suction") <= s_hi), F.col("raw_suction")).alias("suction_bar"),
            F.when((F.col("raw_discharge") >= d_lo) & (F.col("raw_discharge") <= d_hi), F.col("raw_discharge")).alias("discharge_bar"),
            F.when((F.col("raw_temp") >= t_lo) & (F.col("raw_temp") <= t_hi), F.col("raw_temp")).alias("motor_temp_c"),
            norm_status.alias("status"),
            F.lower(F.trim(F.col("data")["downtime_type"])).alias("downtime_type"),
        )
    )

    agg_1m = build_window_agg(validated, "1 minute")
    agg_10m = build_window_agg(validated, "10 minutes")

    checkpoints = Path("/opt/spark/work-dir/checkpoints") / kcfg["topic"]
    agg_1m.writeStream.outputMode("update").option(
        "checkpointLocation", str(checkpoints / "1m")
    ).foreachBatch(lambda df, bid: write_window_to_mysql(df, bid, "1m")).start()

    agg_10m.writeStream.outputMode("update").option(
        "checkpointLocation", str(checkpoints / "10m")
    ).foreachBatch(lambda df, bid: write_window_to_mysql(df, bid, "10m")).start()

    alert_sink = CycleAlertBatchSink(rules, checkpoints / "alerts")
    validated.writeStream.outputMode("append").option(
        "checkpointLocation", str(checkpoints / "alerts")
    ).foreachBatch(alert_sink).start()

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
