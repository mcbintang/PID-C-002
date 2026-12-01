import os
from collections import defaultdict
import pymysql
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, MapType

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "pump.telemetry.raw")
MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql")
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "pid2b_root")
MYSQL_DB = os.getenv("MYSQL_DB", "pid2b_dw")
CAV_THRESHOLD = float(os.getenv("CAVITATION_THRESHOLD_BAR", "0.5"))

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


def write_window_to_mysql(batch_df, batch_id, window_label):
    if batch_df.rdd.isEmpty():
        return
    rows = batch_df.collect()

    station_totals = defaultdict(float)
    for r in rows:
        if r["avg_flow"] is not None:
            station_totals[(r["win_start"], r["win_end"])] += float(r["avg_flow"])

    conn = pymysql.connect(
        host=MYSQL_HOST, user=MYSQL_USER, password=MYSQL_PASSWORD, database=MYSQL_DB, autocommit=True
    )
    try:
        with conn.cursor() as cur:
            for r in rows:
                is_dry = 1 if (
                    r["run_count"] > 0
                    and r["avg_flow"] is not None and r["avg_flow"] < 1.0
                    and r["avg_current"] is not None and r["avg_current"] < 15.0
                ) else 0
                is_cav = 1 if (
                    r["min_suction"] is not None and r["min_suction"] < CAV_THRESHOLD
                    and r["std_flow"] is not None and r["std_flow"] > 30.0
                ) else 0
                st_flow = round(station_totals[(r["win_start"], r["win_end"])], 2)

                cur.execute(
                    """
                    INSERT INTO stream_window_metrics
                    (window_type, window_start, window_end, machine_id, avg_current_a, max_current_a,
                     avg_flow_m3h, std_flow_m3h, min_suction_bar, station_total_flow_m3h, is_dry_run, is_cavitation)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        avg_current_a=VALUES(avg_current_a),
                        max_current_a=VALUES(max_current_a),
                        avg_flow_m3h=VALUES(avg_flow_m3h),
                        std_flow_m3h=VALUES(std_flow_m3h),
                        min_suction_bar=VALUES(min_suction_bar),
                        station_total_flow_m3h=VALUES(station_total_flow_m3h),
                        is_dry_run=VALUES(is_dry_run),
                        is_cavitation=VALUES(is_cavitation)
                    """,
                    (
                        window_label, r["win_start"], r["win_end"], r["machine_id"],
                        r["avg_current"], r["max_current"], r["avg_flow"], r["std_flow"],
                        r["min_suction"], st_flow, is_dry, is_cav,
                    ),
                )

                if is_dry:
                    cur.execute(
                        """
                        INSERT IGNORE INTO fact_alert (alert_time, machine_id, failure_code, window_type, detail)
                        VALUES (%s, %s, 'DRY_RUN', %s, %s)
                        """,
                        (r["win_end"], r["machine_id"], window_label,
                         f"Flow={r['avg_flow']:.2f} m3/h, Current={r['avg_current']:.2f} A saat status RUN"),
                    )
                if is_cav:
                    cur.execute(
                        """
                        INSERT IGNORE INTO fact_alert (alert_time, machine_id, failure_code, window_type, detail)
                        VALUES (%s, %s, 'CAVITATION', %s, %s)
                        """,
                        (r["win_end"], r["machine_id"], window_label,
                         f"Suction min={r['min_suction']:.2f} bar (<{CAV_THRESHOLD}), StdDev Flow={r['std_flow']:.2f}"),
                    )
    finally:
        conn.close()


def build_window_agg(clean_df, duration_str):
    win_col = F.window("event_time", duration_str)
    return (
        clean_df.groupBy(win_col.alias("w"), "machine_id")
        .agg(
            F.round(F.avg("current_a"), 2).alias("avg_current"),
            F.round(F.max("current_a"), 2).alias("max_current"),
            F.round(F.avg("flow_m3h"), 2).alias("avg_flow"),
            F.round(F.stddev_pop("flow_m3h"), 2).alias("std_flow"),
            F.round(F.min("suction_bar"), 2).alias("min_suction"),
            F.sum(F.when(F.upper(F.col("status")) == "RUN", 1).otherwise(0)).alias("run_count"),
        )
        .select(
            F.col("w.start").alias("win_start"),
            F.col("w.end").alias("win_end"),
            "machine_id", "avg_current", "max_current", "avg_flow", "std_flow", "min_suction", "run_count"
        )
    )


def main():
    spark = (
        SparkSession.builder.appName("PID2B-Pump-Streaming")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    extracted = (
        raw_stream.select(F.from_json(F.col("value").cast("string"), PAYLOAD_SCHEMA).alias("j"))
        .select("j.*")
        .filter(F.col("event_id").isNotNull() & F.col("machine_id").isNotNull())
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .filter(F.col("event_time").isNotNull())
        .withWatermark("event_time", "15 seconds")
        .dropDuplicates(["event_id"])
        .withColumn("raw_flow", F.col("data")["flow_m3h"].cast("double"))
        .withColumn("raw_current", F.col("data")["current_a"].cast("double"))
        .withColumn("raw_suction", F.col("data")["suction_bar"].cast("double"))
        .select(
            "event_id", "machine_id", "event_time",
            F.when((F.col("raw_flow") >= 0) & (F.col("raw_flow") <= 500), F.col("raw_flow")).alias("flow_m3h"),
            F.when((F.col("raw_current") >= 0) & (F.col("raw_current") <= 150), F.col("raw_current")).alias("current_a"),
            F.when((F.col("raw_suction") >= 0) & (F.col("raw_suction") <= 10), F.col("raw_suction")).alias("suction_bar"),
            F.col("data")["status"].alias("status"),
        )
    )

    agg_1m = build_window_agg(extracted, "1 minute")
    agg_10m = build_window_agg(extracted, "10 minutes")

    q1 = (
        agg_1m.writeStream.outputMode("update")
        .option("checkpointLocation", "/tmp/spark-chk-v2-1m")
        .foreachBatch(lambda df, bid: write_window_to_mysql(df, bid, "1m"))
        .start()
    )
    q10 = (
        agg_10m.writeStream.outputMode("update")
        .option("checkpointLocation", "/tmp/spark-chk-v2-10m")
        .foreachBatch(lambda df, bid: write_window_to_mysql(df, bid, "10m"))
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
