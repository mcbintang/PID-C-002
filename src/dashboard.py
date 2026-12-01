import os
import pandas as pd
import pymysql
import streamlit as st

st.set_page_config(page_title="PID-2B Water Pump Predictive Maintenance", layout="wide")

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "pid2b_root")
MYSQL_DB = os.getenv("MYSQL_DB", "pid2b_dw")


@st.cache_data(ttl=15)
def load_query(sql: str) -> pd.DataFrame:
    conn = pymysql.connect(host=MYSQL_HOST, user=MYSQL_USER, password=MYSQL_PASSWORD, database=MYSQL_DB)
    try:
        return pd.read_sql(sql, conn)
    finally:
        conn.close()


st.title("Stasiun Pompa Air — Predictive Maintenance & Data Warehouse (Topik 2B)")
st.caption("Arsitektur Hybrid: MQTT -> Kafka -> MongoDB Raw Lake & Spark Structured Streaming + Pandas Batch ETL -> MySQL Star Schema")

# KPI Cards
kpi_df = load_query("""
    SELECT
        ROUND(AVG(availability_pct), 2) AS avg_avail,
        ROUND(AVG(avg_flow_m3h), 2) AS avg_flow,
        ROUND(SUM(unplanned_down_seconds) / 3600.0, 2) AS total_down_hrs
    FROM fact_machine_hourly
""")
alert_cnt = load_query("SELECT COUNT(*) AS cnt FROM fact_alert")["cnt"].iloc[0]

c1, c2, c3, c4 = st.columns(4)
c1.metric("Rata-Rata Availability (7 Hari)", f"{kpi_df['avg_avail'].iloc[0]}%")
c2.metric("Rata-Rata Debit per Pompa", f"{kpi_df['avg_flow'].iloc[0]} m³/h")
c3.metric("Total Unplanned Downtime", f"{kpi_df['total_down_hrs'].iloc[0]} Jam")
c4.metric("Real-Time Spark Alerts", f"{int(alert_cnt):,} Alerts")

st.divider()

# Tren Performa 7 Hari (Batch Data Warehouse)
st.subheader("1. Tren Historis 7 Hari & Availability per Mesin (Batch Data Warehouse)")
hourly_df = load_query("""
    SELECT t.full_datetime, f.machine_id, f.avg_flow_m3h, f.avg_current_a, f.avg_suction_bar, f.availability_pct
    FROM fact_machine_hourly f
    JOIN dim_time t ON f.time_key = t.time_key
    ORDER BY t.full_datetime ASC
""")

col_l, col_r = st.columns(2)
with col_l:
    st.markdown("**Debit Aliran (m³/h) per Mesin — 7 Hari**")
    piv_flow = hourly_df.pivot(index="full_datetime", columns="machine_id", values="avg_flow_m3h")
    st.line_chart(piv_flow)

with col_r:
    st.markdown("**Tekanan Suction (bar) per Mesin — Deteksi Penurunan Cavitation**")
    piv_suc = hourly_df.pivot(index="full_datetime", columns="machine_id", values="avg_suction_bar")
    st.line_chart(piv_suc)

st.divider()

# Real-time Streaming Windows & Alerts
st.subheader("2. Real-Time Spark Structured Streaming (Jendela 1 Menit & 10 Menit)")
col_s1, col_s2 = st.columns([3, 2])
with col_s1:
    st.markdown("**Agregasi Jendela Streaming Terbaru (`stream_window_metrics`)**")
    stream_df = load_query("""
        SELECT window_type, window_start, machine_id, avg_current_a, avg_flow_m3h,
               min_suction_bar, station_total_flow_m3h, is_dry_run, is_cavitation
        FROM stream_window_metrics
        ORDER BY id DESC LIMIT 25
    """)
    st.dataframe(stream_df, use_container_width=True, hide_index=True)

with col_s2:
    st.markdown("**Alert Anomali Real-Time (`fact_alert`)**")
    alert_df = load_query("""
        SELECT alert_time, machine_id, failure_code, window_type, detail
        FROM fact_alert
        ORDER BY id DESC LIMIT 15
    """)
    st.dataframe(alert_df, use_container_width=True, hide_index=True)

st.divider()

# Downtime & Data Quality Audit
st.subheader("3. Log Downtime Mesin & Audit Kualitas Data (Data Quality Governance)")
col_d1, col_d2 = st.columns(2)
with col_d1:
    st.markdown("**Riwayat Unplanned Downtime (`fact_downtime_event`)**")
    dt_df = load_query("""
        SELECT machine_id, failure_code, start_time, end_time,
               ROUND(duration_seconds / 60.0, 1) AS duration_minutes
        FROM fact_downtime_event
        ORDER BY start_time DESC
    """)
    st.dataframe(dt_df, use_container_width=True, hide_index=True)

with col_d2:
    st.markdown("**Laporan Audit Kualitas Data (`dq_audit_log`)**")
    dq_df = load_query("SELECT * FROM dq_audit_log ORDER BY id DESC LIMIT 5")
    st.dataframe(dq_df, use_container_width=True, hide_index=True)
