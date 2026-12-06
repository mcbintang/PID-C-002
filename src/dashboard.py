"""Dashboard Flask untuk Monitoring Real-Time & Data Warehouse Topik 2B (Stasiun Pompa Air)."""
import os
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from functools import lru_cache
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from flask import Flask, jsonify, render_template, request
import pymysql
from pymysql.cursors import DictCursor

from .config import mongo_config, mysql_config
from .streaming_rules import WIB, parse_utc


def _serialize(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return value


def _serialize_rows(rows):
    return [{k: _serialize(v) for k, v in row.items()} for row in rows]


def _query_all(cur, sql, params=None):
    cur.execute(sql, params or ())
    return _serialize_rows(cur.fetchall())


def _downtime_query(period_dates):
    if not period_dates:
        return "SELECT * FROM fact_downtime_event", ()

    first_day, last_day = period_dates
    start = datetime.combine(first_day, time.min, WIB).astimezone(timezone.utc)
    end = datetime.combine(last_day + timedelta(days=1), time.min, WIB).astimezone(timezone.utc)
    return """
        SELECT clipped.*,
               TIMESTAMPDIFF(SECOND, start_time, end_time) AS duration_seconds
        FROM (
            SELECT GREATEST(start_time, %s) AS start_time,
                   LEAST(end_time, %s) AS end_time,
                   GREATEST(date_wib, %s) AS date_wib,
                   machine_id, failure_code, downtime_type
            FROM fact_downtime_event
            WHERE start_time < %s AND end_time > %s
        ) clipped
    """, (start, end, first_day, end, start)


PUMP_COLORS = {
    "PUMP-01": "#0f4c81",
    "PUMP-02": "#c0392b",
    "PUMP-03": "#d97706",
    "PUMP-04": "#0d9488",
    "PUMP-05": "#4f46e5",
}


def build_trend_chart(daily_rows: list, field: str, y_min: float = 0.0, y_max: float = 100.0) -> dict:
    """Membangun koordinat polyline SVG ringan (offline, tanpa CDN) untuk grafik tren harian WIB."""
    dates = sorted({r["date_wib"] for r in daily_rows})
    machines = sorted({r["machine_id"] for r in daily_rows})
    if not dates or not machines:
        return {"dates": [], "series": [], "y_min": y_min, "y_max": y_max}

    vals = [float(r[field]) for r in daily_rows if r.get(field) is not None]
    if field != "availability_pct" and vals:
        y_max = max(y_max, round(max(vals) * 1.15, 1))

    width, height = 640.0, 210.0
    pad_l, pad_r, pad_t, pad_b = 44.0, 16.0, 14.0, 28.0
    plot_w = width - pad_l - pad_r
    plot_h = height - pad_t - pad_b
    span_y = max(1.0, y_max - y_min)

    lookup = {(r["date_wib"], r["machine_id"]): r.get(field) for r in daily_rows}
    x_positions = [
        pad_l + (plot_w * i / max(1, len(dates) - 1)) if len(dates) > 1 else pad_l + plot_w / 2.0
        for i in range(len(dates))
    ]

    series = []
    for m_id in machines:
        pts = []
        for idx, d in enumerate(dates):
            v = lookup.get((d, m_id))
            if v is None:
                continue
            x = x_positions[idx]
            y = pad_t + plot_h * (1.0 - (float(v) - y_min) / span_y)
            pts.append(f"{x:.1f},{y:.1f}")
        if pts:
            series.append({
                "machine_id": m_id,
                "color": PUMP_COLORS.get(m_id, "#334155"),
                "points": " ".join(pts),
            })

    x_labels = [{"label": d[5:], "x": f"{x_positions[i]:.1f}"} for i, d in enumerate(dates)]
    y_mid = round((y_min + y_max) / 2.0, 1)
    return {
        "dates": dates,
        "x_labels": x_labels,
        "series": series,
        "y_min": y_min,
        "y_mid": y_mid,
        "y_max": y_max,
    }


@lru_cache(maxsize=1)
def _telemetry_collection():
    cfg = mongo_config()
    client = MongoClient(cfg["uri"], serverSelectionTimeoutMS=1500, socketTimeoutMS=1500)
    return client[cfg["db"]][cfg["collection"]]


def telemetry_status():
    try:
        last = _telemetry_collection().find_one(
            {"kafka_partition": {"$exists": True}}, {"raw_payload.timestamp": 1},
            sort=[("ingested_at", -1)],
        )
    except PyMongoError:
        return "Waktu telemetri tidak tersedia"
    if not last:
        return "Menunggu telemetri pertama"
    stamp = last.get("raw_payload", {}).get("timestamp")
    event = parse_utc(stamp)
    if event is None:
        return "Waktu telemetri tidak tersedia"
    age = datetime.now(timezone.utc) - event
    label = "Telemetri terhenti" if age > timedelta(seconds=30) else "Telemetri terakhir"
    return f"{label} · {stamp}"


def load_dashboard_data(days_filter: str = "7") -> dict:
    cfg = mysql_config()
    conn = pymysql.connect(
        host=cfg["host"],
        port=cfg["port"],
        user=cfg["user"],
        password=cfg["password"],
        database=cfg["database"],
        cursorclass=DictCursor,
        connect_timeout=5,
    )
    try:
        with conn.cursor() as cur:
            machines = _query_all(
                cur,
                """
                SELECT m.machine_id, m.machine_name, m.location, m.pump_type,
                       m.rated_flow_m3h, m.rated_head_m, m.install_date, m.next_service_date,
                       COUNT(s.device_id) AS sensor_count
                FROM dim_machine m
                LEFT JOIN dim_sensor s ON s.machine_id = m.machine_id
                GROUP BY m.machine_id
                ORDER BY m.machine_id
                """,
            )
            sensors_total = sum(int(m["sensor_count"]) for m in machines)
            thresholds = _query_all(cur, "SELECT * FROM master_thresholds ORDER BY rule_name")

            date_clause = ""
            period_dates = ()
            if days_filter == "7":
                cur.execute("SELECT MAX(date_wib) AS last_day FROM fact_machine_daily")
                last_day = cur.fetchone()["last_day"] or datetime.now(WIB).date()
                period_dates = (last_day - timedelta(days=6), last_day)
                date_clause = "WHERE date_wib BETWEEN %s AND %s"
            alert_clause = date_clause
            alert_dates = period_dates
            if period_dates:
                alert_clause += " OR (source = 'stream' AND date_wib > %s)"
                alert_dates += (last_day,)
            downtime_query, downtime_params = _downtime_query(period_dates)

            daily = _query_all(
                cur,
                f"""
                SELECT d.date_wib, d.machine_id, m.location,
                       d.avg_flow_m3h, d.avg_current_a, d.avg_suction_bar, d.avg_discharge_bar,
                       d.run_seconds, d.unplanned_down_seconds, d.planned_down_seconds,
                       d.availability_pct
                FROM fact_machine_daily d
                JOIN dim_machine m ON m.machine_id = d.machine_id
                {date_clause}
                ORDER BY d.date_wib ASC, d.machine_id ASC
                """,
                period_dates,
            )

            kpi_daily = _query_all(
                cur,
                f"""
                SELECT ROUND(AVG(availability_pct), 2) AS avg_avail,
                       ROUND(AVG(avg_flow_m3h), 2) AS avg_flow,
                       ROUND(SUM(unplanned_down_seconds) / 3600.0, 2) AS total_down_hrs,
                       COUNT(DISTINCT date_wib) AS covered_days
                FROM fact_machine_daily
                {date_clause}
                """,
                period_dates,
            )
            kpi = kpi_daily[0] if kpi_daily else {}

            alert_count_row = _query_all(cur, f"SELECT COUNT(*) AS cnt FROM fact_alert {alert_clause}", alert_dates)
            kpi["total_alerts"] = int(alert_count_row[0]["cnt"]) if alert_count_row else 0

            stream_metrics = _query_all(
                cur,
                """
                SELECT window_type, window_start, window_end, machine_id,
                       avg_current_a, max_current_a, avg_flow_m3h, std_flow_m3h,
                       min_suction_bar, station_total_flow_m3h, is_dry_run, is_cavitation,
                       COUNT(avg_flow_m3h) OVER (PARTITION BY window_type, window_start) AS flow_pumps_available
                FROM stream_window_metrics
                ORDER BY window_start DESC, window_type ASC, machine_id ASC
                LIMIT 30
                """,
            )
            latest_flow = _query_all(
                cur,
                """
                SELECT SUM(avg_flow_m3h) AS station_total_flow_m3h,
                       COUNT(avg_flow_m3h) AS station_flow_pumps_available
                FROM stream_window_metrics
                WHERE window_type = '1m'
                GROUP BY window_start
                ORDER BY window_start DESC
                LIMIT 1
                """,
            )
            flow_kpi = latest_flow[0] if latest_flow else {}
            kpi["station_total_flow_m3h"] = flow_kpi.get("station_total_flow_m3h")
            kpi["station_flow_pumps_available"] = flow_kpi.get("station_flow_pumps_available", 0)
            kpi["station_flow_pumps_expected"] = len(machines)

            alerts = _query_all(
                cur,
                f"""
                SELECT a.event_time, a.detected_at, a.date_wib, a.machine_id, a.device_id,
                       a.failure_code, f.severity, a.source, a.detail
                FROM fact_alert a
                JOIN dim_failure_type f ON f.failure_code = a.failure_code
                {alert_clause}
                ORDER BY a.event_time DESC, a.id DESC
                LIMIT 40
                """,
                alert_dates,
            )

            rankings = _query_all(
                cur,
                f"""
                WITH period_downtime AS ({downtime_query})
                SELECT m.machine_id, m.machine_name, m.location,
                       COALESCE(dt.down_minutes, 0) AS unplanned_down_minutes,
                       COALESCE(dt.down_events, 0) AS downtime_events,
                       COALESCE(al.alert_count, 0) AS alert_count,
                       av.avg_availability_pct
                FROM dim_machine m
                LEFT JOIN (
                    SELECT machine_id,
                           ROUND(SUM(duration_seconds) / 60.0, 2) AS down_minutes,
                           COUNT(*) AS down_events
                    FROM period_downtime
                    WHERE downtime_type = 'unplanned'
                    GROUP BY machine_id
                ) dt ON dt.machine_id = m.machine_id
                LEFT JOIN (
                    SELECT machine_id, COUNT(*) AS alert_count
                    FROM fact_alert
                    {alert_clause}
                    GROUP BY machine_id
                ) al ON al.machine_id = m.machine_id
                LEFT JOIN (
                    SELECT machine_id, ROUND(AVG(availability_pct), 2) AS avg_availability_pct
                    FROM fact_machine_daily
                    {date_clause}
                    GROUP BY machine_id
                ) av ON av.machine_id = m.machine_id
                ORDER BY unplanned_down_minutes DESC, alert_count DESC, m.machine_id ASC
                """,
                downtime_params + alert_dates + period_dates,
            )

            downtime_events = _query_all(
                cur,
                f"""
                SELECT d.start_time, d.end_time, d.date_wib, d.machine_id,
                       d.failure_code, d.downtime_type,
                       ROUND(d.duration_seconds / 60.0, 2) AS duration_minutes,
                       d.duration_seconds
                FROM ({downtime_query}) d
                ORDER BY d.start_time DESC
                LIMIT 30
                """,
                downtime_params,
            )

            dq_audit = _query_all(
                cur,
                """
                (
                    SELECT id, batch_run_time, scope_run_id, counting_unit, total_raw_records,
                           duplicate_injected, duplicate_dropped,
                           missing_injected, missing_fixed,
                           out_of_range_injected, out_of_range_fixed,
                           inconsistent_format_injected, inconsistent_format_fixed,
                           stuck_sensor_injected, stuck_sensor_flagged, stuck_episodes_detected
                    FROM dq_audit_log
                    WHERE scope_run_id LIKE %s
                    ORDER BY id DESC
                    LIMIT 1
                )
                UNION ALL
                (
                    SELECT id, batch_run_time, scope_run_id, counting_unit, total_raw_records,
                           duplicate_injected, duplicate_dropped,
                           missing_injected, missing_fixed,
                           out_of_range_injected, out_of_range_fixed,
                           inconsistent_format_injected, inconsistent_format_fixed,
                           stuck_sensor_injected, stuck_sensor_flagged, stuck_episodes_detected
                    FROM dq_audit_log
                    WHERE id IN (
                        SELECT MAX(id)
                        FROM dq_audit_log
                        WHERE scope_run_id IS NULL OR scope_run_id NOT LIKE %s
                        GROUP BY COALESCE(scope_run_id, '')
                    )
                    ORDER BY id DESC
                    LIMIT 19
                )
                ORDER BY id DESC
                """,
                ("backfill-7d%", "backfill-7d%"),
            )

            return {
                "telemetry_status": telemetry_status(),
                "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "days_filter": days_filter,
                "machines": machines,
                "sensors_total": sensors_total,
                "thresholds": thresholds,
                "kpi": kpi,
                "stream_metrics": stream_metrics,
                "alerts": alerts,
                "daily": daily,
                "avail_chart": build_trend_chart(daily, "availability_pct", y_min=0.0, y_max=100.0),
                "flow_chart": build_trend_chart(daily, "avg_flow_m3h", y_min=0.0, y_max=250.0),
                "rankings": rankings,
                "downtime_events": downtime_events,
                "dq_audit": dq_audit,
                "error": None,
            }
    finally:
        conn.close()


def create_app(data_loader=None) -> Flask:
    app = Flask(__name__, template_folder="templates", static_folder="static")
    loader = data_loader or load_dashboard_data

    @app.route("/health")
    def health():
        try:
            data = loader("7")
            return jsonify({
                "status": "ok",
                "pumps": len(data["machines"]),
                "sensors": data["sensors_total"],
                "covered_days": data["kpi"].get("covered_days", 0),
                "total_alerts": data["kpi"].get("total_alerts", 0),
            })
        except Exception as exc:
            return jsonify({"status": "error", "detail": str(exc)}), 503

    @app.route("/api/overview")
    def api_overview():
        days = request.args.get("days", "7")
        try:
            return jsonify(loader(days))
        except Exception as exc:
            return jsonify({"error": str(exc)}), 503

    @app.route("/")
    def index():
        days = request.args.get("days", "7")
        try:
            data = loader(days)
        except Exception as exc:
            data = {
                "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "days_filter": days,
                "machines": [],
                "sensors_total": 0,
                "thresholds": [],
                "kpi": {},
                "stream_metrics": [],
                "alerts": [],
                "daily": [],
                "avail_chart": {"dates": [], "series": []},
                "flow_chart": {"dates": [], "series": []},
                "rankings": [],
                "downtime_events": [],
                "dq_audit": [],
                "error": f"Koneksi ke MySQL warehouse gagal: {exc}",
            }
        return render_template("index.html", data=data)

    return app


def main():
    port = int(os.getenv("FLASK_PORT", "5000"))
    app = create_app()
    app.run(host="0.0.0.0", port=port, debug=False)


if __name__ == "__main__":
    main()
