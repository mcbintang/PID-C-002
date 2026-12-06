import os
import unittest
from datetime import datetime, timedelta, timezone

from src.streaming_rules import WIB, time_key_and_dim_row


@unittest.skipUnless(os.getenv("MYSQL_DB") == "pid2b_final_qa", "Memerlukan MySQL QA terisolasi")
class FinalQaDashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from src.dashboard import create_app
        from scripts.verify_e2e import _connect

        cls.conn = _connect()
        cls.addClassCleanup(cls.conn.close)
        cls.client = create_app().test_client()

    def overview(self, days):
        response = self.client.get(f"/api/overview?days={days}")
        self.assertEqual(response.status_code, 200, response.get_json())
        return response.get_json()

    def test_latest_flow_distinguishes_partial_complete_and_missing(self):
        latest = datetime(2026, 12, 3, 3)
        older = latest - timedelta(minutes=1)
        for count, readings, total, hint in (
            (2, [120, 0, None], 120.0, "Parsial (2/5 pompa)"),
            (5, [120, 0, 10, 20, 30], 180.0, "Lengkap (5/5 pompa)"),
            (0, [None], None, "Belum ada debit valid (0/5 pompa)"),
        ):
            with self.subTest(count=count):
                with self.conn.cursor() as cur:
                    cur.execute("DELETE FROM stream_window_metrics WHERE window_start IN (%s, %s)", (latest, older))
                    cur.executemany(
                        """
                        INSERT INTO stream_window_metrics
                        (window_type, window_start, window_end, machine_id, avg_flow_m3h, station_total_flow_m3h)
                        VALUES ('1m', %s, %s, %s, %s, %s)
                        """,
                        [
                            (latest, latest + timedelta(minutes=1), f"PUMP-{i:02}", flow, total)
                            for i, flow in enumerate(readings, start=1)
                        ] + [(older, latest, "PUMP-01", 500, 500)],
                    )
                self.conn.commit()
                kpi = self.overview("7")["kpi"]
                actual = (kpi.get("station_total_flow_m3h"), kpi.get("station_flow_pumps_available"),
                          kpi.get("station_flow_pumps_expected"))
                print(f"flow fixture expected={(total, count, 5)} actual={actual}")
                self.assertEqual(actual, (total, count, 5))
                self.assertIn(hint, self.client.get("/?days=7").get_data(as_text=True))

    def test_period_filters_chart_alerts_and_clips_downtime(self):
        start = datetime(2026, 11, 26, 17, tzinfo=timezone.utc)
        end = start + timedelta(days=7)
        with self.conn.cursor() as cur:
            def time_key(when):
                row = time_key_and_dim_row(when)
                cur.execute("INSERT IGNORE INTO dim_time VALUES (%s,%s,%s,%s,%s,%s,%s)", row)
                return row[0]

            for moment, pump, availability in (
                (start - timedelta(hours=1), "PUMP-01", 60),
                (start, "PUMP-02", 90),
                (end - timedelta(hours=1), "PUMP-01", 80),
            ):
                cur.execute(
                    """
                    INSERT IGNORE INTO fact_machine_daily (date_wib, time_key, machine_id, avg_flow_m3h, availability_pct)
                    VALUES (%s,%s,%s,100,%s)
                    """,
                    (moment.astimezone(WIB).date(), time_key(moment), pump, availability),
                )
            for i, moment in enumerate((start - timedelta(seconds=1), start, end - timedelta(seconds=1), end)):
                cur.execute(
                    """
                    INSERT IGNORE INTO fact_alert
                    (time_key, event_time, detected_at, date_wib, machine_id, failure_code, episode_key)
                    VALUES (%s,%s,%s,%s,'PUMP-01','DRY_RUN',%s)
                    """,
                    (time_key(moment), moment, moment, moment.astimezone(WIB).date(), f"final-qa-{i}"),
                )
            for begin, duration, pump in (
                (start - timedelta(hours=1), 600, "PUMP-01"),
                (start - timedelta(seconds=30), 60, "PUMP-01"),
                (start + timedelta(hours=1), 120, "PUMP-02"),
                (end, 300, "PUMP-02"),
            ):
                cur.execute(
                    """
                    INSERT IGNORE INTO fact_downtime_event
                    (time_key, start_time, end_time, date_wib, machine_id, failure_code, duration_seconds)
                    VALUES (%s,%s,%s,%s,%s,'UNPLANNED_DOWN',%s)
                    """,
                    (time_key(begin), begin, begin + timedelta(seconds=duration), begin.astimezone(WIB).date(),
                     pump, duration),
                )
        self.conn.commit()

        for days, dates, alerts, ranked, durations in (
            ("7", ["2026-11-27", "2026-12-03"], 3, [("PUMP-02", 2.0, 1, 0, 90.0), ("PUMP-01", 0.5, 1, 3, 80.0)],
             [30, 120]),
            ("all", ["2026-11-26", "2026-11-27", "2026-12-03"], 4,
             [("PUMP-01", 11.0, 2, 4, 70.0), ("PUMP-02", 7.0, 2, 0, 90.0)], [60, 120, 300, 600]),
        ):
            with self.subTest(days=days):
                data = self.overview(days)
                ranking = [(r["machine_id"], r["unplanned_down_minutes"], r["downtime_events"], r["alert_count"],
                            r["avg_availability_pct"]) for r in data["rankings"][:2]]
                actual = (data["avail_chart"]["dates"], data["kpi"]["total_alerts"], len(data["alerts"]),
                          ranking, sorted(r["duration_seconds"] for r in data["downtime_events"]))
                expected = (dates, alerts, alerts, ranked, durations)
                print(f"period {days} expected={expected} actual={actual}")
                self.assertEqual(actual, expected)
                self.assertEqual(data["flow_chart"]["dates"], dates)

    def test_backfill_dq_audit_never_evicted_by_more_than_20_live_sessions(self):
        prefix = "qa-live-evict-"
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO dq_audit_log (batch_run_time, scope_run_id, counting_unit, total_raw_records) "
                    "VALUES (%s, %s, 'reading', 40460)",
                    (now, "backfill-7d-qa-keep"),
                )
                for i in range(25):
                    cur.execute(
                        "INSERT INTO dq_audit_log (batch_run_time, scope_run_id, counting_unit, total_raw_records) "
                        "VALUES (%s, %s, 'reading', 20)",
                        (now, f"{prefix}{i:02d}"),
                    )
            self.conn.commit()
            audits = self.overview("7")["dq_audit"]
            self.assertTrue(
                any((a.get("scope_run_id") or "").startswith("backfill-7d") for a in audits),
                f"backfill-7d audit evicted: {[a.get('scope_run_id') for a in audits]}",
            )
            self.assertLessEqual(len(audits), 20)
        finally:
            with self.conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM dq_audit_log WHERE scope_run_id = 'backfill-7d-qa-keep' OR scope_run_id LIKE %s",
                    (prefix + "%",),
                )
            self.conn.commit()


if __name__ == "__main__":
    unittest.main()
