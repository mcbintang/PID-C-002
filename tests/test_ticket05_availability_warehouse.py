from datetime import datetime, timedelta, timezone
import unittest

from src.availability import (
    compute_availability_pct,
    compute_daily_wib_and_downtime,
    verify_seven_day_coverage,
)
from src.backfill_7d import generate_backfill_docs
from src.dq_cleaning import clean_readings_and_audit
from src.model import Station
from src.streaming_rules import AlertDetector, correlate_cycles, default_master_rules, validate_reading


def _cycle(run_id, machine_id, tick_id, dt_utc, status, downtime_type=None, flow=150.0, current=40.0):
    return {
        "run_id": run_id,
        "machine_id": machine_id,
        "tick_id": tick_id,
        "event_time": dt_utc,
        "flow_m3h": flow,
        "current_a": current,
        "suction_bar": 1.3,
        "discharge_bar": 4.2,
        "motor_temp_c": 50.0,
        "status": status,
        "downtime_type": downtime_type,
        "devices": {},
    }


class Ticket05AvailabilityAndWarehouseTests(unittest.TestCase):
    def test_8s_dry_run_while_run_plus_5s_unplanned_down_yields_61_54_pct(self):
        base = datetime(2026, 12, 1, 3, 0, 0, tzinfo=timezone.utc)  # 10:00 WIB
        cycles = []
        # 8 seconds dry-run (motor RUN -> counts as operating time per ADR-0001)
        for t in range(8):
            cycles.append(_cycle("r1", "PUMP-02", t, base + timedelta(seconds=t), "RUN", flow=0.1, current=6.5))
        # 5 seconds unplanned DOWN
        for t in range(8, 13):
            cycles.append(_cycle("r1", "PUMP-02", t, base + timedelta(seconds=t), "DOWN", downtime_type="unplanned", flow=0.0, current=0.0))

        hourly, daily, events = compute_daily_wib_and_downtime(cycles)
        self.assertEqual(len(daily), 1)
        row = daily[0]
        self.assertEqual(row["run_seconds"], 8)
        self.assertEqual(row["unplanned_down_seconds"], 5)
        self.assertEqual(row["availability_pct"], 61.54)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["duration_seconds"], 5)

    def test_wib_midnight_split_23_59_58_to_00_00_03_wib_splits_2s_and_3s(self):
        # 23:59:58 WIB = 16:59:58 UTC
        base_utc = datetime(2026, 12, 1, 16, 59, 58, tzinfo=timezone.utc)
        cycles = [
            _cycle("r1", "PUMP-04", t, base_utc + timedelta(seconds=t), "DOWN", downtime_type="unplanned", flow=0.0, current=0.0)
            for t in range(5)
        ]
        _, daily, _ = compute_daily_wib_and_downtime(cycles)
        by_day = {r["date_wib"]: r for r in daily}
        self.assertEqual(by_day["2026-12-01"]["unplanned_down_seconds"], 2)
        self.assertEqual(by_day["2026-12-02"]["unplanned_down_seconds"], 3)

    def test_planned_downtime_data_gap_and_zero_denominator_return_none(self):
        base = datetime(2026, 12, 1, 3, 0, 0, tzinfo=timezone.utc)
        # Only planned downtime + 1-hour data gap -> denominator (RUN + unplanned DOWN) = 0 -> None (not 0%)
        cycles = [
            _cycle("r1", "PUMP-04", 0, base, "DOWN", downtime_type="planned", flow=0.0, current=0.0),
            _cycle("r1", "PUMP-04", 1, base + timedelta(seconds=1), "DOWN", downtime_type="planned", flow=0.0, current=0.0),
            _cycle("r1", "PUMP-04", 2, base + timedelta(hours=1), "DOWN", downtime_type="planned", flow=0.0, current=0.0),
        ]
        _, daily, _ = compute_daily_wib_and_downtime(cycles)
        self.assertEqual(len(daily), 1)
        self.assertEqual(daily[0]["run_seconds"], 0)
        self.assertEqual(daily[0]["unplanned_down_seconds"], 0)
        self.assertEqual(daily[0]["planned_down_seconds"], 3)  # gap NOT inflated to 3600s!
        self.assertIsNone(daily[0]["availability_pct"])
        self.assertIsNone(compute_availability_pct(0, 0))

    def test_missing_live_ticks_do_not_count_toward_availability(self):
        start = datetime(2026, 12, 1, 3, tzinfo=timezone.utc)
        for observed_ticks in ((0, 2, 3), (0, 1, 3), (0, 120, 240)):
            with self.subTest(observed_ticks=observed_ticks):
                cycles = [
                    _cycle("live", "PUMP-04", tick, start + timedelta(seconds=tick), status)
                    for tick, status in zip(observed_ticks, ("RUN", "DOWN", "DOWN"))
                ]

                _, (row,), downtime = compute_daily_wib_and_downtime(cycles)

                self.assertEqual(row["run_seconds"], 1)
                self.assertEqual(row["unplanned_down_seconds"], 2)
                self.assertEqual(row["availability_pct"], 33.33)
                self.assertEqual(sum(event["duration_seconds"] for event in downtime), 2)

    def test_pump04_transitions_within_single_5min_slot_counted_accurately(self):
        station = Station(seed=42, profile="demo", percentages=(0, 0, 0), threshold=0.5)
        base = datetime(2026, 12, 1, 3, 0, 0, tzinfo=timezone.utc)
        raw = []
        # 20 seconds: PUMP-04 is RUN for 12s (ticks 0..5, 14..19) and unplanned DOWN for 8s (ticks 6..13)
        for sec in range(20):
            msgs, _ = station.step((base + timedelta(seconds=sec)).strftime("%Y-%m-%dT%H:%M:%S.000Z"))
            raw.extend(msgs)
        rules = default_master_rules()
        cycles = correlate_cycles([validate_reading(m, rules)[0] for m in raw])
        _, daily, _ = compute_daily_wib_and_downtime(cycles)
        p4 = next(r for r in daily if r["machine_id"] == "PUMP-04")
        self.assertEqual(p4["run_seconds"], 12)
        self.assertEqual(p4["unplanned_down_seconds"], 8)
        self.assertEqual(p4["availability_pct"], 60.0)

    def test_seven_day_coverage_requires_168_consecutive_hourly_slots_per_pump(self):
        start = datetime(2026, 11, 30, 17, tzinfo=timezone.utc)
        pumps = [f"PUMP-{number:02}" for number in range(1, 6)]
        daily = [
            {"machine_id": pump, "date_wib": (start + timedelta(days=day, hours=7)).date().isoformat()}
            for pump in pumps for day in range(7)
        ]
        cases = {
            "full_week": (range(168), True),
            "missing_middle_hour": ([hour for hour in range(169) if hour != 80], False),
            "endpoints_only": ([0, 168], False),
        }
        for name, (last_pump_hours, expected) in cases.items():
            with self.subTest(name=name):
                hourly = [
                    {"machine_id": pump, "hour_dt": start + timedelta(hours=hour)}
                    for pump in pumps
                    for hour in (last_pump_hours if pump == "PUMP-05" else range(169))
                ]

                covered, summary = verify_seven_day_coverage(hourly, daily)

                self.assertEqual(covered, expected, summary)

    def test_seven_day_backfill_derives_historical_alerts_downtime_and_passes_coverage(self):
        now = datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc)
        rules = default_master_rules()
        docs, injected = generate_backfill_docs(now_utc=now, days=7, step_minutes=5, seed=42)
        cycles, _ = clean_readings_and_audit(docs, rules, scope_run_id=injected["run_id"], injection_truth=injected)
        hourly, daily, events = compute_daily_wib_and_downtime(cycles)
        alerts = AlertDetector(rules, source="batch").process_cycles(cycles)

        # Alerts derived purely from sensor values: PUMP-02 DRY_RUN and PUMP-03 CAVITATION
        alert_pairs = {(a["machine_id"], a["failure_code"]) for a in alerts}
        self.assertIn(("PUMP-02", "DRY_RUN"), alert_pairs)
        self.assertIn(("PUMP-03", "CAVITATION"), alert_pairs)
        self.assertNotIn("PUMP-01", {a["machine_id"] for a in alerts})
        self.assertNotIn("PUMP-05", {a["machine_id"] for a in alerts})

        # Unplanned downtime on at least 2 pumps (PUMP-02 & PUMP-04), giving real variation in daily availability
        unplanned_pumps = {e["machine_id"] for e in events if e["downtime_type"] == "unplanned"}
        self.assertTrue({"PUMP-02", "PUMP-04"} <= unplanned_pumps)
        avail_values = {r["availability_pct"] for r in daily if r["availability_pct"] is not None}
        self.assertTrue(any(v < 100.0 for v in avail_values))

        # Planned downtime event must be labelled PLANNED_MAINTENANCE (never UNPLANNED_DOWN)
        planned_events = [e for e in events if e["downtime_type"] == "planned"]
        self.assertTrue(planned_events)
        self.assertTrue(all(e["failure_code"] == "PLANNED_MAINTENANCE" for e in planned_events))

        # Continuous >= 7-day coverage across all 5 pumps
        ok, summary = verify_seven_day_coverage(hourly, daily)
        self.assertTrue(ok, summary)

    def test_backfill_midnight_wib_crossing_works_regardless_of_runtime_utc_hour(self):
        # Run at 19:00 UTC (02:00 WIB) -> PUMP-04 must still cross WIB midnight into two consecutive WIB days
        now = datetime(2026, 12, 3, 19, 0, 0, tzinfo=timezone.utc)
        rules = default_master_rules()
        docs, injected = generate_backfill_docs(now_utc=now, days=7, step_minutes=5, seed=42)
        cycles, _ = clean_readings_and_audit(docs, rules, scope_run_id=injected["run_id"], injection_truth=injected)
        _, daily, _ = compute_daily_wib_and_downtime(cycles)
        p4_down_days = [r["date_wib"] for r in daily if r["machine_id"] == "PUMP-04" and r["unplanned_down_seconds"] > 0]
        # At least 3 distinct WIB dates (Day 3 unplanned DOWN + Day 5/6 midnight-split unplanned DOWN)
        self.assertGreaterEqual(len(p4_down_days), 3, f"Expected >= 3 WIB days with DOWN for PUMP-04, got {p4_down_days}")


if __name__ == "__main__":
    unittest.main()
