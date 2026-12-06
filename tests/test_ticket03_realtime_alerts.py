from datetime import datetime, timedelta, timezone
import unittest

from src.model import Station
from src.streaming_rules import (
    AlertDetector,
    correlate_cycles,
    default_master_rules,
    validate_reading,
)


def _iso(base: datetime, sec: int) -> str:
    return (base + timedelta(seconds=sec)).strftime("%Y-%m-%dT%H:%M:%S.000Z")


class Ticket03RealtimeAlertDetectionTests(unittest.TestCase):
    def setUp(self):
        self.rules = default_master_rules()
        self.base = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)

    def test_cycle_correlation_never_mixes_different_sessions_pumps_or_ticks(self):
        msgs = [
            # Session r1: PUMP-02 tick 1 has low flow only (normal current)
            {"run_id": "r1", "event_id": "r1:PUMP-02-FLOW:1", "tick_id": 1, "machine_id": "PUMP-02",
             "device_id": "PUMP-02-FLOW", "device_type": "flowmeter", "timestamp": _iso(self.base, 1),
             "data": {"flow_m3h": 0.1}},
            {"run_id": "r1", "event_id": "r1:PUMP-02-MOTOR:1", "tick_id": 1, "machine_id": "PUMP-02",
             "device_id": "PUMP-02-MOTOR", "device_type": "motor", "timestamp": _iso(self.base, 1),
             "data": {"current_a": 40.0, "motor_temp_c": 50.0, "status": "RUN"}},
            # Session r2: PUMP-02 tick 1 has low current only (normal flow)
            {"run_id": "r2", "event_id": "r2:PUMP-02-FLOW:1", "tick_id": 1, "machine_id": "PUMP-02",
             "device_id": "PUMP-02-FLOW", "device_type": "flowmeter", "timestamp": _iso(self.base, 1),
             "data": {"flow_m3h": 150.0}},
            {"run_id": "r2", "event_id": "r2:PUMP-02-MOTOR:1", "tick_id": 1, "machine_id": "PUMP-02",
             "device_id": "PUMP-02-MOTOR", "device_type": "motor", "timestamp": _iso(self.base, 1),
             "data": {"current_a": 6.5, "motor_temp_c": 50.0, "status": "RUN"}},
        ]
        cleaned = [validate_reading(m, self.rules)[0] for m in msgs]
        cycles = correlate_cycles(cleaned)
        self.assertEqual(len(cycles), 2)
        by_run = {c["run_id"]: c for c in cycles}
        self.assertEqual(by_run["r1"]["flow_m3h"], 0.1)
        self.assertEqual(by_run["r1"]["current_a"], 40.0)
        self.assertEqual(by_run["r2"]["flow_m3h"], 150.0)
        self.assertEqual(by_run["r2"]["current_a"], 6.5)

    def test_demo_short_dry_run_and_cavitation_trigger_once_per_episode_and_healthy_pumps_silent(self):
        station = Station(seed=42, profile="demo", percentages=(0, 0, 0), threshold=0.5)
        raw = []
        # 20 ticks = 1 complete demo cycle: ticks 6..13 have PUMP-02 dry-run & PUMP-03 cavitation
        for sec in range(20):
            msgs, _ = station.step(_iso(self.base, sec))
            raw.extend(msgs)

        cleaned = [validate_reading(m, self.rules)[0] for m in raw]
        cycles = correlate_cycles(cleaned)
        detector = AlertDetector(self.rules, source="stream")
        alerts = detector.process_cycles(cycles)

        dry_alerts = [a for a in alerts if a["failure_code"] == "DRY_RUN"]
        cav_alerts = [a for a in alerts if a["failure_code"] == "CAVITATION"]
        healthy_alerts = [a for a in alerts if a["machine_id"] in ("PUMP-01", "PUMP-05")]

        self.assertEqual(len(dry_alerts), 1, f"Expected 1 DRY_RUN episode alert, got {dry_alerts}")
        self.assertEqual(dry_alerts[0]["machine_id"], "PUMP-02")
        self.assertEqual(dry_alerts[0]["event_time"], self.base + timedelta(seconds=6))
        self.assertEqual(dry_alerts[0]["detected_at"], self.base + timedelta(seconds=8))

        self.assertEqual(len(cav_alerts), 1, f"Expected 1 CAVITATION episode alert, got {cav_alerts}")
        self.assertEqual(cav_alerts[0]["machine_id"], "PUMP-03")
        self.assertGreaterEqual(cav_alerts[0]["detected_at"], cav_alerts[0]["event_time"])

        critical = [(a["machine_id"], a["failure_code"], a["event_time"]) for a in alerts
                    if a["failure_code"].startswith("CRITICAL_")]
        onset = self.base + timedelta(seconds=15)
        self.assertCountEqual(critical, [
            ("PUMP-02", "CRITICAL_CURRENT", onset),
            ("PUMP-03", "CRITICAL_TEMP", onset),
            ("PUMP-04", "CRITICAL_PRESSURE", onset),
        ])
        for message in raw:
            if 15 <= message["tick_id"] <= 17:
                self.assertEqual(validate_reading(message, self.rules)[1], [])
        self.assertEqual(healthy_alerts, [])

    def test_two_isolated_dry_run_ticks_or_missing_flow_do_not_trigger_alert(self):
        raw = []
        for tick in (0, 1):
            raw.append({"run_id": "r1", "event_id": f"r1:PUMP-02-FLOW:{tick}", "tick_id": tick, "machine_id": "PUMP-02",
                        "device_id": "PUMP-02-FLOW", "device_type": "flowmeter", "timestamp": _iso(self.base, tick),
                        "data": {"flow_m3h": 0.1}})
            raw.append({"run_id": "r1", "event_id": f"r1:PUMP-02-MOTOR:{tick}", "tick_id": tick, "machine_id": "PUMP-02",
                        "device_id": "PUMP-02-MOTOR", "device_type": "motor", "timestamp": _iso(self.base, tick),
                        "data": {"current_a": 7.0, "motor_temp_c": 45.0, "status": "RUN"}})
        # Tick 2 has missing flow (None) -> must NOT count as flow < 1.0
        raw.append({"run_id": "r1", "event_id": "r1:PUMP-02-FLOW:2", "tick_id": 2, "machine_id": "PUMP-02",
                    "device_id": "PUMP-02-FLOW", "device_type": "flowmeter", "timestamp": _iso(self.base, 2),
                    "data": {"flow_m3h": None}})
        raw.append({"run_id": "r1", "event_id": "r1:PUMP-02-MOTOR:2", "tick_id": 2, "machine_id": "PUMP-02",
                    "device_id": "PUMP-02-MOTOR", "device_type": "motor", "timestamp": _iso(self.base, 2),
                    "data": {"current_a": 7.0, "motor_temp_c": 45.0, "status": "RUN"}})

        cleaned = [validate_reading(m, self.rules)[0] for m in raw]
        alerts = AlertDetector(self.rules, source="stream").process_cycles(correlate_cycles(cleaned))
        self.assertEqual(alerts, [])

    def test_dry_run_streak_restarts_after_a_missing_tick(self):
        def cycles(ticks):
            return correlate_cycles([
                {
                    "run_id": "r1", "machine_id": "PUMP-02", "tick_id": tick,
                    "event_time": self.base + timedelta(seconds=tick),
                    "data": {"flow_m3h": 0.0, "current_a": 7.0, "status": "RUN"},
                }
                for tick in ticks
            ])

        detector = AlertDetector(self.rules)
        self.assertEqual(detector.process_cycles(cycles((0, 2, 4))), [])

        alerts = detector.process_cycles(cycles((5, 6)))
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0]["failure_code"], "DRY_RUN")
        self.assertEqual(alerts[0]["event_time"], self.base + timedelta(seconds=4))
        self.assertEqual(alerts[0]["detected_at"], self.base + timedelta(seconds=6))
        self.assertEqual(detector.process_cycles(cycles((8, 9, 10))), [])

    def test_critical_threshold_alerts_fire_for_valid_readings_and_ignore_out_of_range_spikes(self):
        raw = [
            # Valid critical overheat (88 C > 80 C) and overcurrent (72 A > 60 A)
            {"run_id": "r1", "event_id": "r1:PUMP-01-MOTOR:1", "tick_id": 1, "machine_id": "PUMP-01",
             "device_id": "PUMP-01-MOTOR", "device_type": "motor", "timestamp": _iso(self.base, 1),
             "data": {"current_a": 72.0, "motor_temp_c": 88.0, "status": "RUN"}},
            # Out-of-range spike (500 A > 120 A physical max) -> rejected as dirty, must NOT alert
            {"run_id": "r1", "event_id": "r1:PUMP-05-MOTOR:1", "tick_id": 1, "machine_id": "PUMP-05",
             "device_id": "PUMP-05-MOTOR", "device_type": "motor", "timestamp": _iso(self.base, 1),
             "data": {"current_a": 500.0, "motor_temp_c": 50.0, "status": "RUN"}},
        ]
        cleaned = [validate_reading(m, self.rules)[0] for m in raw]
        alerts = AlertDetector(self.rules, source="stream").process_cycles(correlate_cycles(cleaned))
        codes = {(a["machine_id"], a["failure_code"]) for a in alerts}
        self.assertIn(("PUMP-01", "CRITICAL_CURRENT"), codes)
        self.assertIn(("PUMP-01", "CRITICAL_TEMP"), codes)
        self.assertNotIn(("PUMP-05", "CRITICAL_CURRENT"), codes)

    def test_reprocessing_same_cycles_produces_identical_episode_keys_for_idempotency(self):
        station = Station(seed=42, profile="demo", percentages=(0, 0, 0), threshold=0.5)
        raw = []
        for sec in range(20):
            msgs, _ = station.step(_iso(self.base, sec))
            raw.extend(msgs)
        cycles = correlate_cycles([validate_reading(m, self.rules)[0] for m in raw])
        first = AlertDetector(self.rules, source="stream").process_cycles(cycles)
        second = AlertDetector(self.rules, source="stream").process_cycles(cycles)
        self.assertEqual([a["episode_key"] for a in first], [a["episode_key"] for a in second])

    def test_duplicate_tick_and_mid_episode_dirty_tick_never_inflate_or_double_count_dry_run(self):
        # 2 ticks dry-run + duplicate of tick 1 -> must NOT inflate streak to 3
        dup_raw = []
        for tick in (0, 1, 1):
            dup_raw.append({"run_id": "r1", "event_id": f"e-fl-{tick}", "tick_id": tick, "machine_id": "PUMP-02",
                            "device_id": "PUMP-02-FLOW", "device_type": "flowmeter", "timestamp": _iso(self.base, tick),
                            "data": {"flow_m3h": 0.1}})
            dup_raw.append({"run_id": "r1", "event_id": f"e-mo-{tick}", "tick_id": tick, "machine_id": "PUMP-02",
                            "device_id": "PUMP-02-MOTOR", "device_type": "motor", "timestamp": _iso(self.base, tick),
                            "data": {"current_a": 7.0, "motor_temp_c": 45.0, "status": "RUN"}})
        det = AlertDetector(self.rules, source="stream")
        c0 = correlate_cycles([validate_reading(m, self.rules)[0] for m in dup_raw[:4]])
        c_dup = correlate_cycles([validate_reading(m, self.rules)[0] for m in dup_raw[4:]])
        self.assertEqual(det.process_cycles(c0) + det.process_cycles(c_dup), [])

        # 8-tick dry-run with a single missing flow at tick 4 -> must emit strictly 1 alert, not 2
        mid_dirty = []
        for tick in range(8):
            flow_val = None if tick == 4 else 0.1
            mid_dirty.append({"run_id": "r2", "event_id": f"r2:fl:{tick}", "tick_id": tick, "machine_id": "PUMP-02",
                              "device_id": "PUMP-02-FLOW", "device_type": "flowmeter", "timestamp": _iso(self.base, tick),
                              "data": {"flow_m3h": flow_val}})
            mid_dirty.append({"run_id": "r2", "event_id": f"r2:mo:{tick}", "tick_id": tick, "machine_id": "PUMP-02",
                              "device_id": "PUMP-02-MOTOR", "device_type": "motor", "timestamp": _iso(self.base, tick),
                              "data": {"current_a": 7.0, "motor_temp_c": 45.0, "status": "RUN"}})
        alerts = AlertDetector(self.rules, source="stream").process_cycles(
            correlate_cycles([validate_reading(m, self.rules)[0] for m in mid_dirty])
        )
        self.assertEqual(len([a for a in alerts if a["failure_code"] == "DRY_RUN"]), 1)

    def test_mid_episode_dirty_tick_never_double_counts_cavitation_or_critical_alerts(self):
        # 12-tick cavitation episode with dirty out-of-range flow at tick 5, then recovery ticks 12..15, then 2nd episode 16..20
        cav_raw = []
        for tick in range(21):
            in_cav = tick < 12 or tick >= 16
            if tick == 5:
                flow = 99999.0  # out-of-range -> nulled during validation
            elif in_cav:
                flow = 235.0 if tick % 2 == 0 else 105.0
            else:
                flow = 170.0
            suction = 0.2 if in_cav else 1.4
            cav_raw.append({"run_id": "rcav", "event_id": f"rcav:ps:{tick}", "tick_id": tick, "machine_id": "PUMP-03",
                            "device_id": "PUMP-03-PS", "device_type": "pressure_suction", "timestamp": _iso(self.base, tick),
                            "data": {"suction_bar": suction}})
            cav_raw.append({"run_id": "rcav", "event_id": f"rcav:fl:{tick}", "tick_id": tick, "machine_id": "PUMP-03",
                            "device_id": "PUMP-03-FLOW", "device_type": "flowmeter", "timestamp": _iso(self.base, tick),
                            "data": {"flow_m3h": flow}})
            cav_raw.append({"run_id": "rcav", "event_id": f"rcav:mo:{tick}", "tick_id": tick, "machine_id": "PUMP-03",
                            "device_id": "PUMP-03-MOTOR", "device_type": "motor", "timestamp": _iso(self.base, tick),
                            "data": {"current_a": 40.0, "motor_temp_c": 50.0, "status": "RUN"}})
        cav_alerts = [
            a for a in AlertDetector(self.rules, source="stream").process_cycles(
                correlate_cycles([validate_reading(m, self.rules)[0] for m in cav_raw])
            )
            if a["failure_code"] == "CAVITATION"
        ]
        self.assertEqual(len(cav_alerts), 2, f"Expected 1 alert per distinct cavitation episode, got {cav_alerts}")
        self.assertEqual(cav_alerts[0]["event_time"], self.base)
        self.assertEqual(cav_alerts[1]["event_time"], self.base + timedelta(seconds=16))

        # 6-tick critical current episode with missing current at tick 2, recovery at tick 6, 2nd episode at tick 7
        crit_raw = []
        for tick in range(8):
            curr = None if tick == 2 else (40.0 if tick == 6 else 75.0)
            crit_raw.append({"run_id": "rcrit", "event_id": f"rcrit:mo:{tick}", "tick_id": tick, "machine_id": "PUMP-01",
                             "device_id": "PUMP-01-MOTOR", "device_type": "motor", "timestamp": _iso(self.base, tick),
                             "data": {"current_a": curr, "motor_temp_c": 50.0, "status": "RUN"}})
        crit_alerts = [
            a for a in AlertDetector(self.rules, source="stream").process_cycles(
                correlate_cycles([validate_reading(m, self.rules)[0] for m in crit_raw])
            )
            if a["failure_code"] == "CRITICAL_CURRENT"
        ]
        self.assertEqual(len(crit_alerts), 2, f"Expected 1 alert per distinct critical episode, got {crit_alerts}")
        self.assertEqual(crit_alerts[0]["event_time"], self.base)
        self.assertEqual(crit_alerts[1]["event_time"], self.base + timedelta(seconds=7))


if __name__ == "__main__":
    unittest.main()
