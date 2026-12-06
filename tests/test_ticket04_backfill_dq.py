from datetime import datetime, timedelta, timezone
import unittest

from src.backfill_7d import generate_backfill_docs
from src.dq_cleaning import clean_readings_and_audit
from src.streaming_rules import default_master_rules


class Ticket04BackfillAndPreAggregationDqTests(unittest.TestCase):
    def setUp(self):
        self.rules = default_master_rules()
        self.now = datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc)

    def test_backfill_matches_live_schema_20_devices_7_full_days_and_no_fault_labels(self):
        docs, audit = generate_backfill_docs(
            now_utc=self.now,
            days=7,
            step_minutes=5,
            seed=42,
            missing_pct=0.5,
            out_of_range_pct=0.5,
            format_pct=2.0,
            duplicate_pct=0.3,
        )
        self.assertGreater(len(docs), 0)
        devices = set()
        machines = set()
        statuses = set()
        timestamps = []
        for doc in docs:
            p = doc["raw_payload"]
            self.assertEqual(
                set(p.keys()),
                {"run_id", "event_id", "tick_id", "machine_id", "device_id", "device_type", "timestamp", "data"},
            )
            machines.add(p["machine_id"])
            devices.add(p["device_id"])
            timestamps.append(p["timestamp"])
            if "status" in p["data"] and p["data"]["status"] is not None:
                statuses.add(str(p["data"]["status"]).strip().upper())

        self.assertEqual(machines, {f"PUMP-{i:02d}" for i in range(1, 6)})
        self.assertEqual(len(devices), 20)
        self.assertTrue(all(not st.startswith("FAULT") for st in statuses), f"Artificial FAULT label found: {statuses}")
        # Continuous 7-day span check
        t_min = datetime.fromisoformat(min(timestamps).replace("Z", "+00:00"))
        t_max = datetime.fromisoformat(max(timestamps).replace("Z", "+00:00"))
        self.assertGreaterEqual((t_max - t_min).total_seconds(), 7 * 86400 - 300)
        self.assertGreater(audit["missing"], 0)
        self.assertGreater(audit["out_of_range"], 0)
        self.assertGreater(audit["inconsistent_format"], 0)
        self.assertGreater(audit["duplicate"], 0)
        self.assertGreater(audit["stuck_rows"], 0)

    def test_single_null_among_valid_readings_in_same_5min_slot_is_detected_before_aggregation(self):
        base = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
        raw_docs = []
        for tick in range(5):
            ts = (base + timedelta(seconds=tick)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
            curr = None if tick == 2 else 38.0 + tick
            raw_docs.append({
                "raw_payload": {
                    "run_id": "sess-a", "event_id": f"sess-a:PUMP-01-MOTOR:{tick}", "tick_id": tick,
                    "machine_id": "PUMP-01", "device_id": "PUMP-01-MOTOR", "device_type": "motor",
                    "timestamp": ts, "data": {"current_a": curr, "motor_temp_c": 50.0, "status": "RUN"},
                }
            })
            raw_docs.append({
                "raw_payload": {
                    "run_id": "sess-a", "event_id": f"sess-a:PUMP-01-FLOW:{tick}", "tick_id": tick,
                    "machine_id": "PUMP-01", "device_id": "PUMP-01-FLOW", "device_type": "flowmeter",
                    "timestamp": ts, "data": {"flow_m3h": 150.0 + tick},
                }
            })
        _, report = clean_readings_and_audit(raw_docs, self.rules, scope_run_id="sess-a")
        self.assertEqual(report["counting_unit"], "reading")
        self.assertEqual(report["missing_fixed"], 1)

    def test_cleaning_protects_dry_run_and_down_from_stuck_sensor_classification(self):
        base = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
        raw_docs = []
        # 8 ticks of dry-run with constant low flow (0.1 m3/h) on PUMP-02 -> real physical fault, NOT stuck sensor
        for tick in range(8):
            ts = (base + timedelta(minutes=5 * tick)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
            raw_docs.append({"raw_payload": {
                "run_id": "s1", "event_id": f"s1:PUMP-02-FLOW:{tick}", "tick_id": tick,
                "machine_id": "PUMP-02", "device_id": "PUMP-02-FLOW", "device_type": "flowmeter",
                "timestamp": ts, "data": {"flow_m3h": 0.1},
            }})
            raw_docs.append({"raw_payload": {
                "run_id": "s1", "event_id": f"s1:PUMP-02-MOTOR:{tick}", "tick_id": tick,
                "machine_id": "PUMP-02", "device_id": "PUMP-02-MOTOR", "device_type": "motor",
                "timestamp": ts, "data": {"current_a": 7.0 + 0.1 * tick, "motor_temp_c": 50.0, "status": "RUN"},
            }})
        # 8 ticks of genuine stuck flowmeter (114.77) on healthy PUMP-04 while current varies -> MUST flag stuck
        for tick in range(8):
            ts = (base + timedelta(minutes=5 * tick)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
            raw_docs.append({"raw_payload": {
                "run_id": "s1", "event_id": f"s1:PUMP-04-FLOW:{tick}", "tick_id": tick,
                "machine_id": "PUMP-04", "device_id": "PUMP-04-FLOW", "device_type": "flowmeter",
                "timestamp": ts, "data": {"flow_m3h": 114.77},
            }})
            raw_docs.append({"raw_payload": {
                "run_id": "s1", "event_id": f"s1:PUMP-04-MOTOR:{tick}", "tick_id": tick,
                "machine_id": "PUMP-04", "device_id": "PUMP-04-MOTOR", "device_type": "motor",
                "timestamp": ts, "data": {"current_a": 30.0 + tick, "motor_temp_c": 50.0, "status": "RUN"},
            }})

        cycles, report = clean_readings_and_audit(raw_docs, self.rules, scope_run_id="s1")
        p2_flows = [c["flow_m3h"] for c in cycles if c["machine_id"] == "PUMP-02"]
        p4_stuck = [c for c in cycles if c["machine_id"] == "PUMP-04" and c.get("is_stuck")]
        self.assertTrue(all(f == 0.1 for f in p2_flows), "Dry-run evidence must be preserved")
        self.assertEqual(len(p4_stuck), 8)
        self.assertEqual(report["stuck_sensor_flagged"], 8)
        self.assertEqual(report["stuck_episodes_detected"], 1)

    def test_backfill_audit_reconciles_injected_vs_caught_in_same_session_and_unit(self):
        docs, injected = generate_backfill_docs(
            now_utc=self.now,
            days=7,
            step_minutes=5,
            seed=42,
            missing_pct=0.5,
            out_of_range_pct=0.5,
            format_pct=2.0,
            duplicate_pct=0.3,
        )
        # Mix in an unrelated live session document; scope_run_id must keep audit isolated to backfill session
        docs_with_live = list(docs) + [{
            "raw_payload": {
                "run_id": "live-other", "event_id": "live-other:PUMP-01-FLOW:1", "tick_id": 1,
                "machine_id": "PUMP-01", "device_id": "PUMP-01-FLOW", "device_type": "flowmeter",
                "timestamp": self.now.strftime("%Y-%m-%dT%H:%M:%S.000Z"), "data": {"flow_m3h": 99999.0},
            }
        }]
        _, report = clean_readings_and_audit(
            docs_with_live, self.rules, scope_run_id=injected["run_id"], injection_truth=injected
        )
        self.assertEqual(report["scope_run_id"], injected["run_id"])
        self.assertEqual(report["duplicate_dropped"], injected["duplicate"])
        self.assertEqual(report["missing_fixed"], injected["missing"])
        self.assertEqual(report["out_of_range_fixed"], injected["out_of_range"])
        self.assertEqual(report["inconsistent_format_fixed"], injected["inconsistent_format"])
        self.assertEqual(report["stuck_episodes_detected"], injected["stuck_episodes"])

    def test_live_injection_reconciliation_ignores_in_flight_ticks_and_catches_mid_stream_drops(self):
        from src.dq_cleaning import reconcile_live_injection_truth

        # Journal has ticks 0..5 (tick 5 is in-flight, tick 4 partially arrived on PUMP-01..PUMP-02 only)
        journal_docs = []
        for tick in range(6):
            journal_docs.append({
                "run_id": "live-1",
                "tick_id": tick,
                "missing": 5,
                "out_of_range": 5,
                "inconsistent_format": 5,
                "machines": {
                    f"PUMP-0{i}": {"missing": 1, "out_of_range": 1, "inconsistent_format": 1}
                    for i in range(1, 6)
                },
            })
        # Observed telemetry ranges: PUMP-01..02 reached tick 4, PUMP-03..05 reached tick 3; tick 5 not yet in telemetry
        observed_ranges = {
            "PUMP-01": (0, 4),
            "PUMP-02": (0, 4),
            "PUMP-03": (0, 3),
            "PUMP-04": (0, 3),
            "PUMP-05": (0, 3),
        }
        truth = reconcile_live_injection_truth("live-1", journal_docs, observed_ranges)
        # Expected: 2*5 + 3*4 = 22 readings per category (NOT 30 from including in-flight tick 5 & uningested tick 4 pumps)
        self.assertEqual(truth["missing"], 22)
        self.assertEqual(truth["out_of_range"], 22)
        self.assertEqual(truth["inconsistent_format"], 22)

        # Mid-stream drop (tick 2 missing in telemetry, still within [0, 4]) MUST still be counted in truth
        self.assertEqual(
            reconcile_live_injection_truth("live-1", journal_docs, {"PUMP-01": (0, 4)})["missing"],
            5,
        )

    def test_live_injection_reconciliation_handles_partial_devices_on_last_tick_of_same_pump(self):
        from src.dq_cleaning import reconcile_live_injection_truth

        # Tick 0..1 on PUMP-01: FLOW has out_of_range, MOTOR has missing + inconsistent_format
        journal_docs = [
            {
                "run_id": "live-2",
                "tick_id": tick,
                "missing": 1,
                "out_of_range": 1,
                "inconsistent_format": 1,
                "machines": {
                    "PUMP-01": {"missing": 1, "out_of_range": 1, "inconsistent_format": 1},
                },
                "devices": {
                    "PUMP-01-FLOW": {"missing": 0, "out_of_range": 1, "inconsistent_format": 0},
                    "PUMP-01-MOTOR": {"missing": 1, "out_of_range": 0, "inconsistent_format": 1},
                },
            }
            for tick in (0, 1)
        ]
        # On tick 1, PUMP-01-FLOW arrived in MongoDB, but PUMP-01-MOTOR has NOT arrived yet (only tick 0)
        device_ranges = {
            "PUMP-01-FLOW": (0, 1),
            "PUMP-01-MOTOR": (0, 0),
        }
        truth = reconcile_live_injection_truth("live-2", journal_docs, device_ranges)
        self.assertEqual(truth["out_of_range"], 2)
        self.assertEqual(truth["missing"], 1)
        self.assertEqual(truth["inconsistent_format"], 1)


if __name__ == "__main__":
    unittest.main()
