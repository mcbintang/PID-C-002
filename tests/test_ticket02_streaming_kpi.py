from datetime import datetime, timedelta
from importlib.util import find_spec
import unittest
from unittest.mock import MagicMock, Mock, patch

from src.streaming_rules import (
    aggregate_window_kpis,
    compute_station_total_flow,
    default_master_rules,
    normalize_status,
    validate_reading,
)


class Ticket02StreamingValidationAndKpiTests(unittest.TestCase):
    def setUp(self):
        self.rules = default_master_rules()

    def test_status_normalization_handles_inconsistent_casing_and_synonyms(self):
        self.assertEqual(normalize_status("RUN"), "RUN")
        self.assertEqual(normalize_status(" running "), "RUN")
        self.assertEqual(normalize_status("Run"), "RUN")
        self.assertEqual(normalize_status("DOWN"), "DOWN")
        self.assertEqual(normalize_status("stopped"), "DOWN")
        self.assertEqual(normalize_status(None), None)

    def test_valid_zero_flow_is_distinguished_from_missing_and_out_of_range(self):
        zero_msg = {
            "run_id": "r1", "event_id": "r1:PUMP-02-FLOW:1", "tick_id": 1,
            "machine_id": "PUMP-02", "device_id": "PUMP-02-FLOW", "device_type": "flowmeter",
            "timestamp": "2026-12-01T00:00:01Z", "data": {"flow_m3h": 0.0},
        }
        cleaned_zero, flags_zero = validate_reading(zero_msg, self.rules)
        self.assertEqual(cleaned_zero["data"]["flow_m3h"], 0.0)
        self.assertEqual(flags_zero, [])

        missing_msg = {
            "run_id": "r1", "event_id": "r1:PUMP-02-FLOW:2", "tick_id": 2,
            "machine_id": "PUMP-02", "device_id": "PUMP-02-FLOW", "device_type": "flowmeter",
            "timestamp": "2026-12-01T00:00:02Z", "data": {"flow_m3h": None},
        }
        cleaned_missing, flags_missing = validate_reading(missing_msg, self.rules)
        self.assertIsNone(cleaned_missing["data"]["flow_m3h"])
        self.assertIn("missing", flags_missing)

        spike_msg = {
            "run_id": "r1", "event_id": "r1:PUMP-02-FLOW:3", "tick_id": 3,
            "machine_id": "PUMP-02", "device_id": "PUMP-02-FLOW", "device_type": "flowmeter",
            "timestamp": "2026-12-01T00:00:03Z", "data": {"flow_m3h": 99999.0},
        }
        cleaned_spike, flags_spike = validate_reading(spike_msg, self.rules)
        self.assertIsNone(cleaned_spike["data"]["flow_m3h"])
        self.assertIn("out_of_range", flags_spike)

    def test_window_kpi_ignores_duplicates_missing_and_out_of_range_values(self):
        msgs = [
            # Valid motor reading 40A + duplicate event_id (must not bias average)
            {
                "run_id": "r1", "event_id": "r1:PUMP-01-MOTOR:1", "tick_id": 1,
                "machine_id": "PUMP-01", "device_id": "PUMP-01-MOTOR", "device_type": "motor",
                "timestamp": "2026-12-01T00:00:01Z", "data": {"current_a": 40.0, "motor_temp_c": 50.0, "status": "running"},
            },
            {
                "run_id": "r1", "event_id": "r1:PUMP-01-MOTOR:1", "tick_id": 1,
                "machine_id": "PUMP-01", "device_id": "PUMP-01-MOTOR", "device_type": "motor",
                "timestamp": "2026-12-01T00:00:01Z", "data": {"current_a": 40.0, "motor_temp_c": 50.0, "status": "running"},
            },
            # Second valid reading 50A
            {
                "run_id": "r1", "event_id": "r1:PUMP-01-MOTOR:2", "tick_id": 2,
                "machine_id": "PUMP-01", "device_id": "PUMP-01-MOTOR", "device_type": "motor",
                "timestamp": "2026-12-01T00:00:02Z", "data": {"current_a": 50.0, "motor_temp_c": 52.0, "status": "RUN"},
            },
            # Missing current
            {
                "run_id": "r1", "event_id": "r1:PUMP-01-MOTOR:3", "tick_id": 3,
                "machine_id": "PUMP-01", "device_id": "PUMP-01-MOTOR", "device_type": "motor",
                "timestamp": "2026-12-01T00:00:03Z", "data": {"current_a": None, "motor_temp_c": 52.0, "status": "RUN"},
            },
            # Out-of-range spike 500A (must be filtered before aggregation)
            {
                "run_id": "r1", "event_id": "r1:PUMP-01-MOTOR:4", "tick_id": 4,
                "machine_id": "PUMP-01", "device_id": "PUMP-01-MOTOR", "device_type": "motor",
                "timestamp": "2026-12-01T00:00:04Z", "data": {"current_a": 500.0, "motor_temp_c": 52.0, "status": "RUN"},
            },
            # Valid flow 150 + out-of-range 99999 + missing None
            {
                "run_id": "r1", "event_id": "r1:PUMP-01-FLOW:1", "tick_id": 1,
                "machine_id": "PUMP-01", "device_id": "PUMP-01-FLOW", "device_type": "flowmeter",
                "timestamp": "2026-12-01T00:00:01Z", "data": {"flow_m3h": 150.0},
            },
            {
                "run_id": "r1", "event_id": "r1:PUMP-01-FLOW:2", "tick_id": 2,
                "machine_id": "PUMP-01", "device_id": "PUMP-01-FLOW", "device_type": "flowmeter",
                "timestamp": "2026-12-01T00:00:02Z", "data": {"flow_m3h": 99999.0},
            },
            {
                "run_id": "r1", "event_id": "r1:PUMP-01-FLOW:3", "tick_id": 3,
                "machine_id": "PUMP-01", "device_id": "PUMP-01-FLOW", "device_type": "flowmeter",
                "timestamp": "2026-12-01T00:00:03Z", "data": {"flow_m3h": None},
            },
        ]
        kpis = aggregate_window_kpis(msgs, window_minutes=1, rules=self.rules)
        self.assertEqual(len(kpis), 1)
        row = kpis[0]
        self.assertEqual(row["avg_current_a"], 45.0)
        self.assertEqual(row["max_current_a"], 50.0)
        self.assertEqual(row["avg_flow_m3h"], 150.0)
        self.assertEqual(row["run_count"], 4)

    def test_station_total_flow_after_late_single_pump_update_sums_all_valid_pumps(self):
        # Initial 5 pumps in window (PUMP-05 missing/unavailable, PUMP-04 valid 0.0 when DOWN)
        stored = {
            "PUMP-01": 150.0,
            "PUMP-02": 100.0,
            "PUMP-03": 170.0,
            "PUMP-04": 0.0,
            "PUMP-05": None,
        }
        self.assertEqual(compute_station_total_flow(stored), 420.0)
        # Late update arrives for PUMP-05 only; total must include all 5 pumps, not just PUMP-05
        stored["PUMP-05"] = 180.0
        self.assertEqual(compute_station_total_flow(stored), 600.0)
        # All unavailable -> None (not 0.0)
        self.assertIsNone(compute_station_total_flow({"PUMP-01": None, "PUMP-02": None}))


@unittest.skipUnless(find_spec("pyspark") and find_spec("pymysql"), "Memerlukan image Spark proyek")
class Ticket02SparkSinkTests(unittest.TestCase):
    def test_window_is_committed_after_mysql_deadlock(self):
        import pymysql

        from src.spark_streaming import write_window_to_mysql

        start = datetime(2026, 12, 1, 3)
        batch = Mock()
        batch.rdd.isEmpty.return_value = False
        batch.collect.return_value = [{
            "win_start": start,
            "win_end": start + timedelta(minutes=1),
            "machine_id": "PUMP-02",
            "avg_current": 40.0,
            "max_current": 45.0,
            "avg_flow": 120.0,
            "std_flow": 5.0,
            "min_suction": 1.3,
        }]
        deadlocked = MagicMock()
        deadlocked_cursor = deadlocked.cursor.return_value.__enter__.return_value
        deadlocked_cursor.fetchone.return_value = (0, 0)
        deadlocked_cursor.execute.side_effect = [None, pymysql.err.OperationalError(1213, "Deadlock")]
        recovered = MagicMock()
        recovered_cursor = recovered.cursor.return_value.__enter__.return_value
        recovered_cursor.fetchone.return_value = (0, 0)
        recovered_cursor.fetchall.return_value = [("PUMP-02", 120.0)]

        with patch("pymysql.connect", side_effect=[deadlocked, recovered]):
            write_window_to_mysql(batch, 0, "1m")

        deadlocked.rollback.assert_called_once()
        recovered.commit.assert_called_once()


if __name__ == "__main__":
    unittest.main()
