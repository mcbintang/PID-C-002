import unittest
from collections import Counter
from uuid import UUID

from src.model import Station

TIME = "2026-11-23T08:00:42Z"


def readings(station):
    messages, audit = station.step(TIME)
    return {m["device_id"]: m for m in messages}, audit


class SimulatorTests(unittest.TestCase):
    def test_schema_and_cycle(self):
        station = Station()
        for tick in range(2):
            messages, audit = station.step(TIME)
            cycles = Counter()
            self.assertEqual(len({m["event_id"] for m in messages}), 20)
            for msg in messages:
                self.assertEqual(set(msg), {"device_id", "device_type", "timestamp", "machine_id",
                                            "data", "run_id", "event_id", "tick_id"})
                self.assertEqual(msg["timestamp"], TIME)
                self.assertEqual(msg["tick_id"], tick)
                self.assertEqual(msg["run_id"], station.run_id)
                self.assertEqual(msg["event_id"], f"{station.run_id}:{msg['device_id']}:{tick}")
                cycles[(msg["run_id"], msg["machine_id"], msg["tick_id"])] += 1
            self.assertEqual(list(cycles.values()), [4] * 5)
            self.assertEqual(audit["counts"]["generated"], 20 * (tick + 1))

    def test_restart_and_seed(self):
        first, second = Station(), Station()
        self.assertNotEqual(UUID(first.run_id), UUID(second.run_id))
        for _ in range(40):
            a, _ = readings(first)
            b, _ = readings(second)
            self.assertEqual(a.keys(), b.keys())
            for device in a:
                self.assertNotEqual(a[device]["event_id"], b[device]["event_id"])
                self.assertEqual(a[device]["data"], b[device]["data"])

    def test_physical_episodes_and_recovery(self):
        station = Station()
        frames = [readings(station)[0] for _ in range(21)]
        def value(tick, device, field):
            return frames[tick][device]["data"][field]
        for tick in range(6, 14):
            self.assertEqual(value(tick, "PUMP-02-MOTOR", "status"), "RUN")
            self.assertLess(value(tick, "PUMP-02-FLOW", "flow_m3h"), 1)
            self.assertLess(value(tick, "PUMP-02-MOTOR", "current_a"),
                            value(5, "PUMP-02-MOTOR", "current_a") / 2)
            self.assertLess(value(tick, "PUMP-03-PS", "suction_bar"), station.threshold)
            self.assertGreater(abs(value(tick, "PUMP-03-FLOW", "flow_m3h")
                                   - value(tick-1, "PUMP-03-FLOW", "flow_m3h")), 30)
            self.assertEqual(value(tick, "PUMP-04-MOTOR", "downtime_type"), "unplanned")
        for tick in [0, 5, 14, 20]:
            self.assertGreater(value(tick, "PUMP-02-FLOW", "flow_m3h"), 50)
            self.assertGreater(value(tick, "PUMP-03-PS", "suction_bar"), station.threshold)
            self.assertEqual(value(tick, "PUMP-04-MOTOR", "status"), "RUN")

    def test_audit_and_overlap(self):
        dirty, clean = Station(percentages=(100, 100, 100)), Station()
        for tick in range(20):
            data, audit = readings(dirty)
            baseline, reference = readings(clean)
            self.assertEqual(audit["scenarios"], reference["scenarios"])
            self.assertFalse(reference["injections"])
            for device, msg in data.items():
                expected = []
                values = baseline[device]["data"].copy()
                if device.endswith("MOTOR"):
                    expected.append("missing")
                    values["current_a"] = None
                    if values["status"] == "RUN":
                        expected.append("inconsistent_format")
                        values["status"] = "running"
                elif device.endswith("FLOW"):
                    expected.append("out_of_range")
                    values["flow_m3h"] = 99999
                self.assertEqual(msg["data"], values)
                self.assertEqual(audit["injections"].get(msg["event_id"], []), expected)
            if tick == 6:
                self.assertEqual(audit["scenarios"]["PUMP-02"], "dry_run")
                self.assertIsNone(data["PUMP-02-MOTOR"]["data"]["current_a"])
        self.assertEqual(audit["counts"], {"generated": 400, "injected_missing": 100,
                                          "injected_out_of_range": 100, "injected_inconsistent_format": 92})

    def test_normal_profile_and_independent_controls(self):
        for rates, category in [((100, 0, 0), "missing"), ((0, 100, 0), "out_of_range"),
                                ((0, 0, 100), "inconsistent_format")]:
            station = Station(profile="normal", percentages=rates)
            for _ in range(20):
                _, audit = readings(station)
                self.assertEqual(set(audit["scenarios"].values()), {"normal"})
                self.assertEqual(list(audit["injections"].values()), [[category]] * 5)

    def test_invalid_settings(self):
        for options in [dict(profile="other"), dict(percentages=(-1, 0, 0)),
                        dict(percentages=(0, 101, 0)), dict(threshold=0)]:
            with self.assertRaises(ValueError):
                Station(**options)
