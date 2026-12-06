"""Model pompa dan injeksi kualitas data, satu langkah per detik simulasi."""
import math
import random
from collections import Counter
from uuid import uuid4

DEVICES = (
    ("PS", "pressure_suction"),
    ("PD", "pressure_discharge"),
    ("FLOW", "flowmeter"),
    ("MOTOR", "motor"),
)
CATEGORIES = ("missing", "out_of_range", "inconsistent_format")


class Station:
    def __init__(self, seed=42, profile="demo", percentages=(0, 0, 0), threshold=0.5):
        if profile not in ("normal", "demo"):
            raise ValueError("SIM_PROFILE must be normal or demo")
        if len(percentages) != 3 or not all(0 <= pct <= 100 for pct in percentages):
            raise ValueError("Each injection probability must be in [0, 100]")
        if not 0.1 <= threshold <= 1.0:
            raise ValueError("CAVITATION_THRESHOLD_BAR must be in [0.1, 1.0]")
        self.run_id = str(uuid4())
        self.profile = profile
        self.physics = random.Random(seed)
        self.quality = random.Random(seed + 1)
        self.percentages = percentages
        self.threshold = threshold
        self.tick_id = 0
        self.loads = [0.5] * 5
        self.counts = Counter(generated=0, **{f"injected_{c}": 0 for c in CATEGORIES})

    def readings(self, i):
        phase = self.tick_id % 20
        scenario = "normal"
        if self.profile == "demo" and 6 <= phase < 14:
            scenario = {2: "dry_run", 3: "cavitation", 4: "down"}.get(i, "normal")
        elif self.profile == "demo" and 15 <= phase <= 17:
            scenario = {2: "critical_current", 3: "critical_temperature", 4: "critical_pressure"}.get(i, "normal")
        target = 0.5 + 0.2 * math.sin(self.tick_id / 9 + i)
        load = 0.8 * self.loads[i-1] + 0.2 * target + self.physics.uniform(-0.015, 0.015)
        self.loads[i-1] = load
        suction = 1.5 - 0.25 * load
        discharge = 3.5 + 1.8 * load
        flow = 100 + 8 * i + 100 * load
        current = 24 + 32 * load
        motor = {"motor_temp_c": round(38 + 24 * load, 2), "status": "RUN"}
        if scenario == "dry_run":
            flow, current, discharge = 0.2 * load, 6 + load, 0.4
        elif scenario == "cavitation":
            suction = self.threshold * (0.35 + 0.1 * load)
            flow += 65 if phase % 2 else -65
        elif scenario == "down":
            flow, current, discharge = 0, 0, 0.2
            motor.update(status="DOWN", downtime_type="unplanned")
        elif scenario == "critical_current":
            current = 65 + load
        elif scenario == "critical_temperature":
            motor["motor_temp_c"] = round(85 + load, 2)
        elif scenario == "critical_pressure":
            discharge = 6.5 + load
        motor["current_a"] = round(current, 2)
        return scenario, ({"suction_bar": round(suction, 2)},
                          {"discharge_bar": round(discharge, 2)},
                          {"flow_m3h": round(flow, 2)}, motor)

    def inject(self, data):
        changes = []
        eligible = (("current_a" in data, "current_a", None),
                    ("flow_m3h" in data, "flow_m3h", 99999),
                    (data.get("status") == "RUN", "status", "running"))
        for category, pct, (allowed, field, value) in zip(CATEGORIES, self.percentages, eligible):
            if allowed and self.quality.random() * 100 < pct:
                data[field] = value
                self.counts[f"injected_{category}"] += 1
                changes.append(category)
        return changes

    def step(self, timestamp):
        messages, episodes, injections = [], {}, {}
        for i in range(1, 6):
            machine = f"PUMP-{i:02d}"
            scenario, readings = self.readings(i)
            episodes[machine] = scenario
            for (suffix, device_type), data in zip(DEVICES, readings):
                device = f"{machine}-{suffix}"
                event = f"{self.run_id}:{device}:{self.tick_id}"
                changes = self.inject(data)
                if changes:
                    injections[event] = changes
                messages.append(dict(run_id=self.run_id, event_id=event, tick_id=self.tick_id,
                                     machine_id=machine, device_id=device, device_type=device_type,
                                     timestamp=timestamp, data=data))
        self.counts["generated"] += len(messages)
        audit = dict(run_id=self.run_id, tick_id=self.tick_id, scenarios=episodes,
                     injections=injections, counts=dict(self.counts))
        self.tick_id += 1
        return messages, audit
