"""Aturan validasi pembacaan, agregasi KPI, korelasi siklus, dan deteksi alert (Topik 2B)."""
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import statistics
from typing import Optional

WIB = timezone(timedelta(hours=7))
DAY_NAMES = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")

NUMERIC_FIELDS = ("flow_m3h", "current_a", "suction_bar", "discharge_bar", "motor_temp_c")

STATUS_MAP = {
    "RUN": "RUN",
    "RUNNING": "RUN",
    "DOWN": "DOWN",
    "STOP": "DOWN",
    "STOPPED": "DOWN",
    "PLANNED_DOWN": "PLANNED_DOWN",
    "MAINTENANCE": "PLANNED_DOWN",
}


@dataclass(frozen=True)
class MasterRules:
    cavitation_suction_max_bar: float = 0.50
    cavitation_flow_std_min: float = 30.00
    cavitation_window_cycles: int = 4
    dry_run_flow_max_m3h: float = 1.00
    dry_run_current_max_a: float = 15.00
    dry_run_consecutive_cycles: int = 3
    critical_current_max_a: float = 60.00
    critical_motor_temp_max_c: float = 80.00
    critical_discharge_max_bar: float = 6.00
    flow_bounds: tuple = (0.0, 350.0)
    current_bounds: tuple = (0.0, 120.0)
    suction_bounds: tuple = (0.0, 5.0)
    discharge_bounds: tuple = (0.0, 10.0)
    motor_temp_bounds: tuple = (0.0, 150.0)
    stuck_min_consecutive: int = 6

    def bounds_for(self, field: str) -> tuple:
        return {
            "flow_m3h": self.flow_bounds,
            "current_a": self.current_bounds,
            "suction_bar": self.suction_bounds,
            "discharge_bar": self.discharge_bounds,
            "motor_temp_c": self.motor_temp_bounds,
        }[field]


def default_master_rules() -> MasterRules:
    return MasterRules()


def load_master_rules_from_mysql(conn) -> MasterRules:
    """Membaca ambang signature, ambang kritis, dan batas fisik dari master data MySQL."""
    defaults = default_master_rules()
    kwargs = dict(
        cavitation_suction_max_bar=defaults.cavitation_suction_max_bar,
        cavitation_flow_std_min=defaults.cavitation_flow_std_min,
        cavitation_window_cycles=defaults.cavitation_window_cycles,
        dry_run_flow_max_m3h=defaults.dry_run_flow_max_m3h,
        dry_run_current_max_a=defaults.dry_run_current_max_a,
        dry_run_consecutive_cycles=defaults.dry_run_consecutive_cycles,
        critical_current_max_a=defaults.critical_current_max_a,
        critical_motor_temp_max_c=defaults.critical_motor_temp_max_c,
        critical_discharge_max_bar=defaults.critical_discharge_max_bar,
        flow_bounds=defaults.flow_bounds,
        current_bounds=defaults.current_bounds,
        suction_bounds=defaults.suction_bounds,
        discharge_bounds=defaults.discharge_bounds,
        motor_temp_bounds=defaults.motor_temp_bounds,
        stuck_min_consecutive=defaults.stuck_min_consecutive,
    )
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT cavitation_suction_max_bar, cavitation_flow_std_min, cavitation_window_cycles,
                   dry_run_flow_max_m3h, dry_run_current_max_a,
                   dry_run_consecutive_cycles, critical_current_max_a,
                   critical_motor_temp_max_c, critical_discharge_max_bar,
                   motor_temp_min_valid_c, motor_temp_max_valid_c,
                   stuck_min_consecutive
            FROM master_thresholds
            WHERE rule_name = 'default_pump_rules'
            LIMIT 1
            """
        )
        row = cur.fetchone()
        if row:
            kwargs["cavitation_suction_max_bar"] = float(row[0])
            kwargs["cavitation_flow_std_min"] = float(row[1])
            kwargs["cavitation_window_cycles"] = int(row[2])
            kwargs["dry_run_flow_max_m3h"] = float(row[3])
            kwargs["dry_run_current_max_a"] = float(row[4])
            kwargs["dry_run_consecutive_cycles"] = int(row[5])
            kwargs["critical_current_max_a"] = float(row[6])
            kwargs["critical_motor_temp_max_c"] = float(row[7])
            kwargs["critical_discharge_max_bar"] = float(row[8])
            kwargs["motor_temp_bounds"] = (float(row[9]), float(row[10]))
            kwargs["stuck_min_consecutive"] = int(row[11])

        cur.execute(
            """
            SELECT device_type, MIN(min_valid), MAX(max_valid)
            FROM dim_sensor
            GROUP BY device_type
            """
        )
        type_to_key = {
            "flowmeter": "flow_bounds",
            "motor": "current_bounds",
            "pressure_suction": "suction_bounds",
            "pressure_discharge": "discharge_bounds",
        }
        for dtype, lo, hi in cur.fetchall():
            if dtype in type_to_key and lo is not None and hi is not None:
                kwargs[type_to_key[dtype]] = (float(lo), float(hi))
    return MasterRules(**kwargs)


def parse_utc(ts_value) -> Optional[datetime]:
    if ts_value is None:
        return None
    if isinstance(ts_value, datetime):
        return ts_value.astimezone(timezone.utc) if ts_value.tzinfo else ts_value.replace(tzinfo=timezone.utc)
    try:
        text = str(ts_value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def time_key_and_dim_row(dt_utc: datetime) -> tuple:
    dt_utc = dt_utc.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    dt_wib = dt_utc.astimezone(WIB)
    t_key = int(dt_utc.strftime("%Y%m%d%H"))
    return (
        t_key,
        dt_utc.strftime("%Y-%m-%d %H:%M:%S"),
        dt_utc.strftime("%Y-%m-%d"),
        dt_wib.strftime("%Y-%m-%d"),
        int(dt_utc.hour),
        int(dt_wib.hour),
        DAY_NAMES[dt_wib.weekday()],
    )


def normalize_status(raw_status) -> Optional[str]:
    if raw_status is None:
        return None
    key = str(raw_status).strip().upper()
    if not key:
        return None
    return STATUS_MAP.get(key, key)


def validate_reading(payload: dict, rules: MasterRules) -> tuple:
    """Memvalidasi satu pembacaan mentah sebelum agregasi tanpa mengubah null menjadi 0."""
    raw_data = payload.get("data") or {}
    clean_data = {}
    flags = []

    for field in NUMERIC_FIELDS:
        if field not in raw_data:
            continue
        val = raw_data[field]
        if val is None or val == "":
            clean_data[field] = None
            flags.append("missing")
            continue
        try:
            num = float(val)
        except (TypeError, ValueError):
            clean_data[field] = None
            flags.append("inconsistent_format")
            continue
        lo, hi = rules.bounds_for(field)
        if num < lo or num > hi:
            clean_data[field] = None
            flags.append("out_of_range")
        else:
            clean_data[field] = num

    if "status" in raw_data:
        raw_st = raw_data["status"]
        if raw_st is None or str(raw_st).strip() == "":
            clean_data["status"] = None
            flags.append("missing")
        else:
            norm = normalize_status(raw_st)
            if str(raw_st) != norm:
                flags.append("inconsistent_format")
            clean_data["status"] = norm

    if "downtime_type" in raw_data and raw_data["downtime_type"] is not None:
        clean_data["downtime_type"] = str(raw_data["downtime_type"]).strip().lower()

    cleaned = {
        "run_id": payload.get("run_id"),
        "event_id": payload.get("event_id"),
        "tick_id": payload.get("tick_id"),
        "machine_id": payload.get("machine_id"),
        "device_id": payload.get("device_id"),
        "device_type": payload.get("device_type"),
        "timestamp": payload.get("timestamp"),
        "event_time": parse_utc(payload.get("timestamp")),
        "data": clean_data,
    }
    return cleaned, flags


def compute_station_total_flow(window_pump_flows: dict) -> Optional[float]:
    """Menjumlahkan debit seluruh pompa yang punya pembacaan valid (0.0 dihitung, None diabaikan)."""
    valid = [float(v) for v in window_pump_flows.values() if v is not None]
    if not valid:
        return None
    return round(sum(valid), 2)


def _floor_window(dt_utc: datetime, window_minutes: int) -> datetime:
    minute = (dt_utc.minute // window_minutes) * window_minutes
    return dt_utc.replace(minute=minute, second=0, microsecond=0)


def aggregate_window_kpis(raw_messages: list, window_minutes: int, rules: MasterRules) -> list:
    """Deduplikasi, validasi pra-agregasi, dan agregasi jendela KPI untuk pengujian & paritas."""
    seen = set()
    buckets = defaultdict(lambda: {"currents": [], "flows": [], "suctions": [], "run_count": 0})
    for msg in raw_messages:
        ev_id = msg.get("event_id")
        if not ev_id or ev_id in seen:
            continue
        seen.add(ev_id)
        cleaned, _ = validate_reading(msg, rules)
        dt = cleaned["event_time"]
        machine_id = cleaned["machine_id"]
        if dt is None or not machine_id:
            continue
        win_start = _floor_window(dt, window_minutes)
        bucket = buckets[(win_start, machine_id)]
        data = cleaned["data"]
        if data.get("current_a") is not None:
            bucket["currents"].append(data["current_a"])
        if data.get("flow_m3h") is not None:
            bucket["flows"].append(data["flow_m3h"])
        if data.get("suction_bar") is not None:
            bucket["suctions"].append(data["suction_bar"])
        if data.get("status") == "RUN":
            bucket["run_count"] += 1

    results = []
    per_window_flows = defaultdict(dict)
    for (win_start, machine_id), vals in sorted(buckets.items()):
        avg_flow = round(statistics.fmean(vals["flows"]), 2) if vals["flows"] else None
        per_window_flows[win_start][machine_id] = avg_flow
        results.append({
            "window_start": win_start,
            "window_end": win_start + timedelta(minutes=window_minutes),
            "machine_id": machine_id,
            "avg_current_a": round(statistics.fmean(vals["currents"]), 2) if vals["currents"] else None,
            "max_current_a": round(max(vals["currents"]), 2) if vals["currents"] else None,
            "avg_flow_m3h": avg_flow,
            "std_flow_m3h": round(statistics.pstdev(vals["flows"]), 2) if len(vals["flows"]) >= 2 else 0.0 if vals["flows"] else None,
            "min_suction_bar": round(min(vals["suctions"]), 2) if vals["suctions"] else None,
            "run_count": vals["run_count"],
        })
    for row in results:
        row["station_total_flow_m3h"] = compute_station_total_flow(per_window_flows[row["window_start"]])
    return results


def correlate_cycles(validated_readings: list) -> list:
    """Menggabungkan pembacaan antarsensor secara ketat per (run_id, machine_id, tick_id)."""
    grouped = {}
    for item in validated_readings:
        run_id = item.get("run_id")
        machine_id = item.get("machine_id")
        tick_id = item.get("tick_id")
        dt = item.get("event_time") or parse_utc(item.get("timestamp"))
        if run_id is None or not machine_id or tick_id is None or dt is None:
            continue
        key = (str(run_id), str(machine_id), int(tick_id))
        cycle = grouped.get(key)
        if cycle is None:
            cycle = {
                "run_id": str(run_id),
                "machine_id": str(machine_id),
                "tick_id": int(tick_id),
                "event_time": dt,
                "flow_m3h": None,
                "current_a": None,
                "suction_bar": None,
                "discharge_bar": None,
                "motor_temp_c": None,
                "status": None,
                "downtime_type": None,
                "devices": {},
            }
            grouped[key] = cycle
        elif dt < cycle["event_time"]:
            cycle["event_time"] = dt

        data = item.get("data") or {}
        dev_type = item.get("device_type")
        dev_id = item.get("device_id")
        if dev_type and dev_id:
            cycle["devices"][dev_type] = dev_id
        for field in ("flow_m3h", "current_a", "suction_bar", "discharge_bar", "motor_temp_c", "status", "downtime_type"):
            if field in data and data[field] is not None:
                cycle[field] = data[field]

    return sorted(grouped.values(), key=lambda c: (c["run_id"], c["machine_id"], c["tick_id"], c["event_time"]))


class AlertDetector:
    """Detektor stateful per (run_id, machine_id) dengan satuan 1 episode = 1 alert."""

    def __init__(self, rules: MasterRules, source: str = "stream"):
        self.rules = rules
        self.source = source
        self.cav_window_cycles = max(2, int(rules.cavitation_window_cycles))
        self._dry_state = {}
        self._cav_state = {}
        self._crit_state = {}
        self._crit_grace = set()
        self._last_seen_tick = {}

    def snapshot(self):
        return {
            "dry": list(self._dry_state.items()),
            "cavitation": list(self._cav_state.items()),
            "critical": [(run, machine, code, flag) for ((run, machine), code), flag in self._crit_state.items()],
            "crit_grace": [(run, machine, code) for (run, machine), code in sorted(self._crit_grace)],
            "ticks": list(self._last_seen_tick.items()),
        }

    def restore(self, state):
        self._dry_state = {tuple(k): v for k, v in state["dry"]}
        self._cav_state = {tuple(k): v for k, v in state["cavitation"]}
        self._crit_state = {((run, machine), code): flag for run, machine, code, flag in state["critical"]}
        self._crit_grace = {((run, machine), code) for run, machine, code in state.get("crit_grace", [])}
        self._last_seen_tick = {tuple(k): v for k, v in state["ticks"]}

    def _make_alert(self, cycle: dict, event_time: datetime, detected_at: datetime,
                    failure_code: str, device_type: str, detail: str) -> dict:
        event_utc = event_time.astimezone(timezone.utc)
        det_utc = max(event_utc, detected_at.astimezone(timezone.utc))
        t_key, _, _, date_wib, _, _, _ = time_key_and_dim_row(event_utc)
        default_suffix = {
            "motor": "MOTOR",
            "flowmeter": "FLOW",
            "pressure_suction": "PS",
            "pressure_discharge": "PD",
        }.get(device_type, "MOTOR")
        device_id = cycle["devices"].get(device_type) or f"{cycle['machine_id']}-{default_suffix}"
        ep_key = f"{self.source}:{cycle['run_id']}:{cycle['machine_id']}:{failure_code}:{event_utc.strftime('%Y%m%dT%H%M%SZ')}"
        return {
            "time_key": t_key,
            "event_time": event_utc,
            "detected_at": det_utc,
            "date_wib": date_wib,
            "machine_id": cycle["machine_id"],
            "device_id": device_id,
            "failure_code": failure_code,
            "episode_key": ep_key,
            "source": self.source,
            "detail": detail,
        }

    def process_cycles(self, cycles: list, detected_override: Optional[datetime] = None) -> list:
        alerts = []
        ordered = sorted(cycles, key=lambda c: (c["run_id"], c["machine_id"], c["tick_id"], c["event_time"]))
        for c in ordered:
            key = (c["run_id"], c["machine_id"])
            # Abaikan tick duplikat/terulang agar penghitung konfirmasi tidak menggelembung
            prev_tick = self._last_seen_tick.get(key)
            if prev_tick is not None and c["tick_id"] <= prev_tick:
                continue
            self._last_seen_tick[key] = c["tick_id"]

            dt = c["event_time"]
            det_ts = detected_override if (detected_override is not None and detected_override >= dt) else dt

            # 1. Dry-run per siklus dengan konfirmasi beruntun (ADR-0002)
            # flow_m3h is not None menjamin data hilang tidak dianggap debit 0
            is_dry = (
                c["status"] == "RUN"
                and c["flow_m3h"] is not None
                and c["flow_m3h"] < self.rules.dry_run_flow_max_m3h
                and c["current_a"] is not None
                and c["current_a"] < self.rules.dry_run_current_max_a
            )
            is_missing_mid_run = (
                c["status"] == "RUN" and (c["flow_m3h"] is None or c["current_a"] is None)
            )
            dry_state = self._dry_state.setdefault(
                key, {"streak": 0, "start_time": None, "emitted": False, "last_tick": None}
            )
            if is_dry:
                allowed_gap = 2 if dry_state["emitted"] else 1
                if dry_state["streak"] == 0 or (
                    dry_state["last_tick"] is not None and c["tick_id"] > dry_state["last_tick"] + allowed_gap
                ):
                    dry_state["streak"] = 1
                    dry_state["start_time"] = dt
                    dry_state["emitted"] = False
                else:
                    dry_state["streak"] += 1
                dry_state["last_tick"] = c["tick_id"]
                if dry_state["streak"] >= self.rules.dry_run_consecutive_cycles and not dry_state["emitted"]:
                    dry_state["emitted"] = True
                    alerts.append(
                        self._make_alert(
                            c,
                            event_time=dry_state["start_time"],
                            detected_at=det_ts,
                            failure_code="DRY_RUN",
                            device_type="motor",
                            detail=(
                                f"Dry-run terkonfirmasi ({dry_state['streak']} siklus): "
                                f"status=RUN, flow={c['flow_m3h']:.2f} m3/h (<{self.rules.dry_run_flow_max_m3h}), "
                                f"current={c['current_a']:.2f} A (<{self.rules.dry_run_current_max_a})"
                            ),
                        )
                    )
            elif is_missing_mid_run and dry_state["emitted"]:
                # Satu tick kotor/hilang di tengah episode dry-run tidak mereset status emitted (anti double-alert)
                dry_state["last_tick"] = c["tick_id"]
            else:
                dry_state["streak"] = 0
                dry_state["start_time"] = None
                dry_state["emitted"] = False
                dry_state["last_tick"] = c["tick_id"]

            # 2. Kavitasi: tekanan hisap rendah + fluktuasi debit tinggi pada window siklus yang sama
            cst = self._cav_state.setdefault(key, {"buf": [], "in_episode": False, "last_tick": None})
            if c["suction_bar"] is not None and c["flow_m3h"] is not None:
                last_tick = cst.get("last_tick")
                if last_tick is None and cst["buf"]:
                    last_tick = cst["buf"][-1][0]
                if cst["buf"] and c["tick_id"] > cst["buf"][-1][0] + 1:
                    allowed_gap = 2 if cst["in_episode"] else 1
                    cst["buf"] = []
                    if last_tick is None or c["tick_id"] > last_tick + allowed_gap:
                        cst["in_episode"] = False
                cst["buf"].append((c["tick_id"], dt, c["suction_bar"], c["flow_m3h"]))
                if len(cst["buf"]) > self.cav_window_cycles:
                    cst["buf"] = cst["buf"][-self.cav_window_cycles:]
                cst["last_tick"] = c["tick_id"]
                if c["suction_bar"] >= self.rules.cavitation_suction_max_bar:
                    cst["in_episode"] = False
                elif len(cst["buf"]) == self.cav_window_cycles:
                    low_suction = all(item[2] < self.rules.cavitation_suction_max_bar for item in cst["buf"])
                    flow_std = statistics.pstdev(item[3] for item in cst["buf"])
                    if low_suction and flow_std > self.rules.cavitation_flow_std_min:
                        if not cst["in_episode"]:
                            cst["in_episode"] = True
                            min_suc = min(item[2] for item in cst["buf"])
                            alerts.append(
                                self._make_alert(
                                    c,
                                    event_time=cst["buf"][0][1],
                                    detected_at=det_ts,
                                    failure_code="CAVITATION",
                                    device_type="pressure_suction",
                                    detail=(
                                        f"Kavitasi: min_suction={min_suc:.2f} bar "
                                        f"(<{self.rules.cavitation_suction_max_bar}), "
                                        f"std_flow={flow_std:.2f} m3/h (>{self.rules.cavitation_flow_std_min})"
                                    ),
                                )
                            )
                    else:
                        cst["in_episode"] = False
            elif c["status"] != "RUN" or not cst["in_episode"]:
                cst["buf"] = []
                cst["in_episode"] = False

            # 3. Ambang kritis perangkat (hanya dari pembacaan valid; 1 tick kotor/hilang tidak memicu duplikat)
            checks = (
                (
                    "CRITICAL_CURRENT",
                    "motor",
                    c["current_a"],
                    c["current_a"] is not None and c["current_a"] > self.rules.critical_current_max_a,
                    f"Arus motor={c['current_a']:.2f} A (>{self.rules.critical_current_max_a} A)"
                    if c["current_a"] is not None else "",
                ),
                (
                    "CRITICAL_TEMP",
                    "motor",
                    c["motor_temp_c"],
                    c["motor_temp_c"] is not None and c["motor_temp_c"] > self.rules.critical_motor_temp_max_c,
                    f"Suhu motor={c['motor_temp_c']:.2f} C (>{self.rules.critical_motor_temp_max_c} C)"
                    if c["motor_temp_c"] is not None else "",
                ),
                (
                    "CRITICAL_PRESSURE",
                    "pressure_discharge",
                    c["discharge_bar"],
                    c["discharge_bar"] is not None and c["discharge_bar"] > self.rules.critical_discharge_max_bar,
                    f"Tekanan buang={c['discharge_bar']:.2f} bar (>{self.rules.critical_discharge_max_bar} bar)"
                    if c["discharge_bar"] is not None else "",
                ),
            )
            for code, dev_type, val, active, msg in checks:
                ckey = (key, code)
                if val is None:
                    if self._crit_state.get(ckey) and ckey not in self._crit_grace:
                        self._crit_grace.add(ckey)
                    else:
                        self._crit_state[ckey] = False
                        self._crit_grace.discard(ckey)
                elif active:
                    self._crit_grace.discard(ckey)
                    if not self._crit_state.get(ckey):
                        self._crit_state[ckey] = True
                        alerts.append(self._make_alert(c, event_time=dt, detected_at=det_ts,
                                                       failure_code=code, device_type=dev_type, detail=msg))
                else:
                    self._crit_state[ckey] = False
                    self._crit_grace.discard(ckey)

        return alerts

