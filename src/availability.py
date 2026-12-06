"""Perhitungan durasi operasi RUN, unplanned DOWN, planned DOWN, dan availability harian WIB (ADR-0001)."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import heapq
import statistics
from typing import Optional

from .streaming_rules import WIB, time_key_and_dim_row


def compute_availability_pct(run_seconds: int, unplanned_down_seconds: int) -> Optional[float]:
    """Rumus: 100 * RUN / (RUN + unplanned DOWN); mengembalikan None jika penyebut 0."""
    denom = int(run_seconds) + int(unplanned_down_seconds)
    if denom <= 0:
        return None
    return round((int(run_seconds) / denom) * 100.0, 2)


def _classify_cycle(cycle: dict) -> Optional[str]:
    status = cycle.get("status")
    if status == "RUN":
        return "run"
    if status == "PLANNED_DOWN":
        return "planned"
    if status == "DOWN":
        dt_type = (cycle.get("downtime_type") or "unplanned").strip().lower()
        return "planned" if dt_type == "planned" else "unplanned"
    return None


def _split_by_utc_hour(start_utc: datetime, end_utc: datetime) -> list:
    parts = []
    cur = start_utc.astimezone(timezone.utc)
    end = end_utc.astimezone(timezone.utc)
    while cur < end:
        next_hour = cur.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        seg_end = min(end, next_hour)
        sec = (seg_end - cur).total_seconds()
        if sec > 0:
            parts.append((cur.replace(minute=0, second=0, microsecond=0), sec))
        cur = seg_end
    return parts


def _split_by_wib_day(start_utc: datetime, end_utc: datetime) -> list:
    parts = []
    cur_wib = start_utc.astimezone(WIB)
    end_wib = end_utc.astimezone(WIB)
    while cur_wib < end_wib:
        next_midnight = (cur_wib + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        seg_end = min(end_wib, next_midnight)
        sec = (seg_end - cur_wib).total_seconds()
        if sec > 0:
            day_start_wib = cur_wib.replace(hour=0, minute=0, second=0, microsecond=0)
            parts.append((day_start_wib.strftime("%Y-%m-%d"), day_start_wib.astimezone(timezone.utc), sec))
        cur_wib = seg_end
    return parts


def _resolve_machine_intervals(series_intervals: list) -> list:
    """Menghilangkan tumpang tindih lintas run_id dengan prioritas resolusi lebih tinggi (step lebih kecil)."""
    starts = sorted(enumerate(series_intervals), key=lambda entry: entry[1][0])
    boundaries = sorted({point for interval in series_intervals for point in interval[:2]})
    active = []
    resolved = []
    i = 0
    previous = None
    for start, end in zip(boundaries, boundaries[1:]):
        while i < len(starts) and starts[i][1][0] <= start:
            index, interval = starts[i]
            heapq.heappush(active, (interval[3], interval[0], index))
            i += 1
        while active and series_intervals[active[0][2]][1] <= start:
            heapq.heappop(active)
        if active:
            index = active[0][2]
            _, _, kind, step, run = series_intervals[index]
            if previous == index:
                resolved[-1] = (resolved[-1][0], end, kind, step, run)
            else:
                resolved.append((start, end, kind, step, run))
            previous = index
        else:
            previous = None
    return resolved


def compute_daily_wib_and_downtime(cycles: list) -> tuple:
    """
    Menghitung agregasi per jam UTC, per hari kalender WIB (UTC+7), dan daftar kejadian downtime
    dari siklus pengukuran bersih tanpa menggelembungkan data gap.
    """
    by_series = defaultdict(list)
    hourly_metrics = defaultdict(lambda: {"flow": [], "curr": [], "suc": [], "dis": []})
    daily_metrics = defaultdict(lambda: {"flow": [], "curr": [], "suc": [], "dis": [], "day_start_utc": None})

    for c in cycles:
        dt = c["event_time"].astimezone(timezone.utc)
        m_id = c["machine_id"]
        by_series[(c["run_id"], m_id)].append(c)

        hour_dt = dt.replace(minute=0, second=0, microsecond=0)
        hm = hourly_metrics[(hour_dt, m_id)]
        dt_wib = dt.astimezone(WIB)
        day_str = dt_wib.strftime("%Y-%m-%d")
        day_start_utc = dt_wib.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
        dm = daily_metrics[(day_str, m_id)]
        dm["day_start_utc"] = day_start_utc

        for src_k, dst_k in (("flow_m3h", "flow"), ("current_a", "curr"),
                             ("suction_bar", "suc"), ("discharge_bar", "dis")):
            val = c.get(src_k)
            if val is not None:
                hm[dst_k].append(float(val))
                dm[dst_k].append(float(val))

    raw_intervals_by_machine = defaultdict(list)
    for (run_id, m_id), seq in by_series.items():
        seq.sort(key=lambda x: (x["event_time"], x["tick_id"]))
        deltas = []
        for current, following in zip(seq, seq[1:]):
            elapsed = (following["event_time"] - current["event_time"]).total_seconds()
            tick_span = following["tick_id"] - current["tick_id"]
            if elapsed > 0 and tick_span > 0:
                deltas.append(elapsed / tick_span)
        regular_deltas = [d for d in deltas if d <= 300.0]
        if regular_deltas:
            nominal_step = statistics.median_low(regular_deltas)
        elif deltas:
            nominal_step = min(deltas)
        else:
            nominal_step = 1.0
        nominal_step = max(1.0, min(300.0, float(nominal_step)))
        gap_limit = nominal_step * 2.0

        for idx, c in enumerate(seq):
            kind = _classify_cycle(c)
            if kind is None:
                continue
            start_t = c["event_time"].astimezone(timezone.utc)
            end_t = start_t + timedelta(seconds=nominal_step)
            if idx + 1 < len(seq):
                following = seq[idx + 1]
                next_t = following["event_time"].astimezone(timezone.utc)
                delta = (next_t - start_t).total_seconds()
                if following["tick_id"] == c["tick_id"] + 1 and 0 < delta <= gap_limit:
                    end_t = next_t
                elif delta > 0:
                    end_t = min(end_t, next_t)
            raw_intervals_by_machine[m_id].append((start_t, end_t, kind, nominal_step, run_id))

    hourly_dur = defaultdict(lambda: {"run": 0.0, "unplanned": 0.0, "planned": 0.0})
    daily_dur = defaultdict(lambda: {"run": 0.0, "unplanned": 0.0, "planned": 0.0, "day_start_utc": None})
    downtime_events = []

    for m_id, ivs in sorted(raw_intervals_by_machine.items()):
        resolved = _resolve_machine_intervals(ivs)
        # Akumulasi durasi per jam UTC dan per hari kalender WIB
        for start_t, end_t, kind, _, _ in resolved:
            for hour_dt, sec in _split_by_utc_hour(start_t, end_t):
                hourly_dur[(hour_dt, m_id)][kind] += sec
            for day_str, day_start_utc, sec in _split_by_wib_day(start_t, end_t):
                daily_dur[(day_str, m_id)][kind] += sec
                daily_dur[(day_str, m_id)]["day_start_utc"] = day_start_utc

        # Gabungkan interval DOWN yang bersambung menjadi kejadian downtime
        cur_evt = None
        for start_t, end_t, kind, _, _ in resolved:
            if kind in ("unplanned", "planned"):
                if cur_evt and cur_evt["downtime_type"] == kind and start_t == cur_evt["end_time"]:
                    cur_evt["end_time"] = end_t
                else:
                    if cur_evt:
                        downtime_events.append(cur_evt)
                    t_key, _, _, date_wib, _, _, _ = time_key_and_dim_row(start_t)
                    cur_evt = {
                        "time_key": t_key,
                        "start_time": start_t,
                        "end_time": end_t,
                        "date_wib": date_wib,
                        "machine_id": m_id,
                        "failure_code": "PLANNED_MAINTENANCE" if kind == "planned" else "UNPLANNED_DOWN",
                        "downtime_type": kind,
                        "source": "batch",
                    }
            else:
                if cur_evt:
                    downtime_events.append(cur_evt)
                    cur_evt = None
        if cur_evt:
            downtime_events.append(cur_evt)

    for evt in downtime_events:
        evt["duration_seconds"] = int(round((evt["end_time"] - evt["start_time"]).total_seconds()))
    downtime_events = [e for e in downtime_events if e["duration_seconds"] > 0]

    def _avg(vals):
        return round(statistics.fmean(vals), 2) if vals else None

    hourly_keys = sorted(set(hourly_metrics.keys()) | set(hourly_dur.keys()))
    hourly_rows = []
    for hour_dt, m_id in hourly_keys:
        hm = hourly_metrics[(hour_dt, m_id)]
        hd = hourly_dur[(hour_dt, m_id)]
        run_s = int(round(hd["run"]))
        unpl_s = int(round(hd["unplanned"]))
        plan_s = int(round(hd["planned"]))
        t_key = time_key_and_dim_row(hour_dt)[0]
        hourly_rows.append({
            "time_key": t_key,
            "hour_dt": hour_dt,
            "machine_id": m_id,
            "avg_flow_m3h": _avg(hm["flow"]),
            "avg_current_a": _avg(hm["curr"]),
            "avg_suction_bar": _avg(hm["suc"]),
            "avg_discharge_bar": _avg(hm["dis"]),
            "run_seconds": run_s,
            "unplanned_down_seconds": unpl_s,
            "planned_down_seconds": plan_s,
            "availability_pct": compute_availability_pct(run_s, unpl_s),
        })

    daily_keys = sorted(set(daily_metrics.keys()) | set(daily_dur.keys()))
    daily_rows = []
    for day_str, m_id in daily_keys:
        dm = daily_metrics[(day_str, m_id)]
        dd = daily_dur[(day_str, m_id)]
        day_start_utc = dd["day_start_utc"] or dm["day_start_utc"]
        t_key = time_key_and_dim_row(day_start_utc)[0]
        run_s = int(round(dd["run"]))
        unpl_s = int(round(dd["unplanned"]))
        plan_s = int(round(dd["planned"]))
        daily_rows.append({
            "date_wib": day_str,
            "day_start_utc": day_start_utc,
            "time_key": t_key,
            "machine_id": m_id,
            "avg_flow_m3h": _avg(dm["flow"]),
            "avg_current_a": _avg(dm["curr"]),
            "avg_suction_bar": _avg(dm["suc"]),
            "avg_discharge_bar": _avg(dm["dis"]),
            "run_seconds": run_s,
            "unplanned_down_seconds": unpl_s,
            "planned_down_seconds": plan_s,
            "availability_pct": compute_availability_pct(run_s, unpl_s),
        })

    return hourly_rows, daily_rows, downtime_events


def verify_seven_day_coverage(hourly_rows: list, daily_rows: list, expected_pumps: int = 5) -> tuple:
    """Memverifikasi rentang waktu kontinu >= 7 hari dan cakupan harian WIB untuk seluruh pompa."""
    if not hourly_rows or not daily_rows:
        return False, "Tabel fakta kosong"

    hours_by_pump = defaultdict(set)
    for r in hourly_rows:
        hours_by_pump[r["machine_id"]].add(r["hour_dt"])

    days_by_pump = defaultdict(set)
    for r in daily_rows:
        days_by_pump[r["machine_id"]].add(r["date_wib"])

    if len(hours_by_pump) < expected_pumps:
        return False, f"Hanya {len(hours_by_pump)}/{expected_pumps} pompa memiliki data historis"

    problems = []
    one_hour = timedelta(hours=1)
    for m_id, hrs in sorted(hours_by_pump.items()):
        longest_streak = streak = 0
        previous = None
        for hour in sorted(hrs):
            streak = streak + 1 if previous is not None and hour - previous == one_hour else 1
            longest_streak = max(longest_streak, streak)
            previous = hour

        n_days = len(days_by_pump[m_id])
        if longest_streak < 168:
            problems.append(f"{m_id}: hanya {longest_streak} slot jam berurutan (< 168)")
        if n_days < 7:
            problems.append(f"{m_id}: hanya mencakup {n_days} tanggal WIB (< 7 hari)")

    if problems:
        return False, "; ".join(problems)
    return True, f"Cakupan >= 7 hari terverifikasi untuk {len(hours_by_pump)} pompa"


def verify_warehouse_coverage(cur) -> tuple:
    cur.execute(
        """
        SELECT f.machine_id, t.full_datetime
        FROM fact_machine_hourly f
        JOIN dim_time t ON t.time_key = f.time_key
        """
    )
    hourly = [{"machine_id": machine, "hour_dt": hour} for machine, hour in cur.fetchall()]
    cur.execute("SELECT machine_id, date_wib FROM fact_machine_daily")
    daily = [{"machine_id": machine, "date_wib": day} for machine, day in cur.fetchall()]
    return verify_seven_day_coverage(hourly, daily)
