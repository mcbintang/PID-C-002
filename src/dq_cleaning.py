"""Tahap 1 ETL: Pembersihan pembacaan pra-agregasi, proteksi anomali fisik, dan audit DQ konsisten."""
from collections import defaultdict
from typing import Optional

from .streaming_rules import MasterRules, correlate_cycles, validate_reading


def _detect_stuck_flow(cycles: list, rules: MasterRules) -> tuple:
    """Menandai sensor flowmeter macet tanpa menghapus bukti dry-run, kavitasi, atau DOWN."""
    min_run = max(2, int(rules.stuck_min_consecutive))
    by_series = defaultdict(list)
    for c in cycles:
        by_series[(c["run_id"], c["machine_id"])].append(c)

    flagged_rows = 0
    episodes = 0
    flagged_by_run = defaultdict(int)
    episodes_by_run = defaultdict(int)

    for (run_id, _machine_id), seq in by_series.items():
        seq.sort(key=lambda x: (x["tick_id"], x["event_time"]))
        i = 0
        n = len(seq)
        while i < n:
            val = seq[i].get("flow_m3h")
            # Lindungi gangguan fisik: hanya pertimbangkan operasi RUN dengan debit normal (>= ambang dry-run)
            if (
                val is None
                or seq[i].get("status") != "RUN"
                or val < rules.dry_run_flow_max_m3h
            ):
                i += 1
                continue
            j = i + 1
            while (
                j < n
                and seq[j].get("flow_m3h") == val
                and seq[j].get("status") == "RUN"
                and seq[j]["tick_id"] == seq[j - 1]["tick_id"] + 1
            ):
                j += 1
            run_len = j - i
            if run_len >= min_run:
                # Pastikan sensor lain (arus atau tekanan hisap) masih bervariasi -> indikasi flowmeter macet
                currents = {seq[k].get("current_a") for k in range(i, j) if seq[k].get("current_a") is not None}
                suctions = {seq[k].get("suction_bar") for k in range(i, j) if seq[k].get("suction_bar") is not None}
                if len(currents) > 1 or len(suctions) > 1:
                    episodes += 1
                    episodes_by_run[run_id] += 1
                    for k in range(i, j):
                        seq[k]["is_stuck"] = True
                        seq[k]["flow_m3h"] = None
                        flagged_rows += 1
                        flagged_by_run[run_id] += 1
            i = j

    return flagged_rows, episodes, flagged_by_run, episodes_by_run


def clean_readings_and_audit(
    raw_docs: list,
    rules: MasterRules,
    scope_run_id: Optional[str] = None,
    injection_truth: Optional[dict] = None,
) -> tuple:
    """
    Membersihkan seluruh pembacaan mentah sebelum agregasi dan menghasilkan laporan audit DQ
    dengan cakupan sesi (`scope_run_id`) dan satuan penghitungan (`reading`) yang konsisten.
    """
    seen_all = set()
    validated_all = []

    scoped_total = 0
    scoped_dup = 0
    scoped_missing = 0
    scoped_oor = 0
    scoped_format = 0

    for doc in raw_docs:
        payload = doc.get("raw_payload", doc) or {}
        ev_id = payload.get("event_id")
        machine_id = payload.get("machine_id")
        ts = payload.get("timestamp")
        run_id = payload.get("run_id")
        in_scope = scope_run_id is None or run_id == scope_run_id

        if in_scope:
            scoped_total += 1

        if not ev_id or not machine_id or not ts:
            continue

        if ev_id in seen_all:
            if in_scope:
                scoped_dup += 1
            continue
        seen_all.add(ev_id)

        cleaned, flags = validate_reading(payload, rules)
        if cleaned["event_time"] is None:
            continue
        if in_scope:
            for fl in flags:
                if fl == "missing":
                    scoped_missing += 1
                elif fl == "out_of_range":
                    scoped_oor += 1
                elif fl == "inconsistent_format":
                    scoped_format += 1
        validated_all.append(cleaned)

    cycles = correlate_cycles(validated_all)
    total_stuck, total_eps, stuck_by_run, eps_by_run = _detect_stuck_flow(cycles, rules)

    if scope_run_id is None:
        scoped_stuck = total_stuck
        scoped_stuck_eps = total_eps
    else:
        scoped_stuck = stuck_by_run.get(scope_run_id, 0)
        scoped_stuck_eps = eps_by_run.get(scope_run_id, 0)

    truth = injection_truth if (injection_truth and (scope_run_id is None or injection_truth.get("run_id") == scope_run_id)) else {}

    dq_report = {
        "scope_run_id": scope_run_id,
        "counting_unit": "reading",
        "total_raw_records": scoped_total,
        "duplicate_dropped": scoped_dup,
        "missing_fixed": scoped_missing,
        "out_of_range_fixed": scoped_oor,
        "inconsistent_format_fixed": scoped_format,
        "stuck_sensor_flagged": scoped_stuck,
        "stuck_episodes_detected": scoped_stuck_eps,
        "duplicate_injected": truth.get("duplicate"),
        "missing_injected": truth.get("missing"),
        "out_of_range_injected": truth.get("out_of_range"),
        "inconsistent_format_injected": truth.get("inconsistent_format"),
        "stuck_sensor_injected": truth.get("stuck_rows"),
        "stuck_episodes_injected": truth.get("stuck_episodes"),
    }
    return cycles, dq_report
