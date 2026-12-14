"""Report only complete comparisons and keep unattributed usage explicitly unknown."""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from statistics import median


def count_mismatch(result, tables, expected_new):
    """Explain failed checks both at run time and when reopening an older archive."""
    expected = {
        "tables_checked": tables,
        "tables_failed": 0,
        "commits_collected": expected_new,
        "gaps_detected": 0,
    }
    return ", ".join(
        f"{key}={result[key]} (expected {value})"
        for key, value in expected.items()
        if result[key] != value
    )


class Archive:
    """One file per event. Volume filesystems need no random writes or appends."""

    def __init__(self, directory):
        self.root = Path(directory)
        self.index = 0

    def save(self, record):
        folder = self.root / record["suite_id"]
        if not self.index:
            folder.mkdir(parents=True, exist_ok=False)
            print(f"Raw results: {folder}", flush=True)
        path = folder / f"{self.index:06}.json"
        path.write_text(json.dumps(record), encoding="utf-8")
        self.index += 1

    def load(self, suite_id):
        if len(suite_id) != 32 or any(ch not in "0123456789abcdef" for ch in suite_id):
            raise ValueError("Invalid suite ID")
        paths = sorted((self.root / suite_id).glob("*.json"))
        if not paths:
            raise ValueError("No matching benchmark results")
        return [json.loads(p.read_text(encoding="utf-8")) for p in paths]


@dataclass(frozen=True)
class Usage:
    dbus: float
    complete: bool


def _covers_run(trial, intervals):
    """Multiple billing intervals can overlap or arrive out of order."""
    start = trial.get("job_start_ms")
    end = trial.get("job_end_ms")
    if not start or not end:
        # Older archives measured the wider submission-to-completion window.
        if not trial.get("job_s"):
            return False
        start = datetime.fromisoformat(trial["started_at"]).timestamp() * 1000
        end = start + trial["job_s"] * 1000
    if end <= start:
        return False
    covered = start
    for row in sorted(intervals, key=lambda row: row.start_ms):
        if row.start_ms > covered:
            break
        covered = max(covered, row.end_ms)
        if covered >= end:
            return True
    return False


def billing(spark, records, workspace_id):
    """Call only on explicit request. Usage may arrive hours after job completion."""
    trials = {
        int(r["job_run_id"]): r
        for r in records
        if r.get("job_run_id") and int(r["workspace_id"]) == int(workspace_id)
    }
    if not trials:
        return {}
    day = min(r["started_at"][:10] for r in trials.values())
    if not day.replace("-", "").isdigit():
        raise ValueError("Invalid usage date")
    query = f"""
        SELECT usage_metadata.job_run_id AS run_id, sum(usage_quantity) AS dbus,
               unix_millis(usage_start_time) AS start_ms, unix_millis(usage_end_time) AS end_ms
        FROM system.billing.usage
        WHERE workspace_id = '{int(workspace_id)}' AND billing_origin_product = 'JOBS'
          AND usage_unit = 'DBU' AND usage_date >= DATE '{day}' - INTERVAL 1 DAY
          AND usage_metadata.job_run_id IN ({",".join(f"'{i}'" for i in sorted(trials))})
        GROUP BY usage_metadata.job_run_id, usage_start_time, usage_end_time
        HAVING sum(usage_quantity) <> 0
    """
    intervals = defaultdict(list)
    for row in spark.sql(query).collect():
        intervals[int(row.run_id)].append(row)
    return {
        run_id: Usage(float(sum(r.dbus for r in rows)), _covers_run(trials[run_id], rows))
        for run_id, rows in intervals.items()
    }


def _usage_summary(group, passes, complete, usage):
    if usage is None or not any(r.get("job_run_id") for r in group):
        return None, None, None
    observed = [usage[r["job_run_id"]] for r in group if r.get("job_run_id") in usage]
    if not observed:
        return "missing", None, None
    if not complete or len(observed) != len(group) or not all(u.complete for u in observed):
        return "partial", None, sum(u.dbus for u in observed)
    dbus = median(sum(usage[r["job_run_id"]].dbus for r in p) for p in passes)
    return "complete", dbus, None


def summarize(records, usage=None, unit_price=None):
    """Hourly results represent a whole logical day, with all 24 runs required."""
    config = records[0]["config"]
    by_trial = defaultdict(list)
    for r in records:
        if r["kind"] == "trial":
            key = r["workload"], r["mode"], r["workers"], r["method"]
            by_trial[key].append(r)
    rows = {}
    for key, group in by_trial.items():
        workload, mode, workers, method = key
        hours = 24 if workload == "hourly" else 1
        passes = [[g for g in group if g["repeat"] == i] for i in range(config["repeats"])]
        complete = all(len(p) == hours and len({r["hour"] for r in p}) == hours for p in passes)
        valid = complete and all(r["eligible"] for r in group)
        times = [sum(r["elapsed_s"] for r in p) for p in passes] if complete else []
        billing_status, dbus, provisional = _usage_summary(group, passes, complete, usage)
        cost = dbus * unit_price if dbus is not None and unit_price is not None else None
        rows[key] = dict(
            workload=workload,
            mode=mode,
            workers=workers,
            method=method,
            paths=sorted({g["path"] for g in group}),
            eligible=valid,
            runs=len(group),
            first_pass_s=times[0] if times else None,
            subsequent_s=median(times[1:]) if len(times) > 1 else None,
            median_s=median(times) if times else None,
            spread_s=max(times) - min(times) if len(times) > 1 else None,
            requests=median(sum(g["requests"] for g in p) for p in passes) if complete else None,
            billing_status=billing_status,
            dbus=dbus,
            provisional_dbus=provisional,
            cost_per_1000=cost * 1000 / config["tables"] if cost is not None else None,
            cost_30_days=cost * 30
            if cost is not None and workload in ("daily", "hourly")
            else None,
        )
        failed = next((r for r in group if r.get("error")), None)
        if failed:
            error = failed["error"]
            if error == "Unexpected table, error, gap or commit counts":
                # Older suites saved all the counters but only a generic failure message.
                error = count_mismatch(failed, config["tables"], failed["expected_new"]) or error
            rows[key]["validation_error"] = error
        if complete:
            for field in (
                "job_s",
                "discovery_s",
                "state_s",
                "history_work_s",
                "merge_s",
                "rows",
                "pickle_bytes",
                "extra_log_requests",
                "groups",
                "standalone",
                "group_errors",
            ):
                if all(g.get(field) is not None for g in group):
                    rows[key][field] = median(sum(g[field] for g in p) for p in passes)
            for field in ("peak_rss_bytes", "max_schedule_delay_hours", "max_lag_seconds"):
                rows[key][field] = max(
                    (g[field] for g in group if g.get(field) is not None), default=None
                )
            rows[key]["tables_per_s"] = config["tables"] * hours / median(times)
    best = {}
    for key, row in rows.items():
        if not row["eligible"]:
            continue
        for base in "AB":
            ref = rows.get((*key[:-1], base))
            if ref and ref["eligible"]:
                row[f"speedup_vs_{base}"] = ref["median_s"] / row["median_s"]
        pair = key[:2]
        if pair not in best or best[pair]["median_s"] > row["median_s"]:
            best[pair] = row
    if records[-1]["kind"] == "complete":
        for row in best.values():
            row["fastest"] = True
    return list(rows.values())
