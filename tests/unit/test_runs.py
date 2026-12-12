from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from databricks_history_tracking.core import runs
from databricks_history_tracking.core.incremental import read_new_commits
from databricks_history_tracking.core.schema import COLLECTOR_RUNS

NOW = datetime(2026, 12, 11, 12, tzinfo=timezone.utc)


def test_metrics_combine_reads_gaps_and_failures():
    rows = [
        SimpleNamespace(version=5, timestamp=NOW - timedelta(seconds=2)),
        SimpleNamespace(version=4, timestamp=None),
        SimpleNamespace(version=3, timestamp=NOW - timedelta(minutes=5)),
    ]
    metrics = runs.RunMetrics()
    for saved in (1, 5, 6):
        read = read_new_commits(lambda limit: rows[:limit], last_version=saved)
        metrics.record_read(read, collected_at=NOW)
    metrics.record_failure(history_reads=1)

    assert metrics.tables_checked == 4
    assert metrics.tables_collected == metrics.tables_up_to_date == 1
    assert metrics.tables_failed == 2
    assert metrics.commits_collected == 3
    assert metrics.gaps_detected == 1
    assert metrics.history_reads == 5
    assert metrics.max_lag_seconds == 300


def test_missing_commit_time_leaves_lag_unknown():
    metrics = runs.RunMetrics()
    read = read_new_commits(lambda _: [SimpleNamespace(version=0, timestamp=None)], None)
    metrics.record_read(read, collected_at=NOW)
    assert metrics.max_lag_seconds is None


def test_run_preserves_start_and_saves_metrics_on_success(monkeypatch):
    rows = []

    def save(spark, destination, spec, records):
        assert spec == COLLECTOR_RUNS
        rows.append(dict(zip(spec.column_names, records[0], strict=True)))

    monkeypatch.setattr(runs, "write", save)
    with runs.track_run(None, None, run_id="r1", parallelism=2, compute_type="job_cluster") as run:
        assert rows[0]["status"] == "RUNNING"
        assert rows[0]["finished_at"] is None
        assert rows[0]["tables_checked"] is None
        read = read_new_commits(lambda _: [SimpleNamespace(version=0, timestamp=NOW)], None)
        run.record_read(read, collected_at=NOW + timedelta(seconds=42))

    start, finish = rows
    assert start["started_at"] == finish["started_at"]
    assert start["run_id"] == finish["run_id"] == "r1"
    assert finish["finished_at"] >= finish["started_at"]
    assert finish["compute_type"] == "job_cluster"
    assert finish["parallelism"] == 2
    assert finish["tables_checked"] == 1
    assert finish["status"] == "SUCCESS"
    assert finish["max_lag_seconds"] == 42
    for field in ("job_id", "job_run_id", "workspace_id", "usage_policy_id", "job_tags"):
        assert start[field] is finish[field] is None


def test_reporting_failure_does_not_mask_original_exception(monkeypatch):
    def save(spark, destination, spec, records):
        if records[0][spec.column_names.index("status")] == "FAILED":
            raise RuntimeError("destination unavailable")

    monkeypatch.setattr(runs, "write", save)
    with (
        pytest.raises(ValueError, match="original"),
        runs.track_run(None, None, run_id="r1", parallelism=2),
    ):
        raise ValueError("original")
