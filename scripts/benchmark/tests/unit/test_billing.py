from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from scripts.benchmark.dht_bench.report import billing, summarize


def millis(time):
    return int(datetime.fromisoformat(f"2026-12-13T{time}+01:00").timestamp() * 1000)


def interval(start, end, dbus):
    return SimpleNamespace(run_id="1", start_ms=millis(start), end_ms=millis(end), dbus=dbus)


@pytest.fixture
def records():
    return [
        dict(kind="plan", config=dict(tables=9900, repeats=1)),
        dict(
            kind="trial",
            workload="daily",
            hour=24,
            repeat=0,
            mode="PERFORMANCE_OPTIMIZED",
            workers=4,
            method="E",
            path="grouped",
            eligible=True,
            requests=508,
            elapsed_s=1452,
            workspace_id=123,
            job_run_id=1,
            started_at="2026-12-13T13:44:48+00:00",
            job_start_ms=millis("14:44:49"),
            job_end_ms=millis("15:09:28"),
            job_s=1482,
        ),
        dict(kind="complete"),
    ]


def report(records, rows):
    spark = Mock()
    spark.sql.return_value.collect.return_value = rows
    usage = billing(spark, records, 123)
    [summary] = summarize(records, usage, 0.5)
    return summary


def test_partial_worker_billing_can_be_reopened_after_late_usage(records):
    # E4 had two overlapping billing intervals, both ending before the worker finished.
    rows = [
        interval("14:00", "15:00", 0.189062),
        interval("14:40", "14:50", 0.259724),
    ]
    partial = report(records, rows)
    assert partial["billing_status"] == "partial"
    assert partial["provisional_dbus"] == pytest.approx(0.448786)
    assert partial["dbus"] is partial["cost_per_1000"] is partial["cost_30_days"] is None

    rows.insert(0, interval("15:00", "16:00", 0.051214))
    complete = report(records, rows)
    assert complete["billing_status"] == "complete"
    assert complete["dbus"] == pytest.approx(0.5)
    assert complete["cost_per_1000"] == pytest.approx(0.25 * 1000 / 9900)
    assert complete["cost_30_days"] == pytest.approx(7.5)


@pytest.mark.parametrize(
    "rows",
    [
        [interval("15:00", "16:00", 1)],
        [interval("14:00", "14:50", 1), interval("15:00", "16:00", 2)],
    ],
)
def test_missing_first_or_middle_interval_suppresses_costs(records, rows):
    summary = report(records, rows)
    assert summary["billing_status"] == "partial"
    assert summary["cost_per_1000"] is summary["cost_30_days"] is None


def test_no_matching_usage_stays_unknown(records):
    summary = report(records, [])
    assert summary["billing_status"] == "missing"
    assert summary["dbus"] is summary["provisional_dbus"] is summary["cost_30_days"] is None


def test_old_archives_use_submission_and_wait_time_conservatively(records):
    trial = records[1]
    del trial["job_start_ms"], trial["job_end_ms"]
    assert report(records, [interval("14:00", "15:00", 1)])["billing_status"] == "partial"
    assert report(records, [interval("14:00", "16:00", 2)])["billing_status"] == "complete"
    del trial["job_s"]
    assert report(records, [interval("14:00", "16:00", 2)])["billing_status"] == "partial"
