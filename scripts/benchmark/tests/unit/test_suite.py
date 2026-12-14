from contextlib import contextmanager
from dataclasses import asdict, replace
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from scripts.benchmark.dht_bench import runner
from scripts.benchmark.dht_bench.fixtures import sandbox
from scripts.benchmark.dht_bench.plan import PROFILES, Budget, BudgetExpired
from scripts.benchmark.dht_bench.report import Archive, billing, summarize


@pytest.fixture
def dataset(monkeypatch):
    data = Mock()
    data.dest.schema = "scratch"
    data.heads = {f"t{i:05}": 0 for i in range(100)}
    data.check.return_value = None

    @contextmanager
    def sandbox(*args, schema):
        data.dest.schema = schema or "scratch"
        yield data

    def measure(spark, tables, catalog, schema, trial, *, suite_id=""):
        return dict(
            **asdict(trial),
            elapsed_s=2 if trial.method == "A" else 1,
            path="fallback" if trial.method == "D" else "standalone",
            requests=100,
        )

    monkeypatch.setattr(runner, "sandbox", sandbox)
    monkeypatch.setattr(runner, "measure", measure)
    return data


def test_existing_schema_passes_the_current_suite_id_to_worker(dataset):
    plan = replace(PROFILES["smoke"], methods="B", modes=("STANDARD",))
    submit = Mock(return_value={"method": "B", "path": "standalone"})
    records = runner.run_suite(None, None, "test", plan, schema="my_schema", submit=submit)
    suite_id = records[0]["suite_id"]
    dataset.create.assert_called_once_with(None, suite_id)
    assert records[1]["schema"] == "my_schema"
    assert not records[1]["temporary_schema"]
    assert submit.call_args.kwargs == {"suite_id": suite_id}


def test_replay_report_and_archive(dataset, tmp_path):
    archive = Archive(tmp_path)
    records = runner.run_suite(None, None, "test", PROFILES["smoke"], save=archive.save)
    assert dataset.restore.call_count == 3
    report = summarize(archive.load(records[0]["suite_id"]))
    rows = {r["method"]: r for r in report}
    assert not rows["D"]["eligible"]
    assert rows["B"]["fastest"] and rows["B"]["speedup_vs_A"] == 2
    assert rows["A"]["dbus"] is None
    assert billing(None, records, 123) == {}


def test_hourly_cost_requires_complete_attribution(dataset):
    plan = replace(PROFILES["smoke"], methods="B", workloads=("cadence",), modes=("STANDARD",))
    ids = iter(range(1, 26))

    def submit(dest, trial, remaining):
        return dict(
            **asdict(trial),
            job_run_id=next(ids),
            workspace_id=123,
            job_start_ms=1000,
            job_end_ms=3000,
            requests=100,
            path="standalone",
            elapsed_s=2,
        )

    coordinator = {"workspace_id": 123, "job_id": 22, "job_run_id": 99}
    records = runner.run_suite(None, None, "test", plan, submit=submit, coordinator=coordinator)
    assert dataset.restore.call_count == plan.measurements == 25
    assert sum(r["kind"] == "shadow" for r in records) == 24
    assert any(r["kind"] == "unavailable" for r in records)
    assert dataset.restore.call_args.args == ("day",)
    trials = [r for r in records if r["kind"] == "trial"]
    assert sum(r["expected_new"] for r in trials[:-1]) == trials[-1]["expected_new"]
    assert trials[-1]["max_schedule_delay_hours"] > 0
    spark = Mock()
    spark.sql.return_value.collect.return_value = [
        SimpleNamespace(run_id=str(i), dbus=2, start_ms=900, end_ms=4000) for i in range(1, 26)
    ]
    dbus = billing(spark, records, 123)
    query = spark.sql.call_args.args[0]
    assert "job_run_id IN" in query and "'99'" not in query
    hourly, daily = summarize(records, dbus, 0.5)
    assert hourly["billing_status"] == daily["billing_status"] == "complete"
    assert hourly["dbus"] == 48 and hourly["cost_30_days"] == 720
    assert daily["dbus"] == 2 and daily["cost_30_days"] == 30
    del dbus[1]
    hourly, daily = summarize(records, dbus, 0.5)
    assert hourly["billing_status"] == "partial" and hourly["provisional_dbus"] == 46
    assert hourly["dbus"] is hourly["cost_per_1000"] is hourly["cost_30_days"] is None
    assert daily["billing_status"] == "complete"
    assert not summarize(records[:10], dbus, 0.5)[0]["eligible"]


@pytest.mark.parametrize("failure", [BudgetExpired, RuntimeError])
def test_worker_result_survives_interrupted_validation(dataset, tmp_path, failure):
    plan = replace(PROFILES["smoke"], methods="B", modes=("STANDARD",))
    archive = Archive(tmp_path)
    dataset.check.side_effect = [None, failure("interrupted")]
    submit = Mock(
        return_value=dict(
            method="B",
            workers=4,
            mode="STANDARD",
            path="standalone",
            job_run_id=456,
            workspace_id=123,
            elapsed_s=42,
            requests=100,
        )
    )
    if failure is BudgetExpired:
        runner.run_suite(None, None, "test", plan, submit=submit, save=archive.save)
        status = "stopped"
    else:
        with pytest.raises(RuntimeError, match="interrupted"):
            runner.run_suite(None, None, "test", plan, submit=submit, save=archive.save)
        status = "failed"

    [folder] = tmp_path.iterdir()
    records = archive.load(folder.name)
    assert records[-1]["kind"] == status
    [trial] = [r for r in records if r["kind"] == "trial"]
    assert (trial["job_run_id"], trial["workspace_id"], trial["elapsed_s"]) == (456, 123, 42)
    assert trial["validation"] == "incomplete" and not trial["eligible"]
    [summary] = summarize(records)
    assert summary["requests"] == 100 and failure.__name__ in summary["validation_error"]
    assert not summary["eligible"] and "fastest" not in summary


def test_invalid_result_never_used_as_next_seed(dataset):
    dataset.check.side_effect = [None, "missing version"]
    saved = []
    with pytest.raises(RuntimeError, match="missing version"):
        runner.run_suite(None, None, "test", PROFILES["smoke"], save=saved.append)
    assert not saved[-2]["eligible"] and saved[-1]["kind"] == "failed"
    assert summarize(saved)[0]["validation_error"] == "missing version"
    assert dataset.restore.call_count == 1


def test_failed_smoke_reports_mismatches_even_for_old_archives():
    plan = PROFILES["smoke"]
    trial = dict(
        kind="trial",
        workload="mixed",
        method="D",
        mode="PERFORMANCE_OPTIMIZED",
        workers=4,
        repeat=0,
        hour=1,
        eligible=False,
        path="grouped",
        requests=7,
        groups=7,
        standalone=0,
        elapsed_s=76,
        expected_new=15,
        tables_checked=100,
        tables_failed=0,
        commits_collected=12,
        gaps_detected=2,
        error="Unexpected table, error, gap or commit counts",
    )
    expected = "commits_collected=12 (expected 15), gaps_detected=2 (expected 0)"
    with sandbox(Mock(), "test", plan, Budget(1)) as data:
        assert data.check(trial, trial["expected_new"]) == expected

    (row,) = summarize([dict(kind="plan", config=asdict(plan)), trial, dict(kind="failed")])
    assert row["validation_error"] == expected
    assert not row["eligible"] and "fastest" not in row
    assert row["groups"] == 7 and row["standalone"] == 0


def test_optional_lineage_observations_only_use_synthetic_tables(dataset):
    plan = replace(PROFILES["smoke"], methods="B", workloads=("cadence",))
    dataset.dest.catalog = "test"
    dataset.sql.return_value.collect.return_value = [
        SimpleNamespace(target_table_name="t00000", latest=1),
        SimpleNamespace(target_table_name="unrelated", latest=2),
    ]
    records = runner.run_suite(None, None, "test", plan, lineage_view="lab.access.changes")
    lineage = [r for r in records if r.get("strategy") == "lineage"]
    assert len(lineage) == 24
    assert [r["checked"] for r in lineage[:2]] == [1, 0]
    query = dataset.sql.call_args.args[0]
    assert "`lab`.`access`.`changes`" in query
    assert "target_table_schema = 'scratch'" in query and "event_time >=" in query
