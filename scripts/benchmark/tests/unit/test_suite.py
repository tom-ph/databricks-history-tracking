from contextlib import contextmanager
from dataclasses import asdict, replace
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from scripts.benchmark.dht_bench import runner
from scripts.benchmark.dht_bench.plan import PROFILES
from scripts.benchmark.dht_bench.report import Archive, billing, summarize


@pytest.fixture
def dataset(monkeypatch):
    data = Mock()
    data.dest.schema = "scratch"
    data.heads = {f"t{i:05}": 0 for i in range(100)}
    data.check.return_value = None

    @contextmanager
    def sandbox(*args):
        yield data

    def measure(spark, tables, catalog, schema, trial):
        return dict(
            **asdict(trial),
            elapsed_s=2 if trial.method == "A" else 1,
            path="fallback" if trial.method == "D" else "standalone",
            requests=100,
        )

    monkeypatch.setattr(runner, "sandbox", sandbox)
    monkeypatch.setattr(runner, "measure", measure)
    return data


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
            requests=100,
            path="standalone",
            elapsed_s=2,
        )

    records = runner.run_suite(None, None, "test", plan, submit=submit)
    assert dataset.restore.call_count == plan.measurements == 25
    assert sum(r["kind"] == "shadow" for r in records) == 24
    assert any(r["kind"] == "unavailable" for r in records)
    assert dataset.restore.call_args.args == ("day",)
    trials = [r for r in records if r["kind"] == "trial"]
    assert sum(r["expected_new"] for r in trials[:-1]) == trials[-1]["expected_new"]
    assert trials[-1]["max_schedule_delay_hours"] > 0
    spark = Mock()
    spark.sql.return_value.collect.return_value = [
        SimpleNamespace(run_id=str(i), dbus=2) for i in range(1, 26)
    ]
    dbus = billing(spark, records, 123)
    hourly, daily = summarize(records, dbus, 0.5)
    assert hourly["dbus"] == 48 and hourly["cost_30_days"] == 720
    assert daily["dbus"] == 2 and daily["cost_30_days"] == 30
    del dbus[1]
    assert summarize(records, dbus, 0.5)[0]["cost_30_days"] is None
    assert not summarize(records[:10], dbus, 0.5)[0]["eligible"]


def test_invalid_result_never_used_as_next_seed(dataset):
    dataset.check.side_effect = [None, "missing version"]
    saved = []
    with pytest.raises(RuntimeError, match="missing version"):
        runner.run_suite(None, None, "test", PROFILES["smoke"], save=saved.append)
    assert not saved[-2]["eligible"] and saved[-1]["kind"] == "failed"
    assert dataset.restore.call_count == 1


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
