"""Exercise the coordinator and count actual SQL submissions without a Spark cluster."""

from __future__ import annotations

import re
from collections import Counter
from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import Mock
from weakref import ref

import pytest

from databricks_history_tracking import collector
from databricks_history_tracking.core import runs
from databricks_history_tracking.core.schema import (
    COLLECTOR_EVENTS,
    COLLECTOR_RUNS,
    COLLECTOR_STATE,
    TABLE_COMMITS,
)
from databricks_history_tracking.core.sql import TableName
from databricks_history_tracking.core.store import Destination
from databricks_history_tracking.unity_catalog.targets import Discovery, Mode, Target

DESTINATION = Destination("main", "history")


class Commit(dict):
    @property
    def version(self):
        return self["version"]


class FakeSpark:
    """Log SQL requests and interleave results from the branches of a UNION ALL."""

    def __init__(self):
        self.logs = {}
        self.grouped_logs = {}
        self.state = {}
        self.queries = []
        self.transfers = []
        self.state_scans = 0
        self.supports_groups = True

    def table(self, name):
        assert name == DESTINATION.table(COLLECTOR_STATE).quoted
        self.state_scans += 1
        return self

    def select(self, *columns):
        assert columns == ("table_id", "last_version", "consecutive_failures")
        return self

    def toLocalIterator(self):
        return iter(self.state.values())

    def sql(self, sql):
        self.queries.append(sql)
        branches = sql.split(" UNION ALL ")
        if len(branches) > 1 and not self.supports_groups:
            raise RuntimeError("PARSE_SYNTAX_ERROR")
        rows = []
        for i, branch in enumerate(branches):
            if len(branches) > 1:
                assert branch.startswith(f"SELECT {i} AS _history_source, h.* FROM (")
            match = re.search(r"DESCRIBE HISTORY (`[^ ]+`)(?: LIMIT (\d+))?", branch)
            name, limit = match.groups()
            log = self.logs[name]
            if len(branches) > 1:
                log = self.grouped_logs.get(name, log)
            if isinstance(log, Exception):
                raise log
            versions = log[: int(limit)] if limit else log
            boundary = re.search(r" WHERE h\.version >= (\d+)", branch)
            if boundary:
                versions = [v for v in versions if v >= int(boundary[1])]
            rows.extend(Commit(version=v, _history_source=i, operation=name) for v in versions)
        self.transfers.append(len(rows))
        return SimpleNamespace(collect=lambda: rows[::-1])


class Scenario:
    def __init__(self):
        self.spark = FakeSpark()
        self.targets = []
        self.tables = Mock()
        self.tables.list.return_value = []
        self.events = []
        self.failures = {}
        self.writes = []
        self.fail_write = None

    def add(self, name, log, *, saved=None, failures=0):
        table = TableName("main", "sales", name)
        self.targets.append(Target(name, table, Mode.FULL))
        self.tables.list.return_value.append(SimpleNamespace(name=name, table_id=name))
        self.spark.logs[table.quoted] = log
        if saved is not None or failures:
            self.spark.state[name] = SimpleNamespace(
                table_id=name, last_version=saved, consecutive_failures=failures
            )

    def discover(self, *args, **kwargs):
        return Discovery(tuple(self.targets), tuple(self.events), self.failures)

    def write(self, spark, destination, spec, records):
        if self.fail_write == spec:
            raise RuntimeError("write interrupted")
        self.writes.append((spec, records))

    def rows(self, spec):
        return [
            dict(zip(spec.column_names, row, strict=True))
            for table, records in self.writes
            if table == spec
            for row in records
        ]

    def run(self, **options):
        return collector.run_collector(self.spark, DESTINATION, tables=self.tables, **options)


@pytest.fixture
def scenario(monkeypatch):
    case = Scenario()
    monkeypatch.setattr(collector, "ensure_tables", lambda *args: None)
    monkeypatch.setattr(collector, "discover_targets", case.discover)
    monkeypatch.setattr(collector, "write", case.write)
    monkeypatch.setattr(runs, "write", case.write)
    return case


def test_failed_attempt_and_retry_share_job_context_but_get_distinct_run_ids(scenario, monkeypatch):
    job = runs.JobContext("12", "34", "56", {"Team": "Data"}, "policy")
    keys = []

    def discover(*args, **kwargs):
        keys.append(kwargs["tracking_tag_name"])
        if len(keys) == 1:
            job.job_tags.clear()
            raise RuntimeError("interrupted")
        return scenario.discover(*args, **kwargs)

    monkeypatch.setattr(collector, "discover_targets", discover)
    with pytest.raises(RuntimeError, match="interrupted"):
        scenario.run(job_context=job, tracking_tag_name="my_key")
    assert scenario.rows(COLLECTOR_RUNS)[-1]["job_tags"] == {"Team": "Data"}
    job.job_tags["Team"] = "Data"
    scenario.run(job_context=job, tracking_tag_name="my_key")

    assert keys == ["my_key", "my_key"]
    rows = scenario.rows(COLLECTOR_RUNS)
    assert [row["status"] for row in rows] == ["RUNNING", "FAILED", "RUNNING", "SUCCESS"]
    assert rows[0]["run_id"] != rows[2]["run_id"]
    for row in rows:
        assert (row["workspace_id"], row["job_id"], row["job_run_id"]) == ("12", "34", "56")
        assert row["usage_policy_id"] == "policy"
        assert row["job_tags"] == {"Team": "Data"}


def test_parallel_releases_consumed_results_while_other_reads_are_ready():
    def submit(work, item):
        # Make all reads finish together without relying on thread scheduling.
        future = Future()
        future.set_result(work(item))
        return future

    pool = SimpleNamespace(submit=submit)
    versions = []
    previous = None
    for row in collector._parallel(pool, 3, lambda i: Commit(version=i), range(7)):
        if previous is not None:
            assert previous() is None
        versions.append(row.version)
        previous = ref(row)

    assert sorted(versions) == list(range(7))


def test_many_small_tables_share_queries_and_writes(scenario):
    for i in range(1024):
        head = 10 + i % 4
        scenario.add(f"t{i}", range(head, -1, -1), saved=10)

    result = scenario.run()

    assert result.metrics.tables_checked == 1024
    assert result.metrics.tables_up_to_date == 256
    assert result.metrics.tables_collected == 768
    assert result.metrics.commits_collected == 1536
    assert result.metrics.history_reads == len(scenario.spark.queries) == 64
    assert sum(scenario.spark.transfers) == 1024 + 1536
    assert scenario.spark.state_scans == 1
    assert scenario.tables.list.call_count == 1  # One schema recheck for the whole batch.
    assert [spec for spec, _ in scenario.writes] == [
        COLLECTOR_RUNS,
        TABLE_COMMITS,
        COLLECTOR_STATE,
        COLLECTOR_RUNS,
    ]
    commits = scenario.rows(TABLE_COMMITS)
    assert all(row["operation"] == f"`main`.`sales`.`{row['table_id']}`" for row in commits)
    assert Counter(row["version"] for row in commits) == {11: 768, 12: 512, 13: 256}
    run = scenario.rows(COLLECTOR_RUNS)[-1]
    assert run["status"] == "SUCCESS"
    assert run["parallelism"] == 16


def test_idle_tables_transfer_one_row_each_and_only_refresh_state(scenario):
    for i in range(23):
        scenario.add(f"t{i}", range(100, -1, -1), saved=100)

    result = scenario.run(write_batch_size=10)

    assert result.metrics.tables_up_to_date == 23
    assert result.metrics.history_reads == 2
    assert sum(scenario.spark.transfers) == 23
    assert [len(rows) for spec, rows in scenario.writes if spec == COLLECTOR_STATE] == [10, 10, 3]
    assert not scenario.rows(TABLE_COMMITS)
    assert not scenario.rows(COLLECTOR_EVENTS)


def test_short_grouped_windows_do_not_turn_retained_commits_into_gaps(scenario, monkeypatch):
    from databricks_history_tracking.core import history

    # Reproduce the smoke counters with short branches, despite a successful UNION ALL.
    monkeypatch.setattr(history, "stored_versions", lambda *args: iter(()))
    for i in range(100):
        versions = list(range(i if i <= 5 else 0, -1, -1))
        scenario.add(f"t{i:05}", versions, saved=0)
        name = scenario.targets[-1].table.quoted
        scenario.spark.grouped_logs[name] = versions[:3]

    result = scenario.run(parallelism=4, history_batch_size=16)

    assert result.metrics.commits_collected == 15
    assert result.metrics.gaps_detected == result.metrics.tables_failed == 0
    assert result.metrics.tables_up_to_date == 95
    assert not scenario.rows(COLLECTOR_EVENTS)
    assert {(r["table_id"], r["version"]) for r in scenario.rows(TABLE_COMMITS)} == {
        (f"t{i:05}", v) for i in range(1, 6) for v in range(1, i + 1)
    }
    queries = scenario.spark.queries
    assert sum(scenario.spark.transfers) == 109 + 5 + 6
    assert result.metrics.history_reads == len(queries) == 9
    assert {q.split()[2] for q in queries if "UNION" not in q} == {
        "`main`.`sales`.`t00004`",
        "`main`.`sales`.`t00005`",
    }


def test_recheck_internal_holes_and_short_first_load_before_checkpointing(scenario):
    scenario.add("active", [13, 12, 11, 10], saved=10)
    scenario.add("new", [3, 2, 1, 0])
    scenario.spark.grouped_logs = {
        scenario.targets[0].table.quoted: [13, 11, 11, 10],
        scenario.targets[1].table.quoted: [3, 2],
    }
    result = scenario.run()
    assert result.metrics.history_reads == 3
    assert result.metrics.commits_collected == 7
    assert not scenario.rows(COLLECTOR_EVENTS)
    assert {(r["table_id"], r["version"]) for r in scenario.rows(TABLE_COMMITS)} == {
        *(("active", v) for v in (11, 12, 13)),
        *(("new", v) for v in range(4)),
    }


def test_failed_window_confirmation_preserves_checkpoint(scenario):
    scenario.add("active", PermissionError("denied"), saved=10)
    scenario.add("idle", [7], saved=7)
    scenario.spark.grouped_logs[scenario.targets[0].table.quoted] = [14, 13]
    result = scenario.run()
    assert result.metrics.tables_failed == 1
    assert not scenario.rows(TABLE_COMMITS)
    assert not scenario.rows(COLLECTOR_EVENTS)
    assert {r["table_id"]: r["last_version"] for r in scenario.rows(COLLECTOR_STATE)} == {
        "active": 10,
        "idle": 7,
    }


def test_empty_log_in_one_branch_does_not_hide_other_commits(scenario):
    scenario.add("empty", [], saved=8)
    scenario.add("active", [1, 0], saved=0)

    result = scenario.run()

    assert result.metrics.history_reads == 2
    assert result.metrics.tables_failed == result.metrics.commits_collected == 1
    assert "EmptyHistoryError" in result.failures[scenario.targets[0].table]
    assert {row["table_id"]: row["last_version"] for row in scenario.rows(COLLECTOR_STATE)} == {
        "empty": 8,
        "active": 1,
    }


def test_big_tables_alone_need_further_reads_and_writes_are_bounded(scenario):
    scenario.add("tiny", [1, 0])
    scenario.add("new", range(39, -1, -1))
    scenario.add("busy", range(17, -1, -1), saved=10)
    result = scenario.run(write_batch_size=10, parallelism=1)

    assert result.metrics.history_reads == len(scenario.spark.queries) == 3
    assert result.metrics.commits_collected == 49
    assert [len(rows) for spec, rows in scenario.writes if spec == TABLE_COMMITS] == [
        10,
        10,
        10,
        10,
        9,
    ]
    assert {row["table_id"]: row["last_version"] for row in scenario.rows(COLLECTOR_STATE)} == {
        "tiny": 1,
        "new": 39,
        "busy": 17,
    }


def test_changed_and_missing_ids_discard_only_unconfirmed_histories(scenario, monkeypatch):
    from databricks_history_tracking.core import history

    monkeypatch.setattr(history, "stored_versions", lambda *args: iter(()))
    scenario.add("swapped", [15, 14], saved=10)
    scenario.add("gone", [1], saved=4)
    scenario.add("healthy", [2, 1], saved=1)
    scenario.tables.list.return_value = [
        SimpleNamespace(name="swapped", table_id="replacement"),
        SimpleNamespace(name="healthy", table_id="healthy"),
    ]

    result = scenario.run()

    assert {t.table for t in result.failures} == {"swapped", "gone"}
    assert result.metrics.tables_failed == 2
    assert result.metrics.commits_collected == result.metrics.tables_collected == 1
    assert result.metrics.history_reads == len(scenario.spark.queries)
    assert result.metrics.gaps_detected == 0
    assert not scenario.rows(COLLECTOR_EVENTS)
    assert [row["table_id"] for row in scenario.rows(TABLE_COMMITS)] == ["healthy"]
    assert {r["table_id"]: r["last_version"] for r in scenario.rows(COLLECTOR_STATE)} == {
        "swapped": 10,
        "gone": 4,
        "healthy": 2,
    }


def test_failed_identity_check_never_writes_even_the_first_batch(scenario):
    scenario.add("large", range(39, -1, -1))
    scenario.tables.list.side_effect = PermissionError("access denied")

    result = scenario.run(write_batch_size=3)

    assert "access denied" in result.failures[scenario.targets[0].table]
    assert not scenario.rows(TABLE_COMMITS)
    assert scenario.rows(COLLECTOR_STATE)[0]["last_version"] is None
    assert scenario.rows(COLLECTOR_RUNS)[-1]["status"] == "PARTIAL"


def test_group_failure_isolated_to_unreadable_table(scenario):
    scenario.add("private", PermissionError("denied"), saved=7, failures=2)
    scenario.add("healthy", [4, 3], saved=3)
    scenario.add("fresh", [2, 1, 0])
    scenario.add("idle", [7], saved=7)
    unresolved = TableName("main", "sales", "unresolved")
    scenario.failures[unresolved] = "no table id"

    result = scenario.run(history_batch_size=2)

    assert result.metrics.history_reads == len(scenario.spark.queries) == 4
    assert result.metrics.tables_failed == 2
    assert result.failures[unresolved] == "no table id"
    assert result.metrics.tables_checked == 5
    states = {row["table_id"]: row for row in scenario.rows(COLLECTOR_STATE)}
    assert states["private"]["consecutive_failures"] == 3
    assert states["private"]["last_version"] == 7
    assert "denied" in states["private"]["last_error"]
    assert states["healthy"]["last_version"] == 4
    assert len(states) == 4
    assert scenario.rows(COLLECTOR_RUNS)[-1]["status"] == "PARTIAL"


@pytest.mark.parametrize(("batch_size", "requests"), [(1, 64), (4, 65)])
def test_unsupported_syntax_falls_back_once_per_run(scenario, batch_size, requests):
    scenario.spark.supports_groups = False
    for i in range(64):
        scenario.add(str(i), [3, 2, 1], saved=1)
    result = scenario.run(history_batch_size=batch_size)
    assert result.metrics.history_reads == len(scenario.spark.queries) == requests
    assert result.metrics.commits_collected == 128
    assert result.failures == {}


def test_gaps_and_regressions_are_written_before_advancing_state(monkeypatch, scenario):
    from databricks_history_tracking.core import history

    monkeypatch.setattr(history, "stored_versions", lambda *args: iter([11]))
    scenario.add("expired", [14, 13], saved=10)
    scenario.add("regression", [3], saved=7)
    result = scenario.run()

    assert result.metrics.gaps_detected == result.metrics.tables_failed == 1
    assert result.metrics.history_reads == len(scenario.spark.queries) == 3
    assert set(scenario.spark.queries[1:]) == {
        "DESCRIBE HISTORY `main`.`sales`.`expired` LIMIT 14",
        "DESCRIBE HISTORY `main`.`sales`.`regression` LIMIT 4",
    }
    assert [spec for spec, _ in scenario.writes] == [
        COLLECTOR_RUNS,
        TABLE_COMMITS,
        COLLECTOR_EVENTS,
        COLLECTOR_STATE,
        COLLECTOR_RUNS,
    ]
    assert {
        (r["event_type"], r["first_version"], r["last_version"])
        for r in scenario.rows(COLLECTOR_EVENTS)
    } == {("gap", 12, 12), ("version_regression", 3, 7)}
    states = {r["table_id"]: r for r in scenario.rows(COLLECTOR_STATE)}
    assert states["expired"]["last_version"] == 14
    assert states["regression"]["last_version"] == 7
    assert states["regression"]["consecutive_failures"] == 1


@pytest.mark.parametrize("spec", [TABLE_COMMITS, COLLECTOR_EVENTS])
def test_interrupted_write_never_checkpoints_unwritten_data(scenario, spec):
    scenario.add("orders", [1, 0])
    scenario.add("regression", [1, 0], saved=9)
    scenario.fail_write = spec
    with pytest.raises(RuntimeError, match="write interrupted"):
        scenario.run()
    assert not scenario.rows(COLLECTOR_STATE)
    assert scenario.rows(COLLECTOR_RUNS)[-1]["status"] == "FAILED"


def test_interrupted_first_load_reports_only_unrecoverable_versions(scenario, monkeypatch):
    from databricks_history_tracking.core import history

    scenario.add("orders", range(8, -1, -1))

    def interrupt(spark, destination, spec, records):
        if spec == TABLE_COMMITS and scenario.rows(TABLE_COMMITS):
            raise RuntimeError("interrupted after first batch")
        scenario.write(spark, destination, spec, records)

    with monkeypatch.context() as patch:
        patch.setattr(collector, "write", interrupt)
        with pytest.raises(RuntimeError, match="interrupted after first batch"):
            scenario.run(write_batch_size=2)
    assert not scenario.rows(COLLECTOR_STATE)

    def saved(spark, destination, table_id, gap):
        for row in scenario.rows(TABLE_COMMITS):
            if row["table_id"] == table_id and gap.first <= row["version"] <= gap.last:
                yield row["version"]

    monkeypatch.setattr(history, "stored_versions", saved)
    scenario.spark.logs[scenario.targets[0].table.quoted] = [8, 7, 6, 5]
    retry = scenario.run(write_batch_size=2)
    assert retry.metrics.gaps_detected == 1
    assert [r["version"] for r in scenario.rows(TABLE_COMMITS)] == [0, 1, 5, 6, 7, 8]
    [gap] = scenario.rows(COLLECTOR_EVENTS)
    assert (gap["event_type"], gap["first_version"], gap["last_version"]) == ("gap", 2, 4)
    assert scenario.rows(COLLECTOR_STATE)[0]["last_version"] == 8


def test_empty_selection_does_not_scan_state_or_history(scenario):
    result = scenario.run()
    assert result.metrics.tables_checked == scenario.spark.state_scans == 0
    assert not scenario.spark.queries
    assert [spec for spec, _ in scenario.writes] == [COLLECTOR_RUNS, COLLECTOR_RUNS]


@pytest.mark.parametrize("setting", ["parallelism", "history_batch_size", "write_batch_size"])
def test_rejects_nonpositive_limits_before_start(scenario, setting):
    with pytest.raises(ValueError, match="positive"):
        scenario.run(**{setting: 0})
    assert not scenario.writes
