from collections import Counter
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from scripts.benchmark.dht_bench.fixtures import sandbox
from scripts.benchmark.dht_bench.measure import measure
from scripts.benchmark.dht_bench.plan import PROFILES, Budget, BudgetExpired, Trial, changes
from scripts.benchmark.dht_bench.selection import Shadow


def test_profiles_and_rotating_order():
    assert [p.tables for p in PROFILES.values()] == [100, 1000, 9900]
    assert PROFILES["scale"].measurements == 8
    plan = PROFILES["comparison"]
    trials = list(plan.trials(0))
    assert len(trials) == 25
    assert {t.workers for t in trials} == {1, 4, 8, 16, 32}
    assert {t.method for t in trials} == set("ABCDE")
    assert set(trials) == set(plan.trials(1))
    assert trials[0] != next(plan.trials(1))
    assert plan.measurements == 450


@pytest.mark.parametrize(
    "override",
    [
        {"methods": "X"},
        {"workers": [0]},
        {"minutes": 0},
        {"tables": 0},
        {"tables": 10000},
        {"tables": 10001},
        {"workloads": ["unknown"]},
        {"modes": ["all"]},
        {"depth": 2.5},
        {"methods": "AA"},
    ],
)
def test_bad_options_rejected_before_provisioning(override):
    with pytest.raises(ValueError):
        replace(PROFILES["smoke"], **override)


@pytest.mark.parametrize(
    ("workloads", "maximum"),
    [
        (["first"], 9992),
        (["mixed"], 9990),
        (["first", "idle", "mixed"], 9990),
        (["cadence"], 9988),
        (["mixed", "cadence"], 9988),
    ],
)
def test_schema_quota_counts_distinct_snapshots(workloads, maximum):
    plan = replace(PROFILES["scale"], workloads=workloads, tables=maximum)
    assert plan.schema_objects == 10_000
    with pytest.raises(ValueError, match=rf"10001 .*limit 10000.*At most {maximum}"):
        replace(plan, tables=maximum + 1)


def test_schema_object_count_matches_created_tables_and_views():
    plan = replace(PROFILES["smoke"], tables=1, workloads=["mixed", "cadence"])
    tables = Mock()
    tables.list.return_value = [SimpleNamespace(name="t00000", table_id="id")]
    spark = Mock()
    with sandbox(spark, "test", plan, Budget(1)) as data:
        data.create(tables, "suite")
        for label in ("step", "day", "step"):
            data.snapshot(label)
    statements = [call.args[0] for call in spark.sql.call_args_list]
    creates = sum(s.startswith(("CREATE TABLE", "CREATE VIEW")) for s in statements)
    assert creates == plan.schema_objects


def test_existing_schema_quota_checked_before_any_writes():
    spark = Mock()
    spark.sql.return_value.where.return_value.count.return_value = 91
    with (
        pytest.raises(ValueError, match=r"91 existing .*10001 .*limit 10000"),
        sandbox(spark, "test", PROFILES["scale"], Budget(1), schema="team-test"),
    ):
        pytest.fail("over-capacity suite must not start")
    spark.sql.assert_called_once_with("SHOW TABLES IN `test`.`team-test`")
    spark.sql.return_value.where.assert_called_once_with("NOT isTemporary")


def test_same_daily_deltas_and_reproducible_hours():
    plan = PROFILES["comparison"]
    schedule = changes(plan, "cadence")
    assert len(schedule) == 24
    assert schedule == changes(plan, "cadence")
    counts = Counter()
    for hour in schedule:
        counts.update(hour)
    assert counts == changes(plan, "mixed")[0]
    assert len(counts) == 50 and max(counts.values()) > 4
    assert set(changes(plan, "small")[0].values()) == {1, 2, 3, 4}
    assert set(changes(plan, "catchup")[0].values()) == {40}


def test_shadow_cannot_observe_a_change_early():
    shadow = Shadow(["quiet"], "adaptive")
    shadow.step(1, {})
    missed = shadow.step(2, {"quiet": 2})
    assert missed["avoided"] == missed["changed_skipped"] == 1
    assert missed["pending_commits"] == 2
    observed = shadow.step(3, {})
    assert observed["recovered_late"] == 2 and observed["max_delay_hours"] == 1
    assert shadow.step(4, {})["checked"] == 1


def test_lineage_delays_forced_reads_and_bounded_reconciliation():
    s = Shadow(["t", "renamed", "retry", "silent"], "lineage")
    step = s.step(1, {"t": 1, "silent": 1}, set(), force={"renamed", "retry", "new"})
    assert step["checked"] == 3 and step["pending_commits"] == 2
    assert s.step(2, {}, {"t"})["recovered_late"] == 1
    assert s.step(6, {}, set())["pending_commits"] == 0
    assert s.step(7, {}, None)["avoided"] == 0


def test_cleanup_only_when_create_succeeded():
    spark = Mock()
    spark.sql.side_effect = RuntimeError("already exists")
    with (
        pytest.raises(RuntimeError, match="already exists"),
        sandbox(spark, "test", PROFILES["smoke"], Budget(1)),
    ):
        pytest.fail("creation failed")
    assert spark.sql.call_count == 1


def test_budget_does_not_skip_cleanup():
    spark = Mock()
    budget = Budget(1)
    with pytest.raises(BudgetExpired), sandbox(spark, "test", PROFILES["smoke"], budget) as data:
        budget.end = 0
        data.sql("should never be issued")
    assert [call.args[0] for call in spark.sql.call_args_list] == [
        f"CREATE SCHEMA {data.namespace}",
        f"DROP SCHEMA {data.namespace} CASCADE",
    ]


@pytest.mark.parametrize("schema", ["  ", "catalog.schema"])
def test_invalid_schema_does_not_fall_back_to_automatic_creation(schema):
    spark = Mock()
    with (
        pytest.raises(ValueError, match="schema name"),
        sandbox(spark, "test", PROFILES["smoke"], Budget(1), schema=schema),
    ):
        pytest.fail("invalid schema")
    spark.sql.assert_not_called()


def test_existing_schema_never_adopts_or_drops_a_conflicting_snapshot():
    spark = Mock()
    tables = Mock()
    tables.list.return_value = [SimpleNamespace(name="t00000", table_id="id")]
    plan = replace(PROFILES["smoke"], tables=1)
    seed = "`main`.`team-test`.`seed_step_table_commits`"

    def sql(statement):
        if statement.startswith("SHOW TABLES"):
            objects = Mock()
            objects.where.return_value.count.return_value = 1
            return objects
        if statement.startswith(f"CREATE TABLE {seed} "):
            raise RuntimeError("seed already exists")

    spark.sql.side_effect = sql
    with (
        pytest.raises(RuntimeError, match="seed already exists"),
        sandbox(spark, "main", plan, Budget(1), schema="team-test") as data,
    ):
        data.create(tables, "suite")
        data.snapshot("step")
    statements = [call.args[0] for call in spark.sql.call_args_list]
    assert not any(s.startswith(("CREATE SCHEMA", "DROP SCHEMA")) for s in statements)
    assert not any(s.startswith("DROP") and seed in s for s in statements)
    assert f"DROP TABLE IF EXISTS {data.table('t00000')}" in statements


def test_existing_schema_rejects_a_worker_from_another_suite_before_collection():
    spark = Mock()
    spark.sql.return_value.first.return_value = SimpleNamespace(benchmark_suite_id="other")
    with pytest.raises(ValueError, match="does not belong"):
        measure(spark, None, "main", "scratch", Trial("B", 1, "STANDARD"), suite_id="current")
    spark.sql.assert_called_once_with(
        "SELECT benchmark_suite_id FROM `main`.`scratch`.`schema_tags` LIMIT 1"
    )
