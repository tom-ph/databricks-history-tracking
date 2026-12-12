from collections import Counter
from dataclasses import replace
from unittest.mock import Mock

import pytest

from scripts.benchmark.dht_bench.fixtures import sandbox
from scripts.benchmark.dht_bench.plan import PROFILES, Budget, BudgetExpired, changes
from scripts.benchmark.dht_bench.selection import Shadow


def test_profiles_and_rotating_order():
    assert [p.tables for p in PROFILES.values()] == [100, 1000, 10000]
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
