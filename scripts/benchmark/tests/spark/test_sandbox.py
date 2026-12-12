"""A tiny integration test with real Delta logs and a synthetic UC listing."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from scripts.benchmark.dht_bench.plan import Plan
from scripts.benchmark.dht_bench.report import Archive, summarize
from scripts.benchmark.dht_bench.runner import run_suite
from tests.spark.conftest import spark as spark_session  # noqa: F401

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark


def test_checkpoint_replay_and_original_two_request_method(spark_session, tmp_path):  # noqa: F811
    spark = spark_session
    plan = Plan(2, "ABD", (1,), ("small",), 1, 5)
    tables = Mock()
    tables.list.return_value = [
        SimpleNamespace(name=f"t{i:05}", table_id=f"id-{i}") for i in range(2)
    ]
    archive = Archive(tmp_path)
    records = run_suite(spark, tables, "spark_catalog", plan, save=archive.save)
    assert records[-1]["kind"] == "complete"
    assert not spark.catalog.databaseExists(records[1]["schema"])
    trials = {r["method"]: r for r in records if r["kind"] == "trial"}
    assert trials["A"]["requests"] == 4
    assert trials["B"]["requests"] == 2
    assert all(r["commits_collected"] == 3 and not r["error"] for r in trials.values())
    report = summarize(archive.load(records[0]["suite_id"]))
    grouped = next(r for r in report if r["method"] == "D")
    assert grouped["eligible"] == (grouped["paths"] == ["grouped"])
