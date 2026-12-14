"""A tiny integration test with real Delta logs and a synthetic UC listing."""

from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest

from scripts.benchmark.dht_bench.plan import Plan
from scripts.benchmark.dht_bench.report import Archive, billing, summarize
from scripts.benchmark.dht_bench.runner import run_suite
from tests.spark.conftest import spark as spark_session  # noqa: F401

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark


def test_retracted_interval_does_not_complete_billing(spark_session):  # noqa: F811
    class LocalBilling:
        def sql(self, query):
            source = """
                SELECT '123' AS workspace_id, 'JOBS' AS billing_origin_product,
                       'DBU' AS usage_unit, DATE '2026-12-13' AS usage_date,
                       named_struct('job_run_id', id) AS usage_metadata,
                       timestamp_millis(lo) AS usage_start_time,
                       timestamp_millis(hi) AS usage_end_time, quantity AS usage_quantity
                FROM VALUES ('1', 1000, 2000, 2), ('1', 2000, 3000, 4),
                            ('1', 2000, 3000, -4), ('2', 1000, 3000, 7)
                AS usage(id, lo, hi, quantity)
            """
            return spark_session.sql(query.replace("system.billing.usage", f"({source})"))

    records = [
        dict(
            job_run_id=1,
            workspace_id=123,
            started_at="2026-12-13T10:00:00+00:00",
            job_start_ms=1000,
            job_end_ms=3000,
        )
    ]
    usage = billing(LocalBilling(), records, 123)
    assert set(usage) == {1}
    assert usage[1].dbus == 2 and not usage[1].complete


def test_checkpoint_replay_and_original_two_request_method(spark_session, tmp_path):  # noqa: F811
    spark = spark_session
    plan = Plan(2, "ABD", (1,), ("small",), 1, 5)
    tables = Mock()
    tables.list.return_value = [
        SimpleNamespace(name=f"t{i:05}", table_id=f"id-{i}") for i in range(2)
    ]
    archive = Archive(tmp_path)
    coordinator = {"workspace_id": 1, "job_id": 2, "job_run_id": 3}
    records = run_suite(
        spark, tables, "spark_catalog", plan, save=archive.save, coordinator=coordinator
    )
    assert records[-1]["kind"] == "complete"
    assert not spark.catalog.databaseExists(records[1]["schema"])
    trials = {r["method"]: r for r in records if r["kind"] == "trial"}
    assert trials["A"]["requests"] == 4
    assert trials["B"]["requests"] == 2
    assert all(r["commits_collected"] == 3 and not r["error"] for r in trials.values())
    saved = archive.load(records[0]["suite_id"])
    assert saved[0]["coordinator"] == coordinator
    report = summarize(saved)
    grouped = next(r for r in report if r["method"] == "D")
    assert grouped["eligible"] == (grouped["paths"] == ["grouped"])


def test_existing_schema_preserves_other_objects_and_can_reuse_snapshots(spark_session):  # noqa: F811
    spark = spark_session
    schema = f"manual_{uuid4().hex}"
    spark.sql(f"CREATE SCHEMA {schema}")
    spark.sql(f"CREATE TABLE {schema}.keep USING DELTA AS SELECT 42 AS id")
    tables = Mock()
    tables.list.return_value = [SimpleNamespace(name="t00000", table_id="id-0")]
    plan = Plan(1, "B", (1,), ("small", "idle"), 1, 5)
    records = run_suite(spark, tables, "spark_catalog", plan, schema=schema)

    assert records[-1]["kind"] == "complete"
    assert records[1]["schema"] == schema and not records[1]["temporary_schema"]
    assert [row.tableName for row in spark.sql(f"SHOW TABLES IN {schema}").collect()] == ["keep"]
    assert spark.table(f"{schema}.keep").first().id == 42


def test_existing_collector_table_is_never_reused_or_dropped(spark_session):  # noqa: F811
    spark = spark_session
    schema = f"collision_{uuid4().hex}"
    spark.sql(f"CREATE SCHEMA {schema}")
    spark.sql(f"CREATE TABLE {schema}.collector_state USING DELTA AS SELECT 42 AS id")
    plan = Plan(1, "B", (1,), ("idle",), 1, 5)
    with pytest.raises(Exception, match="TABLE_OR_VIEW_ALREADY_EXISTS"):
        run_suite(spark, Mock(), "spark_catalog", plan, schema=schema)
    assert [row.tableName for row in spark.sql(f"SHOW TABLES IN {schema}").collect()] == [
        "collector_state"
    ]
    assert spark.table(f"{schema}.collector_state").first().id == 42
