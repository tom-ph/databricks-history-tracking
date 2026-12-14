from __future__ import annotations

from datetime import datetime, timezone

import pytest

from databricks_history_tracking.core.events import event_record
from databricks_history_tracking.core.runs import JobContext, track_run
from databricks_history_tracking.core.schema import (
    ALL_TABLES,
    COLLECTOR_EVENTS,
    COLLECTOR_RUNS,
    COLLECTOR_STATE,
    SCHEMA_VERSION_PROPERTY,
    TABLE_COMMITS,
)
from databricks_history_tracking.core.store import (
    Destination,
    SchemaVersionError,
    ensure_tables,
    write,
)

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

NOW = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def destination(spark, new_schema):
    destination = Destination("spark_catalog", new_schema("dest"))
    ensure_tables(spark, destination)
    return destination


def commit(table_id, version, run_id="r1"):
    return TABLE_COMMITS.record(
        table_id=table_id,
        table_catalog="main",
        table_schema="sales",
        table_name="orders",
        version=version,
        operation="WRITE",
        collected_at=NOW,
        run_id=run_id,
    )


def state(table_id, last_version, run_id):
    return COLLECTOR_STATE.record(
        table_id=table_id,
        last_version=last_version,
        last_success_at=NOW,
        table_name="orders",
        consecutive_failures=0,
        updated_at=NOW,
        run_id=run_id,
    )


def read(spark, destination, spec, *columns):
    table = spark.table(destination.table(spec).quoted)
    return sorted(tuple(row) for row in table.select(*columns).collect())


class TestEnsureTables:
    def test_creates_the_tables(self, spark, destination):
        for spec in ALL_TABLES:
            table = spark.table(destination.table(spec).quoted)
            assert tuple(table.columns) == spec.column_names

    def test_clusters_the_commits(self, spark, destination):
        name = destination.table(TABLE_COMMITS).quoted

        detail = spark.sql(f"DESCRIBE DETAIL {name}").first()

        assert detail["clusteringColumns"] == ["table_id", "timestamp"]

    def test_can_run_again(self, spark, destination):
        ensure_tables(spark, destination)

    def test_missing_history_with_checkpoint_requires_restore(self, spark, destination):
        write(spark, destination, TABLE_COMMITS, [commit("a", 0)])
        write(spark, destination, COLLECTOR_STATE, [state("a", 0, "r1")])
        history = f"{destination.schema}.{TABLE_COMMITS.name}"
        backup = f"{destination.schema}.backup"
        spark.sql(f"ALTER TABLE {history} RENAME TO {backup}")

        with pytest.raises(RuntimeError, match=r"table_commits.*collector_state"):
            ensure_tables(spark, destination)
        assert not spark.catalog.tableExists(history)
        assert read(spark, destination, COLLECTOR_STATE, "last_version") == [(0,)]

        spark.sql(f"ALTER TABLE {backup} RENAME TO {history}")
        ensure_tables(spark, destination)
        assert read(spark, destination, TABLE_COMMITS, "table_id", "version") == [("a", 0)]

    def test_can_finish_initialization_without_a_checkpoint(self, spark, new_schema):
        dest = Destination("spark_catalog", new_schema("dest"))
        spark.sql(COLLECTOR_STATE.create_statement(dest.table(COLLECTOR_STATE).quoted))
        write(spark, dest, COLLECTOR_STATE, [state("a", None, "r1")])

        ensure_tables(spark, dest)

        assert read(spark, dest, TABLE_COMMITS, "version") == []
        assert read(spark, dest, COLLECTOR_STATE, "table_id", "last_version") == [("a", None)]

    @pytest.mark.parametrize("version", ["1", "2"])
    def test_rejects_another_schema_version(self, spark, destination, version):
        name = destination.table(COLLECTOR_STATE).quoted
        spark.sql(
            f"ALTER TABLE {name} SET TBLPROPERTIES ('{SCHEMA_VERSION_PROPERTY}' = '{version}')"
        )

        with pytest.raises(SchemaVersionError, match=f"schema version '{version}'"):
            ensure_tables(spark, destination)


class TestWrite:
    def test_insert_only_keeps_existing_rows(self, spark, destination):
        write(spark, destination, TABLE_COMMITS, [commit("a", 1), commit("a", 2)])
        write(
            spark,
            destination,
            TABLE_COMMITS,
            [commit("a", 2, run_id="r2"), commit("a", 3, run_id="r2"), commit("b", 2, "r2")],
        )

        assert read(spark, destination, TABLE_COMMITS, "table_id", "version", "run_id") == [
            ("a", 1, "r1"),
            ("a", 2, "r1"),
            ("a", 3, "r2"),
            ("b", 2, "r2"),
        ]

    def test_upsert_replaces_existing_rows(self, spark, destination):
        write(spark, destination, COLLECTOR_STATE, [state("a", 1, "r1"), state("b", 5, "r1")])
        write(spark, destination, COLLECTOR_STATE, [state("a", 2, "r2")])

        assert read(spark, destination, COLLECTOR_STATE, "table_id", "last_version", "run_id") == [
            ("a", 2, "r2"),
            ("b", 5, "r1"),
        ]

    def test_failed_reads_keep_last_success_until_recovery(self, spark, destination):
        write(spark, destination, COLLECTOR_STATE, [state("a", 9, "r1")])
        [(success,)] = read(spark, destination, COLLECTOR_STATE, "last_success_at")

        def failure(table_id):
            return COLLECTOR_STATE.record(
                table_id=table_id,
                last_error="access denied",
                consecutive_failures=1,
                updated_at=NOW,
                run_id="r2",
            )

        failures = [failure("a"), failure("b")]
        write(spark, destination, COLLECTOR_STATE, failures)
        write(spark, destination, COLLECTOR_STATE, failures)
        columns = (
            "table_id",
            "table_name",
            "last_version",
            "last_success_at",
            "last_error",
            "consecutive_failures",
            "run_id",
        )
        assert read(spark, destination, COLLECTOR_STATE, *columns) == [
            ("a", "orders", 9, success, "access denied", 1, "r2"),
            ("b", None, None, None, "access denied", 1, "r2"),
        ]

        write(spark, destination, COLLECTOR_STATE, [state("a", 10, "r3")])
        assert read(spark, destination, COLLECTOR_STATE, *columns)[0] == (
            "a",
            "orders",
            10,
            success,
            None,
            0,
            "r3",
        )

    def test_invalid_tag_is_written_once_across_runs(self, spark, destination):
        for run_id in ("r1", "r2"):
            record = event_record(
                event_type="invalid_tag",
                object_type="SCHEMA",
                object_name="main.sales",
                tag_value="Full",
                detected_at=NOW,
                run_id=run_id,
            )
            write(spark, destination, COLLECTOR_EVENTS, [record])

        assert read(
            spark, destination, COLLECTOR_EVENTS, "object_type", "tag_value", "table_id", "run_id"
        ) == [("SCHEMA", "Full", None, "r1")]

    def test_run_has_one_row_from_start_to_finish(self, spark, destination):
        job = JobContext("123", "45", "67", {"CostCenter": "42"}, "policy")
        with track_run(spark, destination, run_id="r1", parallelism=8, job_context=job) as metrics:
            assert read(
                spark, destination, COLLECTOR_RUNS, "status", "finished_at", "job_tags"
            ) == [("RUNNING", None, job.job_tags)]
            metrics.record_failure(history_reads=1)

        stale_start = COLLECTOR_RUNS.record(run_id="r1", started_at=NOW, status="RUNNING")
        write(spark, destination, COLLECTOR_RUNS, [stale_start])
        [run] = spark.table(destination.table(COLLECTOR_RUNS).quoted).collect()
        assert run.status == "PARTIAL"
        assert run.finished_at >= run.started_at
        assert run.tables_checked == run.tables_failed == run.history_reads == 1
        assert run.error_message is None
        assert run.parallelism == 8
        assert run.compute_type == "serverless"
        assert (run.workspace_id, run.job_id, run.job_run_id) == ("123", "45", "67")
        assert run.job_tags == job.job_tags
        assert run.usage_policy_id == "policy"

    def test_success_and_failure_use_distinct_runs(self, spark, destination):
        with track_run(spark, destination, run_id="r1", parallelism=4):
            pass
        with (
            pytest.raises(RuntimeError, match="unavailable"),
            track_run(spark, destination, run_id="r2", parallelism=4),
        ):
            raise RuntimeError("unavailable")

        assert read(spark, destination, COLLECTOR_RUNS, "run_id", "status", "error_message") == [
            ("r1", "SUCCESS", None),
            ("r2", "FAILED", "RuntimeError: unavailable"),
        ]

    def test_nothing_to_write(self, spark, destination):
        write(spark, destination, TABLE_COMMITS, [])

        assert read(spark, destination, TABLE_COMMITS, "version") == []

    def test_leaves_no_temporary_view(self, spark, destination):
        write(spark, destination, TABLE_COMMITS, [commit("a", 1)])

        assert not [t for t in spark.catalog.listTables() if t.isTemporary]
