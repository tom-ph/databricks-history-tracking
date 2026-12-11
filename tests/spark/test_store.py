from __future__ import annotations

from datetime import datetime, timezone

import pytest

from databricks_history_tracking.core.schema import (
    ALL_TABLES,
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
        table_id=table_id, version=version, operation="WRITE", collected_at=NOW, run_id=run_id
    )


def state(table_id, last_version, run_id):
    return COLLECTOR_STATE.record(
        table_id=table_id,
        last_version=last_version,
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

    def test_rejects_another_schema_version(self, spark, destination):
        name = destination.table(COLLECTOR_STATE).quoted
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('{SCHEMA_VERSION_PROPERTY}' = '2')")

        with pytest.raises(SchemaVersionError, match="schema version '2'"):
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

    def test_append(self, spark, destination):
        run = COLLECTOR_RUNS.record(run_id="r1", started_at=NOW, tables_checked=3)

        write(spark, destination, COLLECTOR_RUNS, [run])
        write(spark, destination, COLLECTOR_RUNS, [run])

        assert read(spark, destination, COLLECTOR_RUNS, "run_id") == [("r1",), ("r1",)]

    def test_nothing_to_write(self, spark, destination):
        write(spark, destination, TABLE_COMMITS, [])

        assert read(spark, destination, TABLE_COMMITS, "version") == []

    def test_leaves_no_temporary_view(self, spark, destination):
        write(spark, destination, TABLE_COMMITS, [commit("a", 1)])

        assert not [t for t in spark.catalog.listTables() if t.isTemporary]
