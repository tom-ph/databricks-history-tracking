from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from databricks_history_tracking.collector import run_collector
from databricks_history_tracking.core.schema import (
    COLLECTOR_EVENTS,
    COLLECTOR_RUNS,
    COLLECTOR_STATE,
    TABLE_COMMITS,
)
from databricks_history_tracking.core.sql import TableName
from databricks_history_tracking.core.store import Destination
from tests.spark.delta_log import expire_through_version_two
from tests.workspace.check import check_recovery

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark


@pytest.fixture
def local_collector(spark, new_schema):
    """Run the collector against Delta with a local snapshot of UC metadata per run."""
    catalog = "spark_catalog"
    source = new_schema("src")
    metadata = new_schema("metadata")
    destination = Destination(catalog, new_schema("dest"))

    def set_metadata(name, columns, rows):
        ddl = ", ".join(f"{column} STRING" for column in columns.split())
        frame = spark.createDataFrame(rows, schema=ddl)
        frame.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.{metadata}.{name}")

    set_metadata("catalog_tags", "catalog_name tag_name tag_value", [])
    set_metadata(
        "schema_tags",
        "catalog_name schema_name tag_name tag_value",
        [(catalog, source, "history_tracking", "full")],
    )

    def run(ids, *, tags=None, write_batch_size=10_000, history_batch_size=16, exclude_catalogs=()):
        set_metadata(
            "tables",
            "table_catalog table_schema table_name data_source_format",
            [(catalog, source, name, "DELTA") for name in ids],
        )
        set_metadata(
            "table_tags",
            "catalog_name schema_name table_name tag_name tag_value",
            [
                (catalog, source, name, "history_tracking", value)
                for name, value in (tags or {}).items()
            ],
        )
        tables = Mock()
        tables.list.side_effect = lambda **kwargs: [
            SimpleNamespace(name=name, table_id=table_id) for name, table_id in ids.items()
        ]
        return run_collector(
            spark,
            destination,
            tables=tables,
            parallelism=2,
            history_batch_size=history_batch_size,
            exclude_catalogs=exclude_catalogs,
            write_batch_size=write_batch_size,
            information_schema=(catalog, metadata),
            compute_type="local",
        )

    def rows(spec):
        return spark.table(destination.table(spec).quoted).collect()

    return source, run, rows


def test_excluding_a_catalog_preserves_checkpoints_until_collection_resumes(spark, local_collector):
    source, run, rows = local_collector
    spark.sql(f"CREATE TABLE {source}.orders (id INT) USING DELTA")
    ids = {"orders": "orders-id"}
    first = run(ids)
    [checkpoint] = rows(COLLECTOR_STATE)
    spark.sql(f"INSERT INTO {source}.orders VALUES (1)")

    skipped = run(ids, tags={"orders": "full"}, exclude_catalogs=["SPARK_CATALOG"])
    assert not skipped.failures
    assert skipped.metrics.tables_checked == skipped.metrics.history_reads == 0
    assert rows(COLLECTOR_STATE) == [checkpoint]
    assert [(r.version, r.run_id) for r in rows(TABLE_COMMITS)] == [(0, first.run_id)]
    assert not rows(COLLECTOR_EVENTS)

    resumed = run(ids, exclude_catalogs=[])
    assert resumed.metrics.commits_collected == 1
    assert sorted((r.version, r.run_id) for r in rows(TABLE_COMMITS)) == [
        (0, first.run_id),
        (1, resumed.run_id),
    ]
    assert [r.last_version for r in rows(COLLECTOR_STATE)] == [1]


def test_log_expiry_concurrent_write_and_recovery(spark, local_collector):
    source, run, rows = local_collector
    orders = TableName("spark_catalog", source, "orders")
    customers = TableName("spark_catalog", source, "customers")
    for table in (orders, customers):
        spark.sql(f"CREATE TABLE {table.quoted} (id INT) USING DELTA")
    ids = {"orders": "orders-id", "customers": "customers-id"}
    assert not run(ids).failures
    spark.sql(
        f"ALTER TABLE {customers.quoted} SET TBLPROPERTIES ('delta.checkpointInterval' = '2')"
    )
    for _ in range(5):
        spark.sql(f"INSERT INTO {customers.quoted} VALUES (1)")
    expire_through_version_two(spark, customers)

    summary = check_recovery(
        spark,
        orders,
        customers,
        lambda: run(ids, history_batch_size=1),
        rows,
        simulate_expiry=False,
    )
    assert summary == {
        "gap": [1, 2],
        "interleaved_commits": 6,
        "failed_read": "PARTIAL",
        "recovered_commits": 2,
    }


def test_collect_then_recover_and_resume(spark, local_collector):
    source, run, rows = local_collector
    ids = {name: f"id-{name}" for name in ("orders", "customers", "missing")}
    for name in ("orders", "customers"):
        spark.sql(f"CREATE TABLE {source}.{name} (id INT) USING DELTA")
    spark.sql(f"INSERT INTO {source}.orders VALUES (1)")

    first = run(ids, tags={"orders": "Full"})
    assert first.metrics.tables_collected == 2
    assert first.metrics.commits_collected == 3
    assert [name.table for name in first.failures] == ["missing"]
    states = {row.table_id: row for row in rows(COLLECTOR_STATE)}
    assert states["id-missing"].last_version is None
    assert states["id-missing"].last_error
    assert states["id-missing"].consecutive_failures == 1
    assert states["id-orders"].last_version == 1

    spark.sql(f"CREATE TABLE {source}.missing (id INT) USING DELTA")
    spark.sql(f"INSERT INTO {source}.orders VALUES (2)")
    second = run(ids, tags={"orders": "Full"})
    assert second.failures == {}
    assert second.metrics.tables_checked == 3
    assert second.metrics.tables_up_to_date == 1
    assert second.metrics.commits_collected == 2
    assert sorted((r.table_id, r.version, r.run_id) for r in rows(TABLE_COMMITS)) == [
        ("id-customers", 0, first.run_id),
        ("id-missing", 0, second.run_id),
        ("id-orders", 0, first.run_id),
        ("id-orders", 1, first.run_id),
        ("id-orders", 2, second.run_id),
    ]
    states = {row.table_id: row for row in rows(COLLECTOR_STATE)}
    assert states["id-missing"].last_version == 0
    assert states["id-missing"].last_error is None
    assert states["id-missing"].consecutive_failures == 0
    assert states["id-orders"].last_version == 2
    assert states["id-customers"].run_id == second.run_id
    [event] = rows(COLLECTOR_EVENTS)
    assert (event.event_type, event.tag_value, event.run_id) == (
        "invalid_tag",
        "Full",
        first.run_id,
    )
    runs = {row.run_id: row for row in rows(COLLECTOR_RUNS)}
    assert runs[first.run_id].status == "PARTIAL"
    assert runs[second.run_id].status == "SUCCESS"
    assert runs[second.run_id].history_reads == second.metrics.history_reads


def test_invalid_table_tag_is_reported_once_after_id_recovery(spark, local_collector):
    source, run, rows = local_collector
    spark.sql(f"CREATE TABLE {source}.orders (id INT) USING DELTA")
    tags = {"orders": "Full"}
    failed = run({"orders": None}, tags=tags)
    recovered = run({"orders": "orders-id"}, tags=tags)

    assert failed.metrics.tables_failed == 1
    assert recovered.metrics.tables_collected == 1
    [event] = rows(COLLECTOR_EVENTS)
    assert (event.event_type, event.tag_value, event.table_id) == (
        "invalid_tag",
        "Full",
        "orders-id",
    )


def test_rename_preserves_history_and_recreation_starts_a_new_identity(spark, local_collector):
    source, run, rows = local_collector

    def table_id(name):
        # Use the Delta log's ID as a stand-in for the SDK's stable Unity Catalog ID.
        return spark.sql(f"DESCRIBE DETAIL {source}.{name}").first().id

    spark.sql(f"CREATE TABLE {source}.orders (id INT) USING DELTA")
    original = table_id("orders")
    first = run({"orders": original})

    spark.sql(f"ALTER TABLE {source}.orders RENAME TO {source}.sales")
    spark.sql(f"INSERT INTO {source}.sales VALUES (1)")
    assert table_id("sales") == original
    renamed = run({"sales": original})

    spark.sql(f"DROP TABLE {source}.sales")
    spark.sql(f"CREATE TABLE {source}.sales (id INT) USING DELTA")
    replacement = table_id("sales")
    assert replacement != original
    recreated = run({"sales": replacement})

    assert sorted((r.table_name, r.version, r.table_id, r.run_id) for r in rows(TABLE_COMMITS)) == [
        ("orders", 0, original, first.run_id),
        ("sales", 0, replacement, recreated.run_id),
        ("sales", 1, original, renamed.run_id),
    ]
    assert sorted(
        (r.last_version, r.table_id, r.table_name, r.run_id) for r in rows(COLLECTOR_STATE)
    ) == [
        (0, replacement, "sales", recreated.run_id),
        (1, original, "sales", renamed.run_id),
    ]
    assert not rows(COLLECTOR_EVENTS)


def test_reused_name_during_collection_cannot_mix_histories(spark, local_collector, monkeypatch):
    source, run, rows = local_collector
    orders = TableName("spark_catalog", source, "orders")
    spark.sql(f"CREATE TABLE {orders.quoted} (id INT) USING DELTA")
    ids = {"orders": "original"}
    run(ids)
    [before] = rows(COLLECTOR_STATE)

    sql = spark.sql

    def reuse_name(statement, *args, **kwargs):
        if f"DESCRIBE HISTORY {orders.quoted}" in statement and "sales" not in ids:
            sql(f"ALTER TABLE {orders.quoted} RENAME TO {source}.sales")
            sql(f"CREATE TABLE {orders.quoted} (id INT) USING DELTA")
            sql(f"INSERT INTO {orders.quoted} VALUES (1)")
            ids.update(sales="original", orders="replacement")
        return sql(statement, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(spark, "sql", reuse_name)
        partial = run(ids, write_batch_size=1)

    assert set(partial.failures) == {orders}
    assert next(r.status for r in rows(COLLECTOR_RUNS) if r.run_id == partial.run_id) == "PARTIAL"
    [failed] = rows(COLLECTOR_STATE)
    assert failed.last_version == 0 and failed.last_success_at == before.last_success_at
    assert failed.last_error and failed.consecutive_failures == 1
    assert [(r.table_id, r.version) for r in rows(TABLE_COMMITS)] == [("original", 0)]

    spark.sql(f"ALTER TABLE {source}.sales ADD COLUMNS (extra INT)")
    recovered = run(ids)
    assert not recovered.failures
    assert sorted((r.table_id, r.version, r.operation) for r in rows(TABLE_COMMITS)) == [
        ("original", 0, "CREATE TABLE"),
        ("original", 1, "ADD COLUMNS"),
        ("replacement", 0, "CREATE TABLE"),
        ("replacement", 1, "WRITE"),
    ]
    assert not rows(COLLECTOR_EVENTS)


def test_disabled_and_unreadable_tables_catch_up_after_recovery(
    spark, local_collector, monkeypatch
):
    source, run, rows = local_collector
    ids = {name: f"id-{name}" for name in ("healthy", "paused", "restricted")}
    for name in ids:
        spark.sql(f"CREATE TABLE {source}.{name} (id INT) USING DELTA")
    first = run(ids)
    initial = {r.table_name: r for r in rows(COLLECTOR_STATE)}

    for name in ids:
        spark.sql(f"INSERT INTO {source}.{name} VALUES (1)")

    # Keep the table visible to discovery but deny history reads, including grouped SQL.
    restricted = TableName("spark_catalog", source, "restricted")
    sql = spark.sql

    def deny_history(statement, *args, **kwargs):
        if f"DESCRIBE HISTORY {restricted.quoted}" in statement:
            raise PermissionError("history access denied")
        return sql(statement, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(spark, "sql", deny_history)
        partial = run(ids, tags={"paused": "disabled"})

    assert set(partial.failures) == {restricted}
    states = {r.table_name: r for r in rows(COLLECTOR_STATE)}
    assert states["paused"] == initial["paused"]
    failed = states["restricted"]
    assert failed.last_version == 0
    assert failed.last_success_at == initial["restricted"].last_success_at
    assert failed.consecutive_failures == 1 and "access denied" in failed.last_error

    for name in ("restricted", "paused"):
        spark.sql(f"INSERT INTO {source}.{name} VALUES (2)")
    recovered = run(ids)

    runs = {r.run_id: r for r in rows(COLLECTOR_RUNS)}
    assert runs[first.run_id].status == "SUCCESS"
    assert runs[partial.run_id].status == "PARTIAL"
    assert runs[partial.run_id].tables_checked == 2
    assert runs[partial.run_id].tables_failed == 1
    assert runs[recovered.run_id].status == "SUCCESS"
    assert runs[recovered.run_id].commits_collected == 4
    assert sorted((r.table_name, r.version, r.run_id) for r in rows(TABLE_COMMITS)) == [
        ("healthy", 0, first.run_id),
        ("healthy", 1, partial.run_id),
        ("paused", 0, first.run_id),
        ("paused", 1, recovered.run_id),
        ("paused", 2, recovered.run_id),
        ("restricted", 0, first.run_id),
        ("restricted", 1, recovered.run_id),
        ("restricted", 2, recovered.run_id),
    ]
    final = rows(COLLECTOR_STATE)
    assert {r.table_name: r.last_version for r in final} == {
        "healthy": 1,
        "paused": 2,
        "restricted": 2,
    }
    assert all(r.last_error is None and r.consecutive_failures == 0 for r in final)
    assert not rows(COLLECTOR_EVENTS)
