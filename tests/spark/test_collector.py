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
from databricks_history_tracking.core.store import Destination

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark


def test_collect_then_recover_and_resume(spark, new_schema):
    """Run the full pipeline with local metadata, real Delta logs and a fake SDK."""
    catalog = "spark_catalog"
    source = new_schema("src")
    metadata = new_schema("metadata")
    destination = Destination(catalog, new_schema("dest"))
    names = ("orders", "customers", "missing")

    def create_metadata(name, columns, rows):
        ddl = ", ".join(f"{column} STRING" for column in columns.split())
        frame = spark.createDataFrame(rows, schema=ddl)
        frame.write.format("delta").saveAsTable(f"{catalog}.{metadata}.{name}")

    create_metadata(
        "tables",
        "table_catalog table_schema table_name data_source_format",
        [(catalog, source, name, "DELTA") for name in names],
    )
    create_metadata("catalog_tags", "catalog_name tag_name tag_value", [])
    create_metadata(
        "schema_tags",
        "catalog_name schema_name tag_name tag_value",
        [(catalog, source, "history_tracking", "full")],
    )
    create_metadata(
        "table_tags",
        "catalog_name schema_name table_name tag_name tag_value",
        [(catalog, source, "orders", "history_tracking", "Full")],
    )
    tables = Mock()
    tables.list.return_value = [SimpleNamespace(name=name, table_id=f"id-{name}") for name in names]
    for name in names[:2]:
        spark.sql(f"CREATE TABLE {catalog}.{source}.{name} (id INT) USING DELTA")
    spark.sql(f"INSERT INTO {catalog}.{source}.orders VALUES (1)")

    def run():
        return run_collector(
            spark,
            destination,
            tables=tables,
            parallelism=2,
            information_schema=(catalog, metadata),
            compute_type="local",
        )

    def rows(spec):
        return spark.table(destination.table(spec).quoted).collect()

    first = run()
    assert first.metrics.tables_collected == 2
    assert first.metrics.commits_collected == 3
    assert [name.table for name in first.failures] == ["missing"]
    states = {row.table_id: row for row in rows(COLLECTOR_STATE)}
    assert states["id-missing"].last_version is None
    assert states["id-missing"].last_error
    assert states["id-missing"].consecutive_failures == 1
    assert states["id-orders"].last_version == 1

    spark.sql(f"CREATE TABLE {catalog}.{source}.missing (id INT) USING DELTA")
    spark.sql(f"INSERT INTO {catalog}.{source}.orders VALUES (2)")
    second = run()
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
