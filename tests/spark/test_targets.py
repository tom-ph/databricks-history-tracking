from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from databricks_history_tracking.core.schema import ALL_TABLES, COLLECTOR_EVENTS
from databricks_history_tracking.core.sql import TableName
from databricks_history_tracking.core.store import Destination, ensure_tables, write
from databricks_history_tracking.unity_catalog.targets import Mode, Target, discover_targets

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

NOW = datetime(2026, 12, 11, 12, tzinfo=timezone.utc)
TAG = "history_tracking"
PIPELINE_ID = "01234567_89ab_4cde_8fab_0123456789ab"
MATERIALIZATION = f"__materialization_mat_{PIPELINE_ID}_daily_sales_1"


@pytest.fixture
def information_schema(spark, new_schema):
    """Local relations with the columns used by the Unity Catalog query."""
    namespace = ("spark_catalog", new_schema("metadata"))

    def create(name, columns, rows):
        ddl = ", ".join(f"{column} STRING" for column in columns.split())
        table = TableName(*namespace, name)
        spark.createDataFrame(rows, schema=ddl).write.format("delta").saveAsTable(table.quoted)

    create(
        "tables",
        "TABLE_CATALOG TABLE_SCHEMA TABLE_NAME DATA_SOURCE_FORMAT",
        [
            *(("main", "history", spec.name, "DELTA") for spec in ALL_TABLES),
            ("main", "history", "customer_data", "DELTA"),
            ("main", "sales", "table_commits", "DELTA"),
            ("main", "sales", "orders", "DELTA"),
            ("main", "sales", "other", "PARQUET"),
            ("main", "sales", "excluded", "DELTA"),
            ("main", "staging", "orders", "DELTA"),
            ("main", "staging", "override", "DELTA"),
            ("other", "sales", "orders", "DELTA"),
            ("other", "sales", "only_table_tag", "DELTA"),
            ("untagged", "sales", "orders", "DELTA"),
            ("lakeflow", "internal", f"event_log_{PIPELINE_ID}", "DELTA"),
            ("lakeflow", "internal", MATERIALIZATION, "DELTA"),
            ("lakeflow", "sales", "event_log_orders", "DELTA"),
            ("lakeflow", "sales", f"event_log_{PIPELINE_ID}_archive", "DELTA"),
            ("lakeflow", "sales", "__materialization_custom", "DELTA"),
            ("lakeflow", "sales", "__materialization_mat_sales_1", "DELTA"),
            ("lakeflow", "sales", "event_log_missing", "DELTA"),
            ("invalid", "raw", "a", "DELTA"),
            ("invalid", "raw", "b", "DELTA"),
        ],
    )
    create(
        "catalog_tags",
        "CATALOG_NAME TAG_NAME TAG_VALUE",
        [
            ("main", TAG, "full"),
            ("main", "unrelated", "disabled"),
            ("other", "team's key", "full"),
            ("lakeflow", "track_sales", "full"),
            ("invalid", TAG, "on"),
        ],
    )
    create(
        "schema_tags",
        "CATALOG_NAME SCHEMA_NAME TAG_NAME TAG_VALUE",
        [
            ("main", "staging", TAG, "disabled"),
            ("main", "sales", TAG, "Full"),
            ("other", "sales", "team's key", "disabled"),
            ("invalid", "raw", TAG, ""),
        ],
    )
    create(
        "table_tags",
        "CATALOG_NAME SCHEMA_NAME TABLE_NAME TAG_NAME TAG_VALUE",
        [
            ("main", "history", "table_commits", TAG, "full"),
            ("main", "sales", "orders", TAG, "aggregated"),
            ("main", "sales", "excluded", TAG, "disabled"),
            ("main", "staging", "override", TAG, "full"),
            ("other", "sales", "only_table_tag", TAG, "full"),
            ("other", "sales", "orders", "team's key", "full"),
            ("untagged", "sales", "orders", "unrelated", "full"),
            ("lakeflow", "internal", MATERIALIZATION, "track_sales", "full"),
            ("invalid", "raw", "a", TAG, None),
        ],
    )
    return namespace


def test_custom_key_replaces_default_at_all_three_levels(spark, information_schema):
    tables = Mock()
    tables.list.return_value = [SimpleNamespace(name="orders", table_id="id")]
    result = discover_targets(
        spark,
        Destination("main", "history"),
        tables=tables,
        information_schema=information_schema,
        run_id="r1",
        detected_at=NOW,
        tracking_tag_name="team's key",
    )
    assert result.targets == (Target("id", TableName("other", "sales", "orders"), Mode.FULL),)
    assert not result.events
    assert not result.failures


def test_skips_lakeflow_internals_but_tracks_similarly_named_tables(spark, information_schema):
    user_tables = {
        "event_log_orders",
        f"event_log_{PIPELINE_ID}_archive",
        "__materialization_custom",
        "__materialization_mat_sales_1",
    }
    tables = Mock()
    tables.list.return_value = [SimpleNamespace(name=name, table_id=name) for name in user_tables]
    result = discover_targets(
        spark,
        Destination("main", "history"),
        tables=tables,
        information_schema=information_schema,
        run_id="r1",
        detected_at=NOW,
        tracking_tag_name="track_sales",
    )

    assert {target.table for target in result.targets} == {
        TableName("lakeflow", "sales", name) for name in user_tables
    }
    assert set(result.failures) == {TableName("lakeflow", "sales", "event_log_missing")}
    assert not result.events
    assert [call.kwargs["schema_name"] for call in tables.list.call_args_list] == ["sales"]


def test_catalog_exclusions_override_tags_and_skip_events_and_lookups(spark, information_schema):
    tables = Mock()
    tables.list.return_value = [SimpleNamespace(name="only_table_tag", table_id="id")]
    result = discover_targets(
        spark,
        Destination("governance", "history"),
        tables=tables,
        information_schema=information_schema,
        run_id="r1",
        detected_at=NOW,
        exclude_catalogs=[" MAIN ", "main", "invalid", "oth", "team's test"],
    )
    assert result.targets == (
        Target("id", TableName("other", "sales", "only_table_tag"), Mode.FULL),
    )
    assert not result.events
    assert not result.failures
    assert [call.kwargs["catalog_name"] for call in tables.list.call_args_list] == ["other"]


def test_discovery_joins_by_full_name_and_excludes_only_own_tables(spark, information_schema):
    names = {
        ("main", "history"): ["customer_data", *(spec.name for spec in ALL_TABLES)],
        ("main", "sales"): ["table_commits", "orders", "other", "excluded"],
        ("main", "staging"): ["orders", "override"],
        ("other", "sales"): ["orders", "only_table_tag"],
    }

    def listing(*, catalog_name, schema_name, **kwargs):
        for name in names[catalog_name, schema_name]:
            yield SimpleNamespace(name=name, table_id=f"id-{catalog_name}-{schema_name}-{name}")

    tables = Mock()
    tables.list.side_effect = listing
    result = discover_targets(
        spark,
        Destination("MAIN", "History"),
        tables=tables,
        information_schema=information_schema,
        run_id="r1",
        detected_at=NOW,
    )

    assert result.failures == {}
    assert result.targets == tuple(
        Target(f"id-{c}-{s}-{t}", TableName(c, s, t), Mode.FULL)
        for c, s, t in [
            ("main", "history", "customer_data"),
            ("main", "sales", "orders"),
            ("main", "sales", "table_commits"),
            ("main", "staging", "override"),
            ("other", "sales", "only_table_tag"),
        ]
    )
    assert tables.list.call_count == len(names)
    tables.list.assert_has_calls(
        [
            call(
                catalog_name=c,
                schema_name=s,
                max_results=0,
                omit_columns=True,
                omit_properties=True,
            )
            for c, s in names
        ],
        any_order=True,
    )


def test_invalid_assignments_write_one_event_per_object(spark, new_schema, information_schema):
    destination = Destination("spark_catalog", new_schema("dest"))
    ensure_tables(spark, destination)
    tables = Mock()
    tables.list.return_value = [SimpleNamespace(name="orders", table_id="orders-id")]
    result = discover_targets(
        spark,
        destination,
        tables=tables,
        information_schema=information_schema,
        run_id="r1",
        detected_at=NOW,
    )

    write(spark, destination, COLLECTOR_EVENTS, result.events)
    rows = spark.table(destination.table(COLLECTOR_EVENTS).quoted).collect()
    assert len(rows) == 5
    assert all(row.event_type == "invalid_tag" and row.run_id == "r1" for row in rows)
    assert {(r.object_type, r.object_name, r.tag_value, r.table_id) for r in rows} == {
        ("CATALOG", "invalid", "on", None),
        ("SCHEMA", "invalid.raw", "", None),
        ("SCHEMA", "main.sales", "Full", None),
        ("TABLE", "main.sales.orders", "aggregated", "orders-id"),
        ("TABLE", "invalid.raw.a", None, None),
    }
