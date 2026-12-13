from __future__ import annotations

from datetime import datetime, timezone

import pytest

from databricks_history_tracking.core.schema import (
    ALL_TABLES,
    COLLECTOR_RUNS,
    COLLECTOR_STATE,
    SCHEMA_VERSION,
    SCHEMA_VERSION_PROPERTY,
    TABLE_COMMITS,
    Column,
    TableSpec,
    WriteMode,
)
from databricks_history_tracking.core.sql import TableName, quote, string_literal


class TestSql:
    def test_quote_escapes_backticks(self):
        assert quote("my`table") == "`my``table`"

    def test_string_literal_escapes_quotes_and_backslashes(self):
        assert string_literal("it's a\\b") == "'it\\'s a\\\\b'"

    def test_table_name(self):
        name = TableName("main", "sales", "my-table")
        assert name.quoted == "`main`.`sales`.`my-table`"
        assert str(name) == "main.sales.my-table"


class TestTableSpec:
    def test_tables_have_distinct_names(self):
        names = [spec.name for spec in ALL_TABLES]
        assert len(set(names)) == len(names)

    def test_create_statement(self):
        statement = TABLE_COMMITS.create_statement("`c`.`s`.`table_commits`")

        assert statement.startswith("CREATE TABLE IF NOT EXISTS `c`.`s`.`table_commits` (")
        assert "USING DELTA" in statement
        assert "CLUSTER BY (`table_id`, `timestamp`)" in statement
        assert f"'{SCHEMA_VERSION_PROPERTY}' = '{SCHEMA_VERSION}'" in statement
        assert "`version` BIGINT NOT NULL COMMENT" in statement
        assert "`job` STRUCT<`jobId`: STRING, `jobName`: STRING" in statement
        for column in TABLE_COMMITS.column_names:
            assert quote(column) in statement

    def test_table_without_clustering(self):
        assert "CLUSTER BY" not in COLLECTOR_STATE.create_statement("t")

    def test_strict_create_requires_a_new_table(self):
        assert COLLECTOR_STATE.create_statement("t", if_not_exists=False).startswith(
            "CREATE TABLE t ("
        )

    def test_dataframe_schema_has_no_constraints(self):
        schema = TABLE_COMMITS.dataframe_schema()

        assert schema.startswith("`table_id` STRING, `table_catalog` STRING")
        assert "NOT NULL" not in schema
        assert "COMMENT" not in schema

    def test_record_is_in_column_order(self):
        now = datetime.now(timezone.utc)

        record = COLLECTOR_STATE.record(
            run_id="r1", table_id="t1", consecutive_failures=0, updated_at=now
        )

        assert len(record) == len(COLLECTOR_STATE.columns)
        assert record[COLLECTOR_STATE.column_names.index("table_id")] == "t1"
        assert record[COLLECTOR_STATE.column_names.index("run_id")] == "r1"
        assert record[COLLECTOR_STATE.column_names.index("last_version")] is None

    def test_record_rejects_unknown_columns(self):
        with pytest.raises(ValueError, match="unknown columns"):
            COLLECTOR_STATE.record(table_id="t1", colour="red")

    def test_record_rejects_missing_not_null_values(self):
        with pytest.raises(ValueError, match="NOT NULL"):
            COLLECTOR_STATE.record(table_id="t1")

    @pytest.mark.parametrize("name", ["table_catalog", "table_schema", "table_name"])
    def test_commits_require_a_complete_name_even_if_state_is_unknown(self, name):
        assert not TABLE_COMMITS.column(name).nullable
        assert COLLECTOR_STATE.column(name).nullable
        assert f"`{name}` STRING NOT NULL" in TABLE_COMMITS.create_statement("t")

    def test_run_requires_status(self):
        assert COLLECTOR_RUNS.write_mode is WriteMode.UPSERT
        with pytest.raises(ValueError, match="status"):
            COLLECTOR_RUNS.record(run_id="r1", started_at=datetime.now(timezone.utc))

    @pytest.mark.parametrize(
        ("key", "cluster_by", "message"),
        [
            (("missing",), (), "unknown column"),
            (("a",), ("missing",), "unknown column"),
            (("b",), (), "must be NOT NULL"),
        ],
    )
    def test_rejects_invalid_definitions(self, key, cluster_by, message):
        columns = (Column("a", "STRING", "a", nullable=False), Column("b", "STRING", "b"))
        with pytest.raises(ValueError, match=message):
            TableSpec("t", "t", columns, key, WriteMode.UPSERT, cluster_by)
