from __future__ import annotations

import os
from datetime import datetime, timezone
from urllib.parse import urlparse

import pytest

from databricks_history_tracking.core.history import (
    commit_records,
    history_fetcher,
    history_windows,
    read_table_history,
)
from databricks_history_tracking.core.incremental import Status, VersionRange, read_new_commits
from databricks_history_tracking.core.schema import TABLE_COMMITS
from databricks_history_tracking.core.sql import TableName
from databricks_history_tracking.core.store import Destination, ensure_tables, write

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

NOW = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def source(spark, new_schema):
    """A Delta table at version 0."""
    table = TableName("spark_catalog", new_schema("src"), "orders")
    spark.sql(f"CREATE TABLE {table.quoted} (id INT, v STRING) USING DELTA")
    return table


def insert(spark, table, count):
    """Make ``count`` commits."""
    for i in range(count):
        spark.sql(f"INSERT INTO {table.quoted} VALUES ({i}, 'x')")


def versions(rows):
    return [row.version for row in rows]


def test_fetch_returns_the_newest_commits_first(spark, source):
    insert(spark, source, 3)
    fetch = history_fetcher(spark, source)

    assert versions(fetch(None)) == [3, 2, 1, 0]
    assert versions(fetch(2)) == [3, 2]


def test_grouped_query_filters_and_separates_windows_in_spark(spark):
    # Local Delta only accepts DESCRIBE HISTORY as a standalone command.
    # Substitute a relation for that command, keeping the generated Spark SQL.
    tables = [TableName("main", "sales", f"t{i}") for i in range(4)]

    class HistoryRelations:
        def sql(self, statement):
            for table in tables:
                statement = statement.replace(
                    f"DESCRIBE HISTORY {table.quoted}",
                    "SELECT id AS version FROM range(8) ORDER BY id DESC",
                )
            return spark.sql(statement)

    windows = history_windows(
        HistoryRelations(),
        [(tables[0], 4, 7), (tables[1], 4, 5), (tables[2], 4, 9), (tables[3], 6, None)],
    )
    assert [sorted(versions(window)) for window in windows] == [
        [7],
        [5, 6, 7],
        [],
        [2, 3, 4, 5, 6, 7],
    ]


def test_incremental_read_without_gaps_needs_no_destination_lookup(spark, source):
    # This schema has no table_commits. A destination read would fail.
    destination = Destination(source.catalog, source.schema)

    def read(last_version):
        return read_table_history(
            spark, source, table_id="t1", last_version=last_version, destination=destination
        )

    insert(spark, source, 1)

    first = read(None)
    insert(spark, source, 3)
    second = read(first.last_version)
    third = read(second.last_version)

    assert versions(first.commits) == [0, 1]
    assert second.status is Status.COLLECTED
    assert versions(second.commits) == [2, 3, 4]
    assert second.gaps == ()
    assert third.status is Status.UP_TO_DATE


@pytest.fixture
def checkpointed_source(spark, source):
    spark.sql(f"ALTER TABLE {source.quoted} SET TBLPROPERTIES ('delta.checkpointInterval' = '2')")
    insert(spark, source, 5)  # Versions 2 to 6, with checkpoints at 2, 4 and 6.
    return source


def expire_through_version_two(spark, source):
    log = os.path.join(location(spark, source), "_delta_log")
    assert any(f.startswith(f"{6:020d}.checkpoint") for f in os.listdir(log))

    # What log cleanup does: delete the commits older than a checkpoint.
    for name in os.listdir(log):
        version = name.split(".")[0]
        if version.isdigit() and int(version) <= 2 and name.endswith((".json", ".crc")):
            os.remove(os.path.join(log, name))


def test_expired_log_is_a_gap(spark, checkpointed_source):
    expire_through_version_two(spark, checkpointed_source)
    read = read_new_commits(history_fetcher(spark, checkpointed_source), last_version=0)

    assert read.gaps == (VersionRange(1, 2),)
    assert versions(read.commits) == [3, 4, 5, 6]


@pytest.mark.parametrize(
    ("last_version", "saved_count", "expected_gaps"),
    [
        (0, 6, ()),
        (0, 1, (VersionRange(2, 2),)),
        (0, 0, (VersionRange(1, 2),)),
        (None, 0, ()),  # No prior tracking of this ID.
        (None, 2, (VersionRange(2, 2),)),
        (None, 4, ()),  # Retry overlaps the retained log.
    ],
)
def test_retry_after_log_cleanup(
    spark, checkpointed_source, new_schema, last_version, saved_count, expected_gaps
):
    source = checkpointed_source
    destination = Destination("spark_catalog", new_schema("dest"))
    ensure_tables(spark, destination)

    def read():
        return read_table_history(
            spark, source, table_id="t1", last_version=last_version, destination=destination
        )

    def records(commits, table_id):
        return commit_records(
            commits, table_id=table_id, table=source, run_id="r1", collected_at=NOW
        )

    first = read()
    # A previous table with the same name must not hide a gap for t1.
    saved = records(first.commits, "old-id") + records(first.commits[:saved_count], "t1")
    write(spark, destination, TABLE_COMMITS, saved)

    # The job stopped before updating collector_state. The source log then expired.
    expire_through_version_two(spark, source)
    insert(spark, source, 1)
    retry = read()

    assert retry.gaps == expected_gaps
    assert versions(retry.commits) == [3, 4, 5, 6, 7]
    assert retry.last_version == 7
    assert retry.reads == (1 if last_version is None else 2)


def test_commits_are_written_once(spark, source, new_schema):
    destination = Destination("spark_catalog", new_schema("dest"))
    ensure_tables(spark, destination)
    fetch = history_fetcher(spark, source)

    def collect(last_version, run_id):
        read = read_table_history(
            spark, source, table_id="t1", last_version=last_version, destination=destination
        )
        records = commit_records(
            read.commits, table_id="t1", table=source, run_id=run_id, collected_at=NOW
        )
        write(spark, destination, TABLE_COMMITS, records)
        return read, records

    insert(spark, source, 2)
    first, first_records = collect(None, "r1")
    insert(spark, source, 2)
    collect(first.last_version, "r2")
    # A run that stopped before saving its state is repeated.
    write(spark, destination, TABLE_COMMITS, first_records)

    stored = spark.table(destination.table(TABLE_COMMITS).quoted)
    rows = sorted(stored.collect(), key=lambda row: row.version)
    assert [(row.version, row.run_id) for row in rows] == [
        (0, "r1"),
        (1, "r1"),
        (2, "r1"),
        (3, "r2"),
        (4, "r2"),
    ]
    history = {row.version: row for row in fetch(None)}
    for row in rows:
        assert row.operation == history[row.version].operation
        assert row.timestamp == history[row.version].timestamp
        assert row.operationMetrics == history[row.version].operationMetrics
    assert rows[1].operationMetrics["numOutputRows"] == "1"
    assert (rows[1].table_catalog, rows[1].table_schema, rows[1].table_name) == (
        source.catalog,
        source.schema,
        source.table,
    )


def location(spark, table):
    detail = spark.sql(f"DESCRIBE DETAIL {table.quoted}").first()
    return urlparse(detail["location"]).path
