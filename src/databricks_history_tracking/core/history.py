"""Reading the Delta history of a table with Spark."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from datetime import datetime
from typing import TYPE_CHECKING, Any

from databricks_history_tracking.core.incremental import VersionRange, read_new_commits
from databricks_history_tracking.core.schema import HISTORY_COLUMNS, TABLE_COMMITS
from databricks_history_tracking.core.sql import TableName
from databricks_history_tracking.core.store import stored_versions

if TYPE_CHECKING:
    from pyspark.sql import Row, SparkSession

    from databricks_history_tracking.core.incremental import Fetch, TableRead
    from databricks_history_tracking.core.store import Destination


def read_table_history(
    spark: SparkSession,
    table: TableName,
    *,
    table_id: str,
    last_version: int | None,
    destination: Destination,
    initial_limit: int | None = None,
    fetch: Fetch[Row] | None = None,
) -> TableRead[Row]:
    """Read new commits and report only gaps that also exist in the destination.

    A run can stop after writing commits but before updating the state.
    If those commits have since expired, the source log alone looks incomplete.
    """
    if fetch is None:
        fetch = history_fetcher(spark, table)
    read = read_new_commits(fetch, last_version, initial_limit=initial_limit)
    gaps = []
    if last_version is None and read.commits[0].version > 0:
        # A first load can persist several batches before its first checkpoint.
        # Only the missing prefix before the earliest saved version predates tracking.
        prefix = VersionRange(0, read.commits[0].version - 1)
        saved = stored_versions(spark, destination, table_id, prefix)
        gaps.extend(gap for gap in prefix.missing_from(saved) if gap.first > 0)
    for gap in read.gaps:
        saved = stored_versions(spark, destination, table_id, gap)
        gaps.extend(gap.missing_from(saved))
    return replace(read, gaps=tuple(gaps)) if gaps or read.gaps else read


def history_windows(
    spark: SparkSession, requests: Sequence[tuple[TableName, int, int | None]]
) -> list[list[Row]]:
    """Fetch bounded histories in one SQL request on runtimes supporting subqueries.

    The numeric position keeps each table's rows separate regardless of the
    order in which Spark returns them. The extra column is ignored on write.
    """
    branches = []
    for index, (table, limit, last_version) in enumerate(requests):
        branch = (
            f"SELECT {index} AS _history_source, h.* "
            f"FROM (DESCRIBE HISTORY {table.quoted} LIMIT {int(limit)}) AS h"
        )
        if last_version is not None:
            # Keep the checkpoint to distinguish an idle table from a regression.
            branch += f" WHERE h.version >= {int(last_version)}"
        branches.append(branch)
    windows: list[list[Row]] = [[] for _ in requests]
    for row in spark.sql(" UNION ALL ".join(branches)).collect():
        windows[row["_history_source"]].append(row)
    return windows


def history_fetcher(spark: SparkSession, table: TableName) -> Fetch[Row]:
    """A ``fetch`` for ``read_new_commits`` that runs ``DESCRIBE HISTORY`` on ``table``."""
    name = table.quoted

    def fetch(limit: int | None) -> list[Row]:
        statement = f"DESCRIBE HISTORY {name}"
        if limit is not None:
            statement += f" LIMIT {int(limit)}"
        return spark.sql(statement).collect()

    return fetch


def commit_records(
    commits: Iterable[Any],
    *,
    table_id: str,
    table: TableName,
    run_id: str,
    collected_at: datetime,
) -> list[tuple[Any, ...]]:
    """Rows of ``table_commits`` for ``DESCRIBE HISTORY`` rows of one table."""
    return [
        TABLE_COMMITS.record(
            table_id=table_id,
            table_catalog=table.catalog,
            table_schema=table.schema,
            table_name=table.table,
            collected_at=collected_at,
            run_id=run_id,
            **history_values(commit),
        )
        for commit in commits
    ]


def history_values(commit: Any) -> dict[str, Any]:
    """The values of the history columns in one ``DESCRIBE HISTORY`` row.

    Values are taken by name. Fields that ``HISTORY_COLUMNS`` does not list are
    dropped, and listed fields that are missing are null, also inside the ``job``
    and ``notebook`` structs. A runtime that adds or removes a column therefore
    does not break the write.
    """
    row = _as_mapping(commit)
    values: dict[str, Any] = {}
    for column in HISTORY_COLUMNS:
        value = row.get(column.name)
        if column.fields and value is not None:
            struct = _as_mapping(value)
            value = tuple(struct.get(field) for field in column.fields)
        values[column.name] = value
    return values


def _as_mapping(value: Any) -> Mapping[str, Any]:
    if isinstance(value, Mapping):
        return value
    as_dict = getattr(value, "asDict", None)  # pyspark.sql.Row
    if as_dict is None:
        raise TypeError(f"expected a Row or a mapping, got {type(value).__name__}")
    return as_dict()
