"""Destination tables: columns, keys and how each table is written.

These tables are the project's data contract. Their DDL is generated from the
definitions in this module, so column order, types and comments live in one place.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from enum import Enum
from typing import Any

from databricks_history_tracking.core.sql import quote, string_literal

SCHEMA_VERSION = 3
"""Version of the destination tables. Each table stores it in a table property."""

SCHEMA_VERSION_PROPERTY = "history_tracking.schema_version"


class WriteMode(str, Enum):
    """How rows are written to a table."""

    INSERT_ONLY = "insert_only"
    """MERGE on the key: rows whose key exists are skipped, so writes are idempotent."""

    UPSERT = "upsert"
    """MERGE on the key, updating existing rows according to the table's rules."""

    APPEND = "append"
    """Plain append."""


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    comment: str
    nullable: bool = True
    fields: tuple[str, ...] = ()
    """For a struct of strings, the names of its fields, in order."""

    @classmethod
    def string_struct(
        cls, name: str, fields: Sequence[str], comment: str, *, nullable: bool = True
    ) -> Column:
        type_ = "STRUCT<" + ", ".join(f"{quote(field)}: STRING" for field in fields) + ">"
        return cls(name, type_, comment, nullable, tuple(fields))

    def ddl(self) -> str:
        not_null = "" if self.nullable else " NOT NULL"
        return f"{quote(self.name)} {self.type}{not_null} COMMENT {string_literal(self.comment)}"


@dataclass(frozen=True)
class TableSpec:
    name: str
    comment: str
    columns: tuple[Column, ...]
    key: tuple[str, ...]
    write_mode: WriteMode
    cluster_by: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        names = self.column_names
        if len(set(names)) != len(names):
            raise ValueError(f"{self.name}: duplicate column names")
        for column in (*self.key, *self.cluster_by):
            if column not in names:
                raise ValueError(f"{self.name}: unknown column {column!r}")
        for column in self.key:
            if self.column(column).nullable:
                raise ValueError(f"{self.name}: key column {column!r} must be NOT NULL")

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(column.name for column in self.columns)

    def column(self, name: str) -> Column:
        for column in self.columns:
            if column.name == name:
                return column
        raise KeyError(name)

    def create_statement(self, qualified_name: str, *, if_not_exists: bool = True) -> str:
        """Build the DDL. Set if_not_exists=False to fail on a name collision."""
        clause = " IF NOT EXISTS" if if_not_exists else ""
        columns = ",\n  ".join(column.ddl() for column in self.columns)
        clauses = [
            f"CREATE TABLE{clause} {qualified_name} (\n  {columns}\n)",
            "USING DELTA",
        ]
        if self.cluster_by:
            clauses.append(f"CLUSTER BY ({', '.join(quote(c) for c in self.cluster_by)})")
        clauses.append(f"COMMENT {string_literal(self.comment)}")
        clauses.append(
            f"TBLPROPERTIES ({string_literal(SCHEMA_VERSION_PROPERTY)}"
            f" = {string_literal(str(SCHEMA_VERSION))})"
        )
        return "\n".join(clauses)

    def dataframe_schema(self) -> str:
        """DDL schema of a DataFrame holding rows of this table.

        Every column is nullable: the table's own NOT NULL constraints are checked
        when the rows are written.
        """
        return ", ".join(f"{quote(column.name)} {column.type}" for column in self.columns)

    def record(self, **values: Any) -> tuple[Any, ...]:
        """One row of this table, as a tuple in column order.

        Missing columns are null. Raises ``ValueError`` for an unknown column, or
        for a NOT NULL column without a value.
        """
        unknown = values.keys() - set(self.column_names)
        if unknown:
            raise ValueError(f"{self.name}: unknown columns {sorted(unknown)}")
        missing = [c.name for c in self.columns if not c.nullable and values.get(c.name) is None]
        if missing:
            raise ValueError(f"{self.name}: no value for NOT NULL columns {missing}")
        return tuple(values.get(column.name) for column in self.columns)


TABLE_IDENTIFIER_COLUMNS = (
    Column(
        "table_id",
        "STRING",
        "Unity Catalog ID of the table. It does not change when the table is renamed.",
        nullable=False,
    ),
    Column("table_catalog", "STRING", "Catalog of the table at collection time."),
    Column("table_schema", "STRING", "Schema of the table at collection time."),
    Column("table_name", "STRING", "Name of the table at collection time."),
)

JOB_FIELDS = ("jobId", "jobName", "jobRunId", "runId", "jobOwnerId", "triggerType")
NOTEBOOK_FIELDS = ("notebookId",)

HISTORY_COLUMNS = (
    Column("version", "BIGINT", "Table version created by the commit.", nullable=False),
    Column("timestamp", "TIMESTAMP", "When the commit was made."),
    Column("userId", "STRING", "ID of the user who made the commit."),
    Column("userName", "STRING", "Name of the user who made the commit."),
    Column("operation", "STRING", "Operation, for example WRITE, MERGE or DELETE."),
    Column(
        "operationParameters",
        "MAP<STRING, STRING>",
        "Parameters of the operation, such as the predicate of a DELETE.",
    ),
    Column.string_struct("job", JOB_FIELDS, "Job that made the commit, if any."),
    Column.string_struct("notebook", NOTEBOOK_FIELDS, "Notebook that made the commit, if any."),
    Column("clusterId", "STRING", "Cluster that made the commit, if any."),
    Column("readVersion", "BIGINT", "Table version read by the operation."),
    Column("isolationLevel", "STRING", "Isolation level of the commit."),
    Column(
        "isBlindAppend",
        "BOOLEAN",
        "Whether the commit appended data without reading the table.",
    ),
    Column(
        "operationMetrics",
        "MAP<STRING, STRING>",
        "Metrics of the operation, such as rows and files written.",
    ),
    Column("userMetadata", "STRING", "User-defined metadata of the commit."),
    Column("engineInfo", "STRING", "Engine that made the commit, with its version."),
)
"""The columns of ``DESCRIBE HISTORY``, with their names and types."""

TABLE_COMMITS = TableSpec(
    name="table_commits",
    comment="Delta history of the tracked tables: one row per commit.",
    columns=(
        *(replace(column, nullable=False) for column in TABLE_IDENTIFIER_COLUMNS),
        *HISTORY_COLUMNS,
        Column("collected_at", "TIMESTAMP", "When the collector read the commit.", nullable=False),
        Column("run_id", "STRING", "Collector run that read the commit.", nullable=False),
    ),
    key=("table_id", "version"),
    write_mode=WriteMode.INSERT_ONLY,
    cluster_by=("table_id", "timestamp"),
)

COLLECTOR_STATE = TableSpec(
    name="collector_state",
    comment="Collection state of each tracked table: one row per table.",
    columns=(
        *TABLE_IDENTIFIER_COLUMNS,
        Column(
            "last_version",
            "BIGINT",
            "Newest version collected. Null until the first successful read.",
        ),
        Column("last_success_at", "TIMESTAMP", "When the table was last read successfully."),
        Column("last_error", "STRING", "Error of the last read, if it failed."),
        Column(
            "consecutive_failures",
            "INT",
            "Failed reads since the last successful one.",
            nullable=False,
        ),
        Column("updated_at", "TIMESTAMP", "When this row was last written.", nullable=False),
        Column("run_id", "STRING", "Collector run that last wrote this row.", nullable=False),
    ),
    key=("table_id",),
    write_mode=WriteMode.UPSERT,
)

COLLECTOR_EVENTS = TableSpec(
    name="collector_events",
    comment="Events that need attention, such as gaps in the collected history.",
    columns=(
        Column(
            "event_id",
            "STRING",
            "Derived from the content of the event, so the same event is recorded once.",
            nullable=False,
        ),
        Column(
            "event_type",
            "STRING",
            "Type of event: gap, version_regression or invalid_tag.",
            nullable=False,
        ),
        Column("table_id", "STRING", "Table concerned, if the event concerns a table."),
        Column("object_type", "STRING", "CATALOG, SCHEMA or TABLE.", nullable=False),
        Column("object_name", "STRING", "Full name of the catalog, schema or table concerned."),
        Column("tag_value", "STRING", "Original value of an invalid tracking tag."),
        Column("first_version", "BIGINT", "First version concerned, if any."),
        Column("last_version", "BIGINT", "Last version concerned, if any."),
        Column("message", "STRING", "Description of the event."),
        Column("detected_at", "TIMESTAMP", "When the event was detected.", nullable=False),
        Column("run_id", "STRING", "Collector run that detected the event.", nullable=False),
    ),
    key=("event_id",),
    write_mode=WriteMode.INSERT_ONLY,
)

COLLECTOR_RUNS = TableSpec(
    name="collector_runs",
    comment="Collector runs: one row per run.",
    columns=(
        Column("run_id", "STRING", "ID of the run.", nullable=False),
        Column("collector_version", "STRING", "Version of the collector."),
        Column("status", "STRING", "RUNNING, SUCCESS, PARTIAL or FAILED.", nullable=False),
        Column("error_message", "STRING", "Run-level error if the collector failed."),
        Column("parallelism", "INT", "Configured maximum number of concurrent history requests."),
        Column("compute_type", "STRING", "Compute used by the collector, e.g. serverless."),
        Column("started_at", "TIMESTAMP", "When the run started.", nullable=False),
        Column("finished_at", "TIMESTAMP", "When the run finished."),
        Column("tables_checked", "INT", "Tracked tables checked."),
        Column("tables_up_to_date", "INT", "Tables without new commits."),
        Column("tables_collected", "INT", "Tables with new commits."),
        Column("tables_failed", "INT", "Tables that could not be read."),
        Column("commits_collected", "BIGINT", "Commits read."),
        Column("gaps_detected", "INT", "Gaps found in the history."),
        Column("history_reads", "BIGINT", "History SQL requests, including batches and retries."),
        Column("max_lag_seconds", "BIGINT", "Longest delay from commit to collection in seconds."),
        Column("workspace_id", "STRING", "Databricks workspace of the collector job."),
        Column("job_id", "STRING", "Databricks ID of the collector job."),
        Column("job_run_id", "STRING", "Databricks job run ID shared by task retries."),
        Column("usage_policy_id", "STRING", "Explicitly configured serverless usage policy ID."),
        Column("job_tags", "MAP<STRING, STRING>", "Job tags configured at deployment."),
    ),
    key=("run_id",),
    write_mode=WriteMode.UPSERT,
)

ALL_TABLES = (TABLE_COMMITS, COLLECTOR_STATE, COLLECTOR_EVENTS, COLLECTOR_RUNS)
