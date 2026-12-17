"""Find Delta tables to track from Unity Catalog tags and stable table IDs."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import TYPE_CHECKING, Any, Protocol

from databricks_history_tracking.core.events import DEFAULT_TRACKING_TAG, event_record
from databricks_history_tracking.core.schema import ALL_TABLES
from databricks_history_tracking.core.sql import TableName, string_literal
from databricks_history_tracking.core.store import Destination

if TYPE_CHECKING:
    from databricks.sdk.service.catalog import TableInfo
    from pyspark.sql import SparkSession


class TableLister(Protocol):
    """Subset of WorkspaceClient.tables used during discovery."""

    def list(
        self,
        *,
        catalog_name: str,
        schema_name: str,
        max_results: int,
        omit_columns: bool,
        omit_properties: bool,
    ) -> Iterable[TableInfo]: ...


class Mode(str, Enum):
    FULL = "full"
    DISABLED = "disabled"


@dataclass(frozen=True)
class Target:
    table_id: str
    table: TableName
    mode: Mode


@dataclass(frozen=True)
class Discovery:
    """Targets, deduplicated collector_events records and failed ID lookups."""

    targets: tuple[Target, ...]
    events: tuple[tuple[Any, ...], ...]
    failures: dict[TableName, str]


def resolve_tags(tags: Mapping[str, str | None]) -> tuple[Mode, dict[str, str | None]]:
    """Apply valid tags from catalog to table, returning invalid assignments by scope.

    An absent key means no assignment. An assigned tag with no value is invalid.
    """
    mode = Mode.DISABLED
    invalid = {}
    for scope in ("CATALOG", "SCHEMA", "TABLE"):
        if scope in tags:
            value = tags[scope]
            try:
                mode = Mode(value)
            except ValueError:
                invalid[scope] = value
    return mode, invalid


def validate_exclude_catalogs(names: Sequence[str]) -> None:
    if not isinstance(names, (list, tuple)) or not all(
        isinstance(name, str) and name.strip() for name in names
    ):
        raise ValueError("exclude_catalogs must be a list of non-empty catalog names")


def _tagged_tables(
    spark: SparkSession,
    information_schema: tuple[str, str],
    tracking_tag_name: str,
    exclude_catalogs: Sequence[str],
) -> Iterator[tuple[TableName, dict[str, str | None]]]:
    """Read all three assignments in one query, including tags without a value."""
    catalog, schema = information_schema
    tag = string_literal(tracking_tag_name)
    catalog_filter = ""
    if exclude_catalogs:
        # Unity Catalog stores catalog names in lowercase. Keep the column unmodified.
        names = sorted({name.strip().lower() for name in exclude_catalogs})
        literals = ", ".join(string_literal(name) for name in names)
        catalog_filter = f"AND t.table_catalog NOT IN ({literals})"

    def relation(name: str) -> str:
        return TableName(catalog, schema, name).quoted

    # Lakeflow exposes hidden tables in information_schema that the UC listing can omit.
    # Match the full pipeline UUID so user tables such as event_log_orders remain eligible.
    pipeline_id = "[0-9a-f]{8}(?:_[0-9a-f]{4}){3}_[0-9a-f]{12}"
    statement = f"""
        SELECT t.table_catalog AS table_catalog, t.table_schema AS table_schema,
               t.table_name AS table_name,
               ct.tag_name IS NOT NULL AS has_catalog_tag, ct.tag_value AS catalog_tag,
               st.tag_name IS NOT NULL AS has_schema_tag, st.tag_value AS schema_tag,
               tt.tag_name IS NOT NULL AS has_table_tag, tt.tag_value AS table_tag
        FROM {relation("tables")} t
        LEFT JOIN {relation("catalog_tags")} ct
          ON ct.catalog_name = t.table_catalog AND ct.tag_name = {tag}
        LEFT JOIN {relation("schema_tags")} st
          ON st.catalog_name = t.table_catalog AND st.schema_name = t.table_schema
         AND st.tag_name = {tag}
        LEFT JOIN {relation("table_tags")} tt
          ON tt.catalog_name = t.table_catalog AND tt.schema_name = t.table_schema
         AND tt.table_name = t.table_name AND tt.tag_name = {tag}
        WHERE t.data_source_format = 'DELTA'
          {catalog_filter}
          AND t.table_name NOT RLIKE '(?i)^event_log_{pipeline_id}$'
          AND t.table_name NOT RLIKE '(?i)^__materialization_mat_{pipeline_id}_.+$'
          AND (ct.tag_name IS NOT NULL OR st.tag_name IS NOT NULL OR tt.tag_name IS NOT NULL)
    """
    for row in spark.sql(statement).toLocalIterator():
        tags = {}
        if row.has_catalog_tag:
            tags["CATALOG"] = row.catalog_tag
        if row.has_schema_tag:
            tags["SCHEMA"] = row.schema_tag
        if row.has_table_tag:
            tags["TABLE"] = row.table_tag
        yield TableName(row.table_catalog, row.table_schema, row.table_name), tags


def _table_key(table: TableName) -> tuple[str, str, str]:
    return table.catalog.lower(), table.schema.lower(), table.table.lower()


def lookup_ids(
    tables: TableLister, names: Iterable[TableName]
) -> tuple[dict[TableName, str], dict[TableName, str]]:
    """Consume one paginated SDK iterator per schema and isolate listing errors."""
    groups: dict[tuple[str, str], dict[str, TableName]] = defaultdict(dict)
    for table in names:
        catalog, schema, name = _table_key(table)
        groups[catalog, schema][name] = table

    ids = {}
    failures = {}
    for (catalog, schema), wanted in groups.items():
        listing_error = None
        try:
            listing = tables.list(
                catalog_name=catalog,
                schema_name=schema,
                max_results=0,
                omit_columns=True,
                omit_properties=True,
            )
            for info in listing:
                if not info.name or not info.table_id:
                    continue
                table = wanted.get(info.name.lower())
                if table is None or table in failures:
                    continue
                if table in ids and ids[table] != info.table_id:
                    # A name can be reused between pages of a listing.
                    del ids[table]
                    failures[table] = f"Conflicting Unity Catalog table IDs for {table}"
                else:
                    ids[table] = info.table_id
        except Exception as exc:
            listing_error = f"{type(exc).__name__}: {exc}"
        for table in wanted.values():
            if table not in ids and table not in failures:
                failures[table] = listing_error or f"No Unity Catalog table ID found for {table}"
    return ids, failures


def discover_targets(
    spark: SparkSession,
    destination: Destination,
    *,
    tables: TableLister,
    run_id: str,
    detected_at: datetime,
    tracking_tag_name: str = DEFAULT_TRACKING_TAG,
    exclude_catalogs: Sequence[str] = (),
    information_schema: tuple[str, str] = ("system", "information_schema"),
) -> Discovery:
    """Resolve tracking before reading history. Pass WorkspaceClient().tables as tables.

    Excluded catalogs produce no targets, events or ID lookups, even for explicit tags.
    Only enabled tables need an SDK lookup. A table with an unresolved ID is
    returned in failures so the caller can report it without inventing a key.
    """
    if not tracking_tag_name.strip():
        raise ValueError("tracking_tag_name must not be blank")
    validate_exclude_catalogs(exclude_catalogs)
    excluded = {_table_key(destination.table(spec)) for spec in ALL_TABLES}
    enabled = {}
    invalid = {}
    for table, tags in _tagged_tables(
        spark, information_schema, tracking_tag_name, exclude_catalogs
    ):
        if _table_key(table) in excluded:
            continue
        mode, errors = resolve_tags(tags)
        if mode is Mode.FULL:
            enabled[table] = mode
        for scope, value in errors.items():
            name = {
                "CATALOG": table.catalog,
                "SCHEMA": f"{table.catalog}.{table.schema}",
                "TABLE": str(table),
            }[scope]
            # Parent tags repeat once per descendant in the SQL result.
            invalid[scope, name, value] = table if scope == "TABLE" else None

    ids, failures = lookup_ids(tables, enabled)
    targets = tuple(
        Target(ids[table], table, enabled[table]) for table in sorted(ids, key=_table_key)
    )
    events = tuple(
        event_record(
            event_type="invalid_tag",
            object_type=scope,
            object_name=name,
            table_id=ids.get(table) if table is not None else None,
            tag_value=value,
            tag_name=tracking_tag_name,
            message=f"Invalid {tracking_tag_name} tag. Expected 'full' or 'disabled'.",
            run_id=run_id,
            detected_at=detected_at,
        )
        for (scope, name, value), table in invalid.items()
        # A failed lookup would key this event by name and its retry by ID.
        if table not in failures
    )
    return Discovery(targets, events, failures)
