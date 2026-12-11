"""Creation, reads and writes of the destination tables.

Only the DataFrame and SQL APIs are used, so the code also runs on Spark Connect.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from databricks_history_tracking.core.schema import (
    ALL_TABLES,
    SCHEMA_VERSION,
    SCHEMA_VERSION_PROPERTY,
    TABLE_COMMITS,
    TableSpec,
    WriteMode,
)
from databricks_history_tracking.core.sql import TableName, quote

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from databricks_history_tracking.core.incremental import VersionRange


@dataclass(frozen=True)
class Destination:
    """Catalog and schema that hold the destination tables."""

    catalog: str
    schema: str

    def table(self, spec: TableSpec) -> TableName:
        return TableName(self.catalog, self.schema, spec.name)


class SchemaVersionError(Exception):
    """A destination table exists with a schema version this collector does not write."""


def ensure_tables(spark: SparkSession, destination: Destination) -> None:
    """Create the destination tables that do not exist, and check the version of all.

    The schema must already exist: creating it needs more privileges than the
    collector should have.
    """
    for spec in ALL_TABLES:
        name = destination.table(spec)
        spark.sql(spec.create_statement(name.quoted))
        found = _schema_version(spark, name)
        if found != str(SCHEMA_VERSION):
            raise SchemaVersionError(
                f"{name} has schema version {found!r}, but this collector writes version "
                f"{SCHEMA_VERSION}. Was the table created by another version or another tool?"
            )


def stored_versions(
    spark: SparkSession, destination: Destination, table_id: str, gap: VersionRange
) -> Iterator[int]:
    """Stream the versions already saved for this table within the gap, oldest first."""
    commits = spark.table(destination.table(TABLE_COMMITS).quoted)
    rows = (
        commits.where((commits.table_id == table_id) & commits.version.between(gap.first, gap.last))
        .select("version")
        .orderBy("version")
    )
    for row in rows.toLocalIterator():
        yield row.version


def write(
    spark: SparkSession,
    destination: Destination,
    spec: TableSpec,
    records: Sequence[tuple[Any, ...]],
) -> None:
    """Write rows, built with ``spec.record``, to a destination table.

    Writes follow ``spec.write_mode``. ``INSERT_ONLY`` and ``UPSERT`` are a MERGE on
    the table's key, so repeating a write does not create duplicates. The rows must
    not repeat a key.
    """
    if not records:
        return
    target = destination.table(spec).quoted
    source = spark.createDataFrame(list(records), schema=spec.dataframe_schema())

    if spec.write_mode is WriteMode.APPEND:
        source.writeTo(target).append()
        return

    # A view with a unique name, because temporary views are shared by the session.
    view = f"history_tracking_source_{uuid.uuid4().hex}"
    source.createOrReplaceTempView(view)
    try:
        condition = " AND ".join(f"t.{quote(k)} = s.{quote(k)}" for k in spec.key)
        when_matched = (
            "WHEN MATCHED THEN UPDATE SET * " if spec.write_mode is WriteMode.UPSERT else ""
        )
        spark.sql(
            f"MERGE INTO {target} AS t USING {quote(view)} AS s ON {condition} "
            f"{when_matched}WHEN NOT MATCHED THEN INSERT *"
        )
    finally:
        spark.catalog.dropTempView(view)


def _schema_version(spark: SparkSession, name: TableName) -> str | None:
    for row in spark.sql(f"SHOW TBLPROPERTIES {name.quoted}").collect():
        if row["key"] == SCHEMA_VERSION_PROPERTY:
            return row["value"]
    return None
