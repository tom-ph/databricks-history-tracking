"""Helpers to build SQL statements safely."""

from __future__ import annotations

from dataclasses import dataclass


def quote(identifier: str) -> str:
    """Quote one part of a name, such as a table or column name, with backticks."""
    return "`" + identifier.replace("`", "``") + "`"


def string_literal(value: str) -> str:
    """Spark SQL string literal for ``value``."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


@dataclass(frozen=True)
class TableName:
    """Three-part name of a table: catalog, schema and table."""

    catalog: str
    schema: str
    table: str

    @property
    def quoted(self) -> str:
        """The name to use in SQL statements."""
        return ".".join(quote(part) for part in (self.catalog, self.schema, self.table))

    def __str__(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.table}"
