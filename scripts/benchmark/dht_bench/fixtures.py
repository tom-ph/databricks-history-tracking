"""Synthetic managed Delta tables in a fresh schema, never real catalog tags."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from itertools import islice
from uuid import uuid4

from databricks_history_tracking.core.schema import ALL_TABLES, COLLECTOR_STATE, TABLE_COMMITS
from databricks_history_tracking.core.sql import TableName, quote, string_literal
from databricks_history_tracking.core.store import Destination, ensure_tables

from .plan import Budget, Plan


@contextmanager
def sandbox(spark, catalog: str, plan: Plan, budget: Budget):
    if not catalog or not catalog.strip() or "." in catalog:
        raise ValueError("Supply the name of a dedicated benchmark catalog")
    schema = f"dht_bench_{uuid4().hex}"
    data = Dataset(spark, Destination(catalog, schema), plan, budget)
    budget.remaining()
    # No IF NOT EXISTS. Cleanup is reached only if we created the schema.
    spark.sql(f"CREATE SCHEMA {data.namespace}")
    try:
        print(f"Temporary benchmark schema {data.namespace}", flush=True)
        yield data
    finally:
        spark.sql(f"DROP SCHEMA {data.namespace} CASCADE")


class Dataset:
    def __init__(self, spark, dest, plan, budget):
        self.spark = spark
        self.dest = dest
        self.plan = plan
        self.budget = budget
        self.namespace = f"{quote(dest.catalog)}.{quote(dest.schema)}"
        self.heads = {f"t{i:05}": 0 for i in range(plan.tables)}
        self.ids = {}

    def table(self, name):
        return TableName(self.dest.catalog, self.dest.schema, name).quoted

    def sql(self, statement):
        self.budget.remaining()
        return self.spark.sql(statement)

    def _parallel(self, work, items):
        incoming = iter(items)
        with ThreadPoolExecutor(max_workers=self.plan.setup_workers) as pool:
            while batch := list(islice(incoming, self.plan.setup_workers)):
                list(pool.map(work, batch))

    def create(self, tables):
        # Four scoped views feed the real discovery query without reading unrelated schemas.
        catalog = string_literal(self.dest.catalog)
        schema = string_literal(self.dest.schema)
        views = {
            "tables": (
                f"SELECT {catalog} table_catalog, {schema} table_schema, "
                f"format_string('t%05d', id) table_name, 'DELTA' data_source_format "
                f"FROM range({self.plan.tables})"
            ),
            "catalog_tags": "SELECT '' catalog_name, '' tag_name, '' tag_value WHERE false",
            "schema_tags": (
                f"SELECT {catalog} catalog_name, {schema} schema_name, "
                "'history_tracking' tag_name, 'full' tag_value"
            ),
            "table_tags": (
                "SELECT '' catalog_name, '' schema_name, '' table_name, "
                "'' tag_name, '' tag_value WHERE false"
            ),
        }
        for name, query in views.items():
            self.sql(f"CREATE VIEW {self.table(name)} AS {query}")
        ensure_tables(self.spark, self.dest)

        def create_source(name):
            self.sql(f"CREATE TABLE {self.table(name)} (id INT) USING DELTA")

        self._parallel(create_source, self.heads)
        listing = tables.list(
            catalog_name=self.dest.catalog,
            schema_name=self.dest.schema,
            max_results=0,
            omit_columns=True,
            omit_properties=True,
        )
        self.ids = {r.name: r.table_id for r in listing if r.name in self.heads and r.table_id}
        if len(set(self.ids.values())) != self.plan.tables:
            raise RuntimeError("Incomplete or ambiguous synthetic table IDs")

    def change(self, deltas):
        """Generate exactly one log entry per change. Check the real heads independently."""

        def update(item):
            name, count = item
            previous = self.heads[name]
            table = self.table(name)
            for i in range(previous + 1, previous + count + 1):
                if self.plan.padding:
                    # Widen history rows, rather than the data files being tracked.
                    value = "x" * self.plan.padding + str(i)
                    self.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('bench.payload'='{value}')")
                else:
                    self.sql(f"INSERT INTO {table} VALUES ({i})")
            head = self.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0].version
            if head != previous + count:
                raise RuntimeError(f"Unexpected Delta versions for {name}, check concurrent writes")
            self.heads[name] = head

        self._parallel(update, deltas.items())

    def snapshot(self, label):
        for spec in (TABLE_COMMITS, COLLECTOR_STATE):
            seed = self.table(f"seed_{label}_{spec.name}")
            self.sql(f"DROP TABLE IF EXISTS {seed}")
            self.sql(f"CREATE TABLE {seed} USING DELTA AS SELECT * FROM {self.table(spec.name)}")

    def restore(self, label=None):
        for spec in ALL_TABLES:
            target = self.table(spec.name)
            self.sql(f"TRUNCATE TABLE {target}")
            if label and spec in (TABLE_COMMITS, COLLECTOR_STATE):
                seed = self.table(f"seed_{label}_{spec.name}")
                self.sql(f"INSERT INTO {target} SELECT * FROM {seed}")

    def check(self, result, expected_new):
        """A fresh synthetic log contains all integer versions from zero through its head."""
        if (
            result["tables_failed"]
            or result["gaps_detected"]
            or result["tables_checked"] != self.plan.tables
            or result["commits_collected"] != expected_new
        ):
            return "Unexpected table, error, gap or commit counts"
        expected = {self.ids[name]: head for name, head in self.heads.items()}
        commits = self.sql(
            f"SELECT table_id, min(version) lo, max(version) hi, count(*) n, "
            f"count(DISTINCT version) unique_n FROM {self.table('table_commits')} GROUP BY table_id"
        ).collect()
        if len(commits) != len(expected) or any(
            r.lo != 0 or r.hi != expected.get(r.table_id) or r.n != r.hi + 1 or r.unique_n != r.n
            for r in commits
        ):
            return "Wrong, missing or duplicate commit keys"
        states = self.sql(
            f"SELECT table_id, last_version, last_error, run_id "
            f"FROM {self.table('collector_state')}"
        ).collect()
        if (
            len(states) != len(expected)
            or any(r.last_error or r.run_id != result["run_id"] for r in states)
            or {r.table_id: r.last_version for r in states} != expected
        ):
            return "Wrong checkpoint or failure state"
        if self.sql(f"SELECT 1 FROM {self.table('collector_events')} LIMIT 1").collect():
            return "Unexpected collector events"
        return None
