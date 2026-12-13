"""Synthetic managed Delta tables in an existing test schema or a temporary schema."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from itertools import islice
from threading import Lock
from uuid import uuid4

from databricks_history_tracking.core.schema import ALL_TABLES, COLLECTOR_STATE, TABLE_COMMITS
from databricks_history_tracking.core.sql import TableName, quote, string_literal
from databricks_history_tracking.core.store import Destination

from .plan import Budget, Plan
from .report import count_mismatch


@contextmanager
def sandbox(spark, catalog: str, plan: Plan, budget: Budget, *, schema: str = ""):
    if not catalog or not catalog.strip() or "." in catalog:
        raise ValueError("Supply the name of an existing catalog")
    if schema and (not schema.strip() or "." in schema):
        raise ValueError("Supply the test schema name separately from the catalog")
    dest = Destination(catalog, schema or f"dht_bench_{uuid4().hex}")
    data = Dataset(spark, dest, plan, budget)
    budget.remaining()
    if schema:
        objects = spark.sql(f"SHOW TABLES IN {data.namespace}")
        plan.check_capacity(existing=objects.where("NOT isTemporary").count())
    else:
        # Enter the cleanup block only after exclusive creation succeeds.
        spark.sql(f"CREATE SCHEMA {data.namespace}")
    try:
        print(f"Benchmark schema {data.namespace}", flush=True)
        yield data
    finally:
        if schema:
            data.cleanup()
        else:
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
        self._created_tables = set()
        self._created_views = []
        self._lock = Lock()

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

    def _create_table(self, name, statement):
        self.sql(statement)
        with self._lock:
            self._created_tables.add(name)

    def cleanup(self):
        """Only drop objects whose CREATE succeeded, even when setup timed out."""
        failures = []

        def drop(kind, name):
            try:
                self.spark.sql(f"DROP {kind} IF EXISTS {self.table(name)}")
            except Exception as exc:
                with self._lock:
                    failures.append((name, exc))

        if "schema_tags" in self._created_views:
            drop("VIEW", "schema_tags")
        self._parallel(lambda name: drop("TABLE", name), self._created_tables)
        # The first view prevents a second suite from entering until cleanup finishes.
        for name in reversed(self._created_views):
            if name != "schema_tags":
                drop("VIEW", name)
        if failures:
            name, exc = failures[0]
            raise RuntimeError(
                f"Failed to clean up {len(failures)} objects including {self.table(name)}"
            ) from exc

    def create(self, tables, suite_id):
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
                "'history_tracking' tag_name, 'full' tag_value, "
                f"{string_literal(suite_id)} benchmark_suite_id"
            ),
            "table_tags": (
                "SELECT '' catalog_name, '' schema_name, '' table_name, "
                "'' tag_name, '' tag_value WHERE false"
            ),
        }

        def create_view(name):
            self.sql(f"CREATE VIEW {self.table(name)} AS {views[name]}")
            self._created_views.append(name)

        create_view("tables")
        create_view("catalog_tags")
        create_view("table_tags")
        for spec in ALL_TABLES:
            # The normal collector reuses existing tables. Benchmarks must never adopt them.
            statement = spec.create_statement(self.table(spec.name), if_not_exists=False)
            self._create_table(spec.name, statement)

        def create_source(name):
            self._create_table(name, f"CREATE TABLE {self.table(name)} (id INT) USING DELTA")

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
        # Publish the worker's suite marker only after all tables belong to this run.
        create_view("schema_tags")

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
            name = f"seed_{label}_{spec.name}"
            seed = self.table(name)
            source = self.table(spec.name)
            if name in self._created_tables:
                self.sql(f"INSERT OVERWRITE TABLE {seed} SELECT * FROM {source}")
            else:
                self._create_table(
                    name, f"CREATE TABLE {seed} USING DELTA AS SELECT * FROM {source}"
                )

    def restore(self, label=None):
        for spec in ALL_TABLES:
            target = self.table(spec.name)
            self.sql(f"TRUNCATE TABLE {target}")
            if label and spec in (TABLE_COMMITS, COLLECTOR_STATE):
                seed = self.table(f"seed_{label}_{spec.name}")
                self.sql(f"INSERT INTO {target} SELECT * FROM {seed}")

    def check(self, result, expected_new):
        """A fresh synthetic log contains all integer versions from zero through its head."""
        if error := count_mismatch(result, self.plan.tables, expected_new):
            return error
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
