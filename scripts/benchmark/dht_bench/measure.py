"""Observe the unmodified collector through a per-trial Spark session adapter."""

from __future__ import annotations

import os
import pickle
import re
from collections import Counter
from dataclasses import asdict
from importlib.metadata import version
from pathlib import Path
from threading import Event, Lock, Thread
from time import perf_counter
from types import SimpleNamespace

from databricks_history_tracking.collector import run_collector
from databricks_history_tracking.core.incremental import DEFAULT_MARGIN
from databricks_history_tracking.core.schema import COLLECTOR_STATE
from databricks_history_tracking.core.sql import TableName
from databricks_history_tracking.core.store import Destination

from .plan import BATCHES, Trial


def _sample_rss(stop, samples):
    try:
        page_size = os.sysconf("SC_PAGE_SIZE")
        while True:
            pages = int(Path("/proc/self/statm").read_text().split()[1])
            samples.append(pages * page_size)
            if stop.wait(0.1):
                return
    except (OSError, AttributeError, ValueError, IndexError):
        return  # Unavailable on some runtimes.


class ObservedSession:
    """Only intercept this run. No global patches or changes to the Spark session."""

    def __init__(self, spark, dest, method):
        self.spark = spark
        self.dest = dest
        self.method = method
        self.saved = {}
        self.lock = Lock()
        self.counters = Counter(
            requests=0,
            logs_requested=0,
            groups=0,
            group_errors=0,
            standalone=0,
            rows=0,
            pickle_bytes=0,
            history_work_s=0.0,
            merge_s=0.0,
            merges=0,
        )
        self.discovery_start = None

    def __getattr__(self, key):
        return getattr(self.spark, key)

    def table(self, name):
        if name != self.dest.table(COLLECTOR_STATE).quoted:
            return self.spark.table(name)
        started = perf_counter()
        self.counters["discovery_s"] = started - self.discovery_start
        frame = self.spark.table(name)

        def select(*columns):
            def rows():
                for row in frame.select(*columns, "table_name").toLocalIterator():
                    self.saved[row.table_name] = row.last_version
                    yield row
                self.counters["state_s"] = perf_counter() - started

            return SimpleNamespace(toLocalIterator=rows)

        return SimpleNamespace(select=select)

    def _fetch(self, statement):
        branches = statement.count("DESCRIBE HISTORY ")
        started = perf_counter()
        try:
            rows = self.spark.sql(statement).collect()
        except Exception as exc:
            if branches > 1:
                with self.lock:
                    self.counters["group_errors"] += 1
                    self.group_error = type(exc).__name__
            raise
        finally:
            elapsed = perf_counter() - started
            with self.lock:
                self.counters["requests"] += 1
                self.counters["logs_requested"] += branches
                self.counters["groups" if branches > 1 else "standalone"] += 1
                self.counters["history_work_s"] += elapsed
        size = len(pickle.dumps(rows, protocol=5))
        with self.lock:
            self.counters["rows"] += len(rows)
            self.counters["pickle_bytes"] += size
        return rows

    def sql(self, statement):
        if "DESCRIBE HISTORY " in statement:
            # A deliberately re-reads even a single new commit, unlike B.
            match = re.fullmatch(r"(DESCRIBE HISTORY .+\.`(t[0-9]+)`) LIMIT 4", statement)
            if self.method == "A" and " LIMIT " in statement:
                if not match:
                    raise ValueError("Unexpected incremental query for baseline A")
                prefix, table = match.groups()
                rows = self._fetch(prefix + " LIMIT 1")
                saved = self.saved[table]
                if rows and rows[0].version > saved:
                    limit = rows[0].version - saved + DEFAULT_MARGIN
                    rows = self._fetch(f"{prefix} LIMIT {limit}")
            else:
                rows = self._fetch(statement)
            return SimpleNamespace(collect=lambda: rows)
        if statement.lstrip().startswith("SELECT t.table_catalog"):
            self.discovery_start = perf_counter()
        if statement.startswith("MERGE INTO"):
            started = perf_counter()
            result = self.spark.sql(statement)
            self.counters["merge_s"] += perf_counter() - started
            self.counters["merges"] += 1
            return result
        return self.spark.sql(statement)


def measure(spark, tables, catalog: str, schema: str, trial: Trial, *, suite_id="") -> dict:
    if suite_id:
        # A stale worker must never write to a different suite or a real collector.
        marker = TableName(catalog, schema, "schema_tags").quoted
        row = spark.sql(f"SELECT benchmark_suite_id FROM {marker} LIMIT 1").first()
        if not row or row.benchmark_suite_id != suite_id:
            raise ValueError("Benchmark schema does not belong to this suite")
    elif not re.fullmatch(r"dht_bench_[a-f0-9]{32}", schema):
        raise ValueError("Expected an isolated benchmark schema")
    dest = Destination(catalog, schema)
    session = ObservedSession(spark, dest, trial.method)
    stop = Event()
    rss = []
    monitor = Thread(target=_sample_rss, args=(stop, rss), daemon=True)
    monitor.start()
    start = perf_counter()
    try:
        result = run_collector(
            session,
            dest,
            tables=tables,
            information_schema=(catalog, schema),
            parallelism=trial.workers,
            history_batch_size=BATCHES[trial.method],
        )
    finally:
        elapsed = perf_counter() - start
        stop.set()
        monitor.join()
    counters = session.counters
    groups = counters["groups"]
    failed = counters["group_errors"]
    path = "standalone" if not groups else "grouped"
    if failed:
        path = "fallback" if failed == groups else "partial_fallback"
    metrics = asdict(result.metrics)
    # A expands a collector request into two physical SQL calls.
    metrics["history_reads"] = counters["requests"]
    return dict(
        **asdict(trial),
        **counters,
        **metrics,
        collector_version=version("databricks-history-tracking"),
        run_id=result.run_id,
        path=path,
        group_error=getattr(session, "group_error", None),
        elapsed_s=elapsed,
        tables_checked=result.metrics.tables_checked,
        tables_per_s=result.metrics.tables_checked / elapsed,
        extra_log_requests=counters["logs_requested"] - result.metrics.tables_checked,
        peak_rss_bytes=max(rss, default=None),
    )
