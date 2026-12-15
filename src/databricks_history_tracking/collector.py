"""One incremental collection run. Only the coordinator writes destination tables."""

from __future__ import annotations

import logging
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from itertools import islice
from threading import Event
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import uuid4

from databricks_history_tracking.core.events import DEFAULT_TRACKING_TAG, event_record
from databricks_history_tracking.core.history import (
    commit_records,
    history_fetcher,
    history_windows,
    read_table_history,
)
from databricks_history_tracking.core.incremental import DEFAULT_MARGIN, Status, TableRead
from databricks_history_tracking.core.runs import JobContext, RunMetrics, track_run
from databricks_history_tracking.core.schema import COLLECTOR_EVENTS, COLLECTOR_STATE, TABLE_COMMITS
from databricks_history_tracking.core.sql import TableName
from databricks_history_tracking.core.store import Destination, ensure_tables, write
from databricks_history_tracking.unity_catalog.targets import (
    TableLister,
    Target,
    discover_targets,
    lookup_ids,
)

if TYPE_CHECKING:
    from pyspark.sql import Row, SparkSession

_LOG = logging.getLogger(__name__)
_INCREMENTAL_WINDOW = 4
_FIRST_WINDOW = 32
_T = TypeVar("_T")
_R = TypeVar("_R")


@dataclass(frozen=True)
class CollectorResult:
    run_id: str
    metrics: RunMetrics
    failures: dict[TableName, str]


@dataclass(frozen=True)
class _Source:
    target: Target
    last_version: int | None
    consecutive_failures: int

    @property
    def window(self) -> int:
        return _FIRST_WINDOW if self.last_version is None else _INCREMENTAL_WINDOW


@dataclass(frozen=True)
class _Outcome:
    source: _Source
    collected_at: datetime
    read: TableRead[Row] | None
    error: str | None
    attempts: int


def _sources(
    spark: SparkSession, destination: Destination, targets: tuple[Target, ...]
) -> Iterator[_Source]:
    """Scan just the checkpoint columns once, keeping only active table IDs."""
    wanted = {target.table_id for target in targets}
    if not wanted:
        return
    if len(wanted) != len(targets):
        raise ValueError("Multiple targets resolved to the same table ID")
    rows = spark.table(destination.table(COLLECTOR_STATE).quoted).select(
        "table_id", "last_version", "consecutive_failures"
    )
    saved = {
        row.table_id: (row.last_version, row.consecutive_failures)
        for row in rows.toLocalIterator()
        if row.table_id in wanted
    }
    for target in targets:
        yield _Source(target, *saved.get(target.table_id, (None, 0)))


def _parallel(
    pool: ThreadPoolExecutor, workers: int, work: Callable[[_T], _R], items: Iterable[_T]
) -> Iterator[_R]:
    """Keep a bounded number of futures and consume ready results in any order."""
    incoming = iter(items)
    pending = {pool.submit(work, item) for item in islice(incoming, workers)}
    while pending:
        done, pending = wait(pending, return_when=FIRST_COMPLETED)
        while done:
            # Each future keeps its history alive until we drop the reference.
            yield done.pop().result()
            for item in islice(incoming, 1):
                pending.add(pool.submit(work, item))


def _windows(
    spark: SparkSession,
    sources: Iterator[_Source],
    pool: ThreadPoolExecutor,
    parallelism: int,
    batch_size: int,
    metrics: RunMetrics,
) -> Iterator[tuple[_Source, list[Row] | None]]:
    """Prefetch small windows. Retry failed groups one table at a time."""
    if batch_size == 1:
        for source in sources:
            yield source, None
        return

    unsupported = Event()

    def prefetch(group: list[_Source]):
        if len(group) == 1 or unsupported.is_set():
            return group, None, 0
        try:
            rows = history_windows(
                spark, [(s.target.table, s.window, s.last_version) for s in group]
            )
        except Exception as exc:
            # A parser without DESCRIBE HISTORY subqueries cannot batch any group.
            # A single inaccessible table, on the other hand, affects only this group.
            if type(exc).__name__ == "ParseException" or "PARSE_SYNTAX_ERROR" in str(exc):
                unsupported.set()
            _LOG.warning("Retrying %d histories individually (%s)", len(group), type(exc).__name__)
            return group, None, 1
        return group, rows, 1

    def batches():
        groups = iter(lambda: list(islice(sources, batch_size)), [])
        first = next(groups, None)
        if first is None:
            return
        # Use the first real request to test syntax before scheduling more.
        yield prefetch(first)
        if unsupported.is_set():
            for group in groups:
                yield group, None, 0
        else:
            yield from _parallel(pool, parallelism, prefetch, groups)

    for group, windows, attempts in batches():
        metrics.history_reads += attempts
        for index, source in enumerate(group):
            # An empty filtered window may hide a regression. Recheck unfiltered.
            window = windows[index] if windows is not None else None
            yield source, window or None


def _initial_read(source: _Source, window: list[Row] | None) -> tuple[list[Row] | None, int | None]:
    """Trust a grouped branch only when it covers every required version up to its head.

    A short UNION ALL branch does not prove that the Delta log has expired.
    Confirm a missing prefix or an internal hole with a standalone history read.
    """
    saved = source.last_version
    if not window:
        return None, None if saved is None else source.window

    versions = {row.version for row in window}
    head = max(versions)
    if saved is None:
        if len(versions) != head + 1:
            return None, None
    elif sum(version > saved for version in versions) != head - saved:
        # Size the retry from the observed head, including room for concurrent writes.
        return None, max(source.window, head - saved + DEFAULT_MARGIN)
    return window, source.window


def _read(
    spark: SparkSession, destination: Destination, source: _Source, window: list[Row] | None
) -> _Outcome:
    """Reuse the prefetched window once. Count only additional SQL requests here."""
    target = source.target
    attempts = 0

    def fetch(limit: int | None) -> list[Row]:
        nonlocal window, attempts
        if window is not None:
            rows, window = window, None
            return rows
        attempts += 1
        return history_fetcher(spark, target.table)(limit)

    try:
        window, limit = _initial_read(source, window)
        read = read_table_history(
            spark,
            target.table,
            table_id=target.table_id,
            destination=destination,
            last_version=source.last_version,
            initial_limit=limit,
            fetch=fetch,
        )
    except Exception as exc:
        return _Outcome(
            source, datetime.now(timezone.utc), None, f"{type(exc).__name__}: {exc}", attempts
        )

    error = None
    if read.status is Status.VERSION_REGRESSION:
        error = f"Latest version {read.head} is behind saved version {read.last_version}"
    return _Outcome(source, datetime.now(timezone.utc), read, error, attempts)


def _verified_outcomes(
    tables: TableLister, outcomes: Iterable[_Outcome], batch_size: int
) -> Iterator[_Outcome]:
    """Recheck names after reading history and before writing even the first commit."""
    pending: deque[_Outcome] = deque()

    def verify_batch() -> Iterator[_Outcome]:
        ids, failures = lookup_ids(tables, (item.source.target.table for item in pending))
        while pending:
            item = pending.popleft()
            target = item.source.target
            actual = ids.get(target.table)
            if actual != target.table_id:
                error = failures.get(target.table) or (
                    f"Unity Catalog table ID changed from {target.table_id} to {actual}"
                )
                item = replace(item, read=None, error=error)
            yield item

    # Keep one table's read together even if it spans several MERGEs.
    rows = 0
    for outcome in outcomes:
        if outcome.read is None:
            yield outcome
            continue
        pending.append(outcome)
        rows += len(outcome.read.commits)
        if rows >= batch_size or len(pending) >= batch_size:
            yield from verify_batch()
            rows = 0
    if pending:
        yield from verify_batch()


def _state(outcome: _Outcome, run_id: str) -> tuple[Any, ...]:
    source = outcome.source
    table = source.target.table
    return COLLECTOR_STATE.record(
        table_id=source.target.table_id,
        table_catalog=table.catalog,
        table_schema=table.schema,
        table_name=table.table,
        last_version=outcome.read.last_version if outcome.read else source.last_version,
        last_success_at=None if outcome.error else outcome.collected_at,
        last_error=outcome.error,
        consecutive_failures=source.consecutive_failures + 1 if outcome.error else 0,
        updated_at=outcome.collected_at,
        run_id=run_id,
    )


def _events(outcome: _Outcome, run_id: str) -> Iterator[tuple[Any, ...]]:
    read = outcome.read
    if read is None or (read.status is not Status.VERSION_REGRESSION and not read.gaps):
        return
    target = outcome.source.target
    fields = dict(
        run_id=run_id,
        detected_at=outcome.collected_at,
        table_id=target.table_id,
        object_name=str(target.table),
    )
    if read.status is Status.VERSION_REGRESSION:
        yield event_record(
            event_type="version_regression",
            first_version=read.head,
            last_version=read.last_version,
            message=outcome.error,
            **fields,
        )
    for gap in read.gaps:
        yield event_record(
            event_type="gap", first_version=gap.first, last_version=gap.last, **fields
        )


def run_collector(
    spark: SparkSession,
    destination: Destination,
    *,
    tables: TableLister,
    parallelism: int = 16,
    history_batch_size: int = 16,
    write_batch_size: int = 10_000,
    compute_type: str = "serverless",
    tracking_tag_name: str = DEFAULT_TRACKING_TAG,
    exclude_catalogs: Sequence[str] = (),
    job_context: JobContext | None = None,
    information_schema: tuple[str, str] = ("system", "information_schema"),
) -> CollectorResult:
    """Discover, read and checkpoint one run. Pass WorkspaceClient().tables as tables.

    Set history_batch_size to one to use only standalone DESCRIBE HISTORY.
    Excluded source catalogs keep their saved commits and checkpoints.
    The write limit bounds each MERGE across all tables, including first loads.
    """
    if min(parallelism, history_batch_size, write_batch_size) < 1:
        raise ValueError("parallelism and batch sizes must be positive")

    ensure_tables(spark, destination)
    run_id = str(uuid4())
    with track_run(
        spark,
        destination,
        run_id=run_id,
        parallelism=parallelism,
        compute_type=compute_type,
        job_context=job_context,
    ) as metrics:
        selection = discover_targets(
            spark,
            destination,
            tables=tables,
            run_id=run_id,
            detected_at=datetime.now(timezone.utc),
            tracking_tag_name=tracking_tag_name,
            exclude_catalogs=exclude_catalogs,
            information_schema=information_schema,
        )
        failures = dict(selection.failures)
        for name, message in failures.items():
            _LOG.warning("Cannot resolve %s: %s", name, message)
            metrics.record_failure(history_reads=0)

        sources = _sources(spark, destination, selection.targets)
        commits: list[tuple[Any, ...]] = []
        states = []
        event_key = COLLECTOR_EVENTS.column_names.index("event_id")
        events = {row[event_key]: row for row in selection.events}

        def read_one(item: tuple[_Source, list[Row] | None]) -> _Outcome:
            return _read(spark, destination, *item)

        with ThreadPoolExecutor(max_workers=parallelism) as pool:
            windows = _windows(spark, sources, pool, parallelism, history_batch_size, metrics)
            outcomes = _parallel(pool, parallelism, read_one, windows)
            for outcome in _verified_outcomes(tables, outcomes, write_batch_size):
                target = outcome.source.target
                states.append(_state(outcome, run_id))
                if outcome.error:
                    failures[target.table] = outcome.error
                if outcome.read is None:
                    metrics.record_failure(history_reads=outcome.attempts)
                    continue
                read = outcome.read
                metrics.record_read(
                    read, collected_at=outcome.collected_at, history_reads=outcome.attempts
                )
                for event in _events(outcome, run_id):
                    events.setdefault(event[event_key], event)
                offset = 0
                while offset < len(read.commits):
                    end = offset + write_batch_size - len(commits)
                    commits.extend(
                        commit_records(
                            read.commits[offset:end],
                            table_id=target.table_id,
                            table=target.table,
                            run_id=run_id,
                            collected_at=outcome.collected_at,
                        )
                    )
                    offset = end
                    if len(commits) == write_batch_size:
                        write(spark, destination, TABLE_COMMITS, commits)
                        commits = []

        if commits:
            write(spark, destination, TABLE_COMMITS, commits)
        # A failed write must never checkpoint a missing commit or event.
        for spec, rows in ((COLLECTOR_EVENTS, list(events.values())), (COLLECTOR_STATE, states)):
            for start in range(0, len(rows), write_batch_size):
                write(spark, destination, spec, rows[start : start + write_batch_size])
    return CollectorResult(run_id, metrics, failures)
