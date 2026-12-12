"""Persist a collector run and its final metrics under one run ID."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from importlib.metadata import version
from typing import TYPE_CHECKING, Any

from databricks_history_tracking.core.incremental import Status, TableRead
from databricks_history_tracking.core.schema import COLLECTOR_RUNS
from databricks_history_tracking.core.store import Destination, write

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


@dataclass(frozen=True)
class JobContext:
    """Databricks job identifiers and deployment settings for one attempt."""

    workspace_id: str
    job_id: str
    job_run_id: str
    job_tags: dict[str, str]
    usage_policy_id: str | None = None


@dataclass
class RunMetrics:
    """Accumulate each table's result once, as the collector receives it."""

    tables_up_to_date: int = 0
    tables_collected: int = 0
    tables_failed: int = 0
    commits_collected: int = 0
    gaps_detected: int = 0
    history_reads: int = 0
    max_lag_seconds: int | None = None

    @property
    def tables_checked(self) -> int:
        return self.tables_up_to_date + self.tables_collected + self.tables_failed

    def record_failure(self, *, history_reads: int) -> None:
        """Count a failed table, including any history queries it attempted."""
        self.tables_failed += 1
        self.history_reads += history_reads

    def record_read(
        self, read: TableRead[Any], *, collected_at: datetime, history_reads: int | None = None
    ) -> None:
        """Count a verified read. Exclude any shared request already counted for its batch."""
        requests = read.reads if history_reads is None else history_reads
        if read.status is Status.VERSION_REGRESSION:
            self.record_failure(history_reads=requests)
            return
        self.history_reads += requests
        if read.status is Status.UP_TO_DATE:
            self.tables_up_to_date += 1
            return
        self.tables_collected += 1
        self.commits_collected += len(read.commits)
        self.gaps_detected += len(read.gaps)
        collected = collected_at.timestamp()
        for commit in read.commits:
            timestamp = getattr(commit, "timestamp", None)
            if timestamp is not None:
                delay = int(collected - timestamp.timestamp())
                self.max_lag_seconds = max(self.max_lag_seconds or 0, delay)


@contextmanager
def track_run(
    spark: SparkSession,
    destination: Destination,
    *,
    run_id: str,
    parallelism: int,
    compute_type: str = "serverless",
    job_context: JobContext | None = None,
) -> Iterator[RunMetrics]:
    """Track one attempt after ensure_tables. Use a fresh run_id for each attempt.

    Handled table failures produce PARTIAL. An exception escaping the block
    produces FAILED and is re-raised. An abrupt process exit leaves RUNNING.
    """
    metrics = RunMetrics()
    started_at = datetime.now(timezone.utc)
    collector_version = version("databricks-history-tracking")
    job_fields = asdict(job_context) if job_context is not None else {}

    def save(status: str, error_message: str | None = None) -> None:
        running = status == "RUNNING"
        row = COLLECTOR_RUNS.record(
            run_id=run_id,
            collector_version=collector_version,
            compute_type=compute_type,
            parallelism=parallelism,
            started_at=started_at,
            finished_at=None if running else datetime.now(timezone.utc),
            status=status,
            error_message=error_message,
            tables_checked=None if running else metrics.tables_checked,
            **job_fields,
            **({} if running else asdict(metrics)),
        )
        write(spark, destination, COLLECTOR_RUNS, [row])

    save("RUNNING")
    try:
        yield metrics
    except Exception as exc:
        try:
            save("FAILED", f"{type(exc).__name__}: {exc}")
        except Exception:
            logging.getLogger(__name__).exception("Could not mark run %s as failed", run_id)
        raise
    else:
        save("PARTIAL" if metrics.tables_failed else "SUCCESS")
