"""Entrypoint of the collector Python wheel task."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence

from databricks_history_tracking.collector import run_collector
from databricks_history_tracking.core.runs import JobContext
from databricks_history_tracking.core.store import Destination
from databricks_history_tracking.unity_catalog.targets import validate_exclude_catalogs


def _job_tags(value: str) -> dict[str, str]:
    tags = json.loads(value)
    if not isinstance(tags, dict) or not all(isinstance(v, str) for v in tags.values()):
        raise argparse.ArgumentTypeError("expected a JSON object with string values")
    return tags


def _arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--destination-catalog", required=True)
    parser.add_argument("--destination-schema", required=True)
    parser.add_argument("--tracking-tag-name", required=True)
    parser.add_argument("--exclude-catalogs", type=json.loads, default=[])
    parser.add_argument("--fail-on-partial", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--parallelism", required=True, type=int)
    parser.add_argument("--history-batch-size", required=True, type=int)
    parser.add_argument("--write-batch-size", required=True, type=int)
    parser.add_argument("--workspace-id", required=True)
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--job-run-id", required=True)
    parser.add_argument("--usage-policy-id")
    parser.add_argument("--job-tags", required=True, type=_job_tags)
    args = parser.parse_args(argv)
    try:
        validate_exclude_catalogs(args.exclude_catalogs)
    except ValueError as exc:
        parser.error(str(exc))
    for field in ("workspace_id", "job_id", "job_run_id"):
        if not getattr(args, field).isdecimal():
            parser.error(f"expected a resolved Databricks ID for {field}")
    return args


def main(argv: Sequence[str] | None = None) -> None:
    args = _arguments(argv)

    # Both libraries come from the serverless environment.
    from databricks.sdk import WorkspaceClient
    from pyspark.sql import SparkSession

    result = run_collector(
        SparkSession.builder.getOrCreate(),
        Destination(args.destination_catalog, args.destination_schema),
        tables=WorkspaceClient().tables,
        parallelism=args.parallelism,
        history_batch_size=args.history_batch_size,
        write_batch_size=args.write_batch_size,
        tracking_tag_name=args.tracking_tag_name,
        exclude_catalogs=args.exclude_catalogs,
        job_context=JobContext(
            workspace_id=args.workspace_id,
            job_id=args.job_id,
            job_run_id=args.job_run_id,
            job_tags=args.job_tags,
            usage_policy_id=args.usage_policy_id,
        ),
    )
    print(f"run_id={result.run_id} job_run_id={args.job_run_id} {result.metrics}")
    # Fail the task only after the collector has persisted PARTIAL and the checkpoints.
    if args.fail_on_partial and result.metrics.tables_failed:
        raise RuntimeError(
            f"Collector run {result.run_id} finished with status PARTIAL. "
            f"{result.metrics.tables_failed} of {result.metrics.tables_checked} tables failed. "
            "Check collector_state and the job log."
        )
