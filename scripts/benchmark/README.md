# Delta history benchmarks

Use [run.py](run.py) as a Databricks source notebook. It starts in `preview`. A run creates real managed Delta tables, exercises the collector, checks its output and writes raw JSON records to a volume. The collector wheel contains no benchmark code.

| Path | Purpose |
|---|---|
| `run.py` | Preview a matrix, run it, or reopen a report |
| `worker.py` | Execute one measured run as a separate serverless job |
| `dht_bench/plan.py`, `runner.py` | Profiles, logical time, budgets and trial order |
| `dht_bench/fixtures.py`, `measure.py` | Isolated tables, checkpoint replay, validation and instrumentation |
| `dht_bench/selection.py` | Evaluate alternative table selection without skipping real checks |
| `dht_bench/jobs.py`, `report.py` | Job submission, archive, summaries and optional DBU attribution |
| `tests/unit/`, `tests/spark/` | Local tests that require no workspace credentials |

## First run

1. Build the collector with `uv build --wheel` from the repository root. Put the resulting pure Python wheel in a Unity Catalog volume. Keep the matching repository checkout in a Databricks Git folder. Start a fresh session when changing wheels.
2. Open `scripts/benchmark/run.py` on serverless compute. Run the widget cell, then set the paths and catalog below. Use a dedicated test identity and catalog outside any production collector's scope.
3. Run all cells with `action=preview` and `profile=smoke`. Check the planned measurement count and time budget. Change `action` to `run` and run the last cell. The notebook prints the archive path and displays the report.

| Widget | Example or default |
|---|---|
| `directory` | `/Workspace/Users/me/project/scripts/benchmark` |
| `wheel` | `/Volumes/lab/tools/artifacts/databricks_history_tracking-0.1.0.dev0-py3-none-any.whl` |
| `catalog` | `history_test` |
| `output` | `/Volumes/lab/tools/results/history` |
| `options` | `{}` overrides individual [profile settings](dht_bench/plan.py) |
| `lineage_view` | Optional three-part name of a restricted view for the cadence experiment |
| `billing`, `dbu_price` | `off` by default. Supply your price per DBU for monetary estimates |
| `suite_id` | The printed ID for `action=report` |

The runner needs access to the checkout, read access to the wheel, write access to the results volume and permission to create a schema and manage its tables and views in the test catalog. Serverless job trials also require permission to submit jobs as the same identity. These permissions belong to the benchmark operator. The production collector does not need them for the suite.

**Isolation and cleanup.** Each run creates a new `dht_bench_<uuid>` schema without reusing any existing schema. Synthetic metadata views constrain discovery to the generated tables. ID lookup uses the real SDK listing. The suite never sets catalog tags. It drops the entire temporary schema in a `finally` block, so keep unrelated objects out of it. A hard cancellation or lost session can leave it behind. The setup record identifies the exact schema. The separate results directory survives cleanup.

## Profiles and cost controls

| Profile | Tables | Default measurements | Purpose |
|---|---:|---:|---|
| `smoke` | 100 | 3 | A, B and D on a sparse workload |
| `comparison` | 1,000 | 450 | A–E, 1/4/8/16/32 workers, six workloads, three passes |
| `scale` | 10,000 | 8 | B and D on idle and mixed tables. Override the finalists after comparing them |

Start small. Preparing thousands of tables and replaying checkpoints also incurs compute and storage costs. The `minutes` limit stops new work and sets the remaining timeout for each submitted job. An in-flight Spark action or inline collection and cleanup can run past the deadline. The limit is a time budget, with no guarantee on spend. A stopped suite retains partial measurements and makes no recommendation.

Use `options` to narrow the matrix before scaling up. This example compares two methods in both [serverless performance modes](https://docs.databricks.com/aws/en/compute/serverless/performance-modes) using four separate job runs.

```json
{
  "methods": "BD",
  "workers": [8],
  "modes": ["STANDARD", "PERFORMANCE_OPTIMIZED"],
  "workloads": ["mixed"],
  "repeats": 1,
  "minutes": 90
}
```

| Method | First request on a tracked table |
|---|---|
| A | Original `LIMIT 1` probe followed by another read for any change |
| B | Standalone request reusing the latest four versions |
| C, D, E | Reuse the same window and group up to 4, 16 or 32 tables per request |

The source tables stay fixed during each comparison. Before every trial the runner restores the same prior commits and checkpoints and clears events and run records. It rotates method order across passes. Method A lives only in the measurement adapter and depends on the collector's four-version initial query. The archive counts the physical SQL requests for A, including its extra reads. Failed groups and automatic fallback are reported separately and excluded from recommendations.

The `first` workload starts with an empty destination. `idle` adds no commits, `small` adds 1–4 per table, `mixed` combines quiet and active sources, `busy` adds 5–8 per active source, and `catchup` adds `depth` commits per active source. Use `active_percent` (default 5), `seed`, `tables` and `setup_workers` to control data generation. Setting `padding` above zero replaces inserts with table property changes to widen history records. Compare those separately because the operation type changes.

## Daily versus hourly

The following example performs 25 measurements for one method. Use a small table count first. With `scale`, omit the `tables` override to exercise 10,000 tables.

```json
{"tables": 100, "methods": "B", "workers": [8], "workloads": ["cadence"], "repeats": 1, "minutes": 180}
```

The runner applies 24 deterministic batches, one per logical hour. It measures each hourly collection, restores the start-of-day checkpoint and repeats one daily collection against the exact same final logs. An hourly report row sums a complete day of 24 runs. Time advances with the experiment, so `max_schedule_delay_hours` models scheduling delay separately from observed `max_lag_seconds`.

This workload also scores two strategies while the collector continues to check every table. `adaptive` backs off from one to two, four and finally six logical hours after idle checks. `lineage` looks for newer events in the optional view and checks every table at least every six logical hours. The view must expose `target_table_catalog`, `target_table_schema`, `target_table_name` and `event_time`. Without it the notebook marks lineage unavailable. Actual event delivery follows wall time, so this accelerated replay cannot establish production lineage latency. Review missed changes, pending commits and recovery delay alongside avoided reads.

## Reading the results

The default `INLINE` mode runs in the notebook session. For per-run DBUs choose `STANDARD` or `PERFORMANCE_OPTIMIZED`. Each trial launches [one serverless notebook task](https://databricks-sdk-py.readthedocs.io/en/latest/workspace/jobs/jobs.html) with its own job run ID. The coordinator handles setup, restore and validation separately. The DBUs of the measured job include notebook overhead and exclude the coordinator, synthetic writes, storage and networking.

With access to [billable usage](https://docs.databricks.com/aws/en/admin/system-tables/jobs-cost), set `billing=on` and reopen the same archive with `action=report` after billing data lands. This submits no jobs. Missing usage remains unknown, including days missing any hourly run. Costs use the supplied unit price in its original currency. The 30-day projection applies only to complete daily and hourly observations. Check billing again after any late adjustments.

The archive contains the plan, schema, per-trial metrics, optional selection records and final status. The summary compares medians with A and B at matching worker counts and marks the fastest eligible method and parallelism per mode and workload. The first pass and later passes are separate diagnostics. A pass cannot guarantee a cold cache.

- `elapsed_s` measures the collector call. `job_s` includes job submission and waiting. `history_work_s` sums concurrent request times and can exceed elapsed time. `merge_s` covers MERGE statements.
- `pickle_bytes` estimates Python payload size. Instrumentation adds overhead. `peak_rss_bytes` samples the Python process every 100 ms where available.
- The runner checks actual Delta heads after writes, the complete sequence of commit keys, duplicates, checkpoint values, run IDs and unexpected errors or events. Unexpected changes abort the comparison.

## Local verification

From the repository root, run the isolated tests with the existing development environments.

```bash
uv run python -m pytest scripts/benchmark/tests/unit
uv run --group spark python -m pytest scripts/benchmark/tests/spark
```

The Spark test uses two temporary Delta tables on Linux or WSL. It exercises replay, validation, archiving and cleanup without submitting jobs.
