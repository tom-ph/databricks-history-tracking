# Delta history benchmarks

Deploy this directory as its own bundle or [run the notebook interactively](#interactive-notebook). Both start in `preview`. An explicit `action=run` creates real managed Delta tables, exercises the collector, checks its output and writes raw JSON records to a volume. The collector wheel contains no benchmark code.

| Path | Purpose |
|---|---|
| [databricks.yml](databricks.yml) | Build the collector wheel and deploy two unscheduled serverless jobs |
| `run.py` | Preview a matrix, run it, or reopen a report |
| `worker.py` | Execute one measured run as a separate serverless job |
| `dht_bench/plan.py`, `runner.py` | Profiles, logical time, budgets and trial order |
| `dht_bench/fixtures.py`, `measure.py` | Isolated tables, checkpoint replay, validation and instrumentation |
| `dht_bench/selection.py` | Evaluate alternative table selection without skipping real checks |
| `dht_bench/jobs.py`, `report.py` | Job submission, archive, summaries and optional DBU attribution |
| `tests/unit/`, `tests/spark/` | Local tests that require no workspace credentials |

## Deploy the benchmark bundle

Use a checkout of the full project, uv and Databricks CLI 1.17.0 or later. Authenticate to a serverless-enabled test workspace. Run the following commands **from `scripts/benchmark/`**. The bundle at the repository root deploys the daily collector separately.

The benchmark bundle builds the wheel from the project two directories up. It installs the same build in both [serverless job environments](https://docs.databricks.com/aws/en/compute/serverless/dependencies/) and syncs `run.py`, `worker.py` and `dht_bench/*.py` as workspace files. It requires no Git folder, GitHub credentials or manual wheel upload.

### Prepare a test schema

Use an **existing catalog**. The benchmark never creates a catalog. Pick a schema dedicated to the tests or [create one](https://docs.databricks.com/aws/en/schemas/create-schema) once, for example in `main`.

```sql
CREATE SCHEMA main.history_benchmark;
```

Only the identity creating the schema needs `CREATE SCHEMA` on the catalog. If an administrator already provided the schema, skip the SQL step. By default the jobs run as their creator. For a pre-created schema give that identity `USE CATALOG` on the catalog and [`USE SCHEMA` and `CREATE TABLE`](https://docs.databricks.com/aws/en/views/create-views) on the schema. It also needs to create and run jobs, read the deployed files and read and write the results volume. Only enable billing if it can read `system.billing.usage`.

Keep the test schema outside the daily collector's scope. If it inherits `history_tracking=full` from the catalog, ask the tag owner to set `history_tracking=disabled` on this schema before testing. Use the collector's configured tag name if it differs. The benchmark uses its own synthetic metadata views.

### Configure the bundle

Create `scripts/benchmark/.databricks/bundle/dev/variable-overrides.json` in your checkout. The directory is ignored by Git. Set `catalog` and `schema` separately. Set `output` to a directory in an existing writable Unity Catalog volume, which can be in another schema.

```json
{
  "catalog": "main",
  "schema": "history_benchmark",
  "output": "/Volumes/main/tools/results/history"
}
```

The optional `job_tags` map replaces all default tags on both jobs. The defaults are `application=databricks-history-tracking`, `component=benchmark`, `environment=dev` and `managed_by=databricks-bundle`. Use `{}` to clear them. For separate billing tags, select an existing [serverless usage policy](https://docs.databricks.com/aws/en/admin/usage/budget-policies) with `usage_policy_id`. If omitted, workspace defaults can apply. The daily collector's overrides are independent.

```json
{
  "catalog": "main",
  "schema": "history_benchmark",
  "output": "/Volumes/main/tools/results/history",
  "job_tags": {"CostCenter": "0042", "Workload": "benchmark"},
  "usage_policy_id": "<benchmark-policy-id>"
}
```

```bash
databricks bundle validate --strict -t dev
databricks bundle plan -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev benchmark
```

The last command starts the coordinator in `preview` with the `smoke` profile. Preview uses serverless compute to show the target catalog and schema, plan, required schema objects and time budget. It creates no tables and starts no workers. The deployment itself schedules nothing.

Redeploy this bundle to apply the retry settings. The coordinator and workers disable task retries, timeout retries and [serverless auto-optimization](https://learn.microsoft.com/en-us/azure/databricks/jobs/run-serverless-jobs#configure-serverless-compute-auto-optimization-to-disallow-retries). The same settings apply to one-time workers submitted from the interactive notebook. A new suite repeats data preparation.

### Run a smoke test

Choose **one** of these commands. Each starts a new suite with 100 synthetic tables. The first runs all three trials inside the coordinator. The second runs the worker once per trial for separate DBU attribution.

```bash
databricks bundle run -t dev --params "action=run,profile=smoke,mode=INLINE" benchmark
databricks bundle run -t dev --params "action=run,profile=smoke,mode=STANDARD" benchmark
```

Save the returned `suite_id`. To read an existing archive with billing after the usage records arrive, replace the example ID and run the coordinator again.

```bash
databricks bundle run -t dev --params "action=report,billing=on,suite_id=<suite-id>" benchmark
```

Only start `benchmark` directly. It supplies the temporary schema and trial settings to `benchmark_worker`. To customize several dimensions, use the job's `options` parameter in the Jobs UI with one of the JSON examples below. An explicit `options.modes` list takes precedence over `mode`.

If a trial fails validation, reopen its archive with `action=report` and the original `suite_id`. Check `validation_error` for count mismatches and compare `groups` with `standalone` to see how many individual reads followed grouped requests. To retest only method D, start a fresh smoke run with `options={"methods":"D"}` and the same `mode`. This creates a fresh set of 100 tables and runs one measured trial.

## Interactive notebook

1. Build the collector with `uv build --wheel` from the repository root. Put the resulting pure Python wheel in a Unity Catalog volume. Copy the matching notebooks and `dht_bench/` to a workspace folder or use a Databricks Git folder. Start a fresh session when changing wheels.
2. Open `scripts/benchmark/run.py` on serverless compute. Run the widget cell, then set the paths, existing catalog and [test schema](#prepare-a-test-schema) below.
3. Run all cells with `action=preview` and `profile=smoke`. Check the planned measurement count and time budget. Change `action` to `run` and run the last cell. The notebook prints the archive path and displays the report.

| Widget | Example or default |
|---|---|
| `directory` | `/Workspace/Users/me/project/scripts/benchmark` |
| `wheel` | `/Volumes/lab/tools/artifacts/databricks_history_tracking-0.1.0.dev0-py3-none-any.whl` |
| `catalog` | `main` |
| `schema` | `history_benchmark` for an existing test schema, empty for an automatically created temporary schema |
| `output` | `/Volumes/main/tools/results/history` |
| `mode` | `INLINE`, `STANDARD` or `PERFORMANCE_OPTIMIZED` |
| `options` | `{}` overrides individual [profile settings](dht_bench/plan.py) |
| `lineage_view` | Optional three-part name of a restricted view for the cadence experiment |
| `billing`, `dbu_price` | `off` by default. Supply your price per DBU for monetary estimates |
| `suite_id` | The printed ID for `action=report` |

Leave `worker_job_id`, `coordinator_job_id` and `coordinator_run_id` empty for interactive use. The operator needs access to the workspace files and wheel. Separate trials in this mode submit one-time jobs as the operator. The bundle's tags and policy apply only to its deployed jobs.

## Test data

**With `schema` set**, the schema must exist. Before creating any objects, `run` counts visible persistent tables and views in the schema and checks that the suite fits. Reserve the schema for one suite at a time. Hidden objects and concurrent writes can still cause quota errors. A conflicting name stops the suite. Cleanup keeps the schema and drops only tables and views created by the suite. Leave those objects in place until cleanup finishes.

**With `schema` omitted or empty**, the runner needs `CREATE SCHEMA` on the existing catalog. It creates a new `dht_bench_<uuid>` schema per suite and drops it with `CASCADE` at the end. Keep unrelated objects out of this temporary schema.

In both modes, synthetic metadata views limit discovery to generated tables and the SDK lists real table IDs. The suite never sets catalog tags. Cleanup runs even when a test fails or its budget expires. A hard cancellation or lost session can leave objects behind. The archive's setup record contains `schema` and `temporary_schema`. The output directory survives cleanup.

## Profiles and cost controls

| Profile | Tables | Default measurements | Purpose |
|---|---:|---:|---|
| `smoke` | 100 | 3 | A, B and D on a sparse workload |
| `comparison` | 1,000 | 450 | A–E, 1/4/8/16/32 workers, six workloads, three passes |
| `scale` | 9,900 | 8 | B and D on idle and mixed tables. Override the finalists after comparing them |

Both `preview` and `run` reject plans exceeding the [Unity Catalog limit of 10,000 tables per schema](https://learn.microsoft.com/en-us/azure/databricks/resources/limits). In addition to the source tables, count four collector tables and four discovery views. Any workload other than `first` needs two reusable snapshot tables. Including `cadence` adds two more for the daily checkpoint. Methods, worker counts and repeats share these objects.

For example, set `profile=scale`, `mode=PERFORMANCE_OPTIMIZED` and the following `options` for 15 measurements on 9,900 sources. The suite needs 9,910 schema objects in total. Check `action=preview` before selecting `action=run`.

```json
{"methods":"ABCDE","workers":[4,8,16],"workloads":["mixed"],"repeats":1,"minutes":540}
```

Start small. Preparing thousands of tables and replaying checkpoints also incurs compute and storage costs. The `minutes` limit stops new work and sets the remaining timeout for each submitted job. An in-flight Spark action or inline collection and cleanup can run past the deadline. The limit is a time budget, with no guarantee on spend. A stopped suite retains partial measurements and makes no recommendation.

If a worker finishes but validation times out or raises an error, the archive keeps its metrics and job run ID with `validation=incomplete` and `eligible=false`. The report shows the interruption in `validation_error` and excludes that trial from recommendations. Budget exhaustion stops the suite. Other validation exceptions fail it.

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

The following example performs 25 measurements for one method. Use a small table count first. With `scale`, omit the `tables` override to exercise 9,900 tables.

```json
{"tables": 100, "methods": "B", "workers": [8], "workloads": ["cadence"], "repeats": 1, "minutes": 180}
```

The runner applies 24 deterministic batches, one per logical hour. It measures each hourly collection, restores the start-of-day checkpoint and repeats one daily collection against the exact same final logs. An hourly report row sums a complete day of 24 runs. Time advances with the experiment, so `max_schedule_delay_hours` models scheduling delay separately from observed `max_lag_seconds`.

This workload also scores two strategies while the collector continues to check every table. `adaptive` backs off from one to two, four and finally six logical hours after idle checks. `lineage` looks for newer events in the optional view and checks every table at least every six logical hours. The view must expose `target_table_catalog`, `target_table_schema`, `target_table_name` and `event_time`. Without it the notebook marks lineage unavailable. Actual event delivery follows wall time, so this accelerated replay cannot establish production lineage latency. Review missed changes, pending commits and recovery delay alongside avoided reads.

## Reading the results

The default `INLINE` mode runs in the coordinator session. For per-run DBUs choose `STANDARD` or `PERFORMANCE_OPTIMIZED`. The bundle uses [Jobs `run_now`](https://databricks-sdk-py.readthedocs.io/en/latest/workspace/jobs/jobs.html#databricks.sdk.service.jobs.JobsAPI.run_now) to select the performance target for each worker run. The archive records coordinator IDs in the plan and worker IDs on the individual trials. The DBUs of each worker include notebook overhead and exclude the coordinator, setup, synthetic writes, validation, storage and networking.

With access to [billable usage](https://docs.databricks.com/aws/en/admin/system-tables/jobs-cost), set `billing=on` and reopen the same archive with `action=report`. The report starts no workers. If the billing query fails, the report includes an availability note. Otherwise, each comparison of worker runs has a `billing_status`.

| Status | Meaning | Reported usage |
|---|---|---|
| `missing` | No matching usage is available. | DBUs and costs remain unknown. |
| `partial` | At least one run or interval is missing, or coverage cannot be verified. | `provisional_dbus` sums all usage published so far across the observed runs. Cost estimates remain empty. |
| `complete` | Published intervals cover every worker from start to finish, including all 24 runs of an hourly comparison. | `dbus` is the median total per pass. The supplied unit price enables cost estimates and, for daily and hourly comparisons, a 30-day projection. |

Coverage uses the worker start and end times. For older archives it uses the wider submission and wait interval when available. Coverage can be complete before all billing adjustments arrive. Reopen the report to pick up later records.

The archive contains the plan, schema, per-trial metrics, optional selection records and final status. The summary compares medians with A and B at matching worker counts and marks the fastest eligible method and parallelism per mode and workload. The first pass and later passes are separate diagnostics. A pass cannot guarantee a cold cache.

- `elapsed_s` measures the collector call. `job_s` includes job submission and waiting. `history_work_s` sums concurrent request times and can exceed elapsed time. `merge_s` covers MERGE statements.
- `pickle_bytes` estimates Python payload size. Instrumentation adds overhead. `peak_rss_bytes` samples the Python process every 100 ms where available.
- The runner checks actual Delta heads after writes, the complete sequence of commit keys, duplicates, checkpoint values, run IDs and unexpected errors or events. Unexpected changes abort the comparison.

## Local verification

From the repository root, run the isolated tests with the existing development environments.

```bash
uv run python -m pytest scripts/benchmark/tests/unit
uv run --group spark python -m pytest scripts/benchmark/tests/spark
uv run pytest tests/bundle/test_benchmark.py
```

The Spark test uses two temporary Delta tables on Linux or WSL. It exercises replay, validation, archiving and cleanup without submitting jobs.
