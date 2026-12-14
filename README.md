# databricks-history-tracking

Keep the Delta commit history of many tables in one place. Query changes across a schema or catalog long after the source logs expire.

> **Pre-alpha · v0.1 in development.** The collector passed [benchmarks on Databricks serverless](#benchmarks). We still need to verify the daily job's deployment, its service principal's Unity Catalog permissions and billing attribution.

## Why

`DESCRIBE HISTORY` shows who changed a Delta table, which operation ran and which metrics it recorded. It works one table at a time, and the source log has a retention period of 30 days by default (`delta.logRetentionDuration`).

Saving each commit with its table ID makes it possible to ask “What changed in the sales schema last week?” with a single SQL query. This complements the information available in system tables.

| System table | Scope |
|---|---|
| `system.query.history` | Statement execution on SQL warehouses and serverless compute |
| `system.access.table_lineage` | Reads and writes between source and target tables |
| `system.storage.table_metrics_history` | Changes in table storage size |
| `system.access.audit` | Audit events such as DDL and permission changes |

## Deploy the daily serverless job

The [bundle](databricks.yml) builds the wheel and deploys [one job](resources/collector.job.yml) running as a service principal. It checks every tracked table daily at **01:00 Europe/Berlin** on serverless Standard, with one active run at a time. The first run creates the four tables in an existing schema. Use a separate destination for each deployment.

### Prepare access

- **Deployer.** Install [uv](https://docs.astral.sh/uv/) and [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) 1.17.0 or later. Authenticate to a serverless-enabled workspace. Use an identity that can create jobs, upload the wheel and [run jobs as the service principal](https://docs.databricks.com/aws/en/dev-tools/bundles/run-as). Ensure the service principal can read the uploaded wheel.
- **Sources.** Start with `USE CATALOG`, `USE SCHEMA` and `SELECT` on the intended source tables for the service principal. Check visibility using the [discovery preview](#select-tables-with-unity-catalog-tags). [Information schema](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-information-schema) filters results by privilege. Have a tag owner apply the tracking tags. The collector only reads them.
- **Destination.** Create the destination schema and grant the service principal `USE CATALOG`, `USE SCHEMA` and `CREATE TABLE` there. For existing destination tables, ensure it can also `SELECT` and `MODIFY` them. Check the [schema version](#data-model) before upgrading.
- **Billing.** Give the deploying identity permission to select the chosen [serverless usage policy](https://docs.databricks.com/aws/en/admin/usage/budget-policies) and check the assignment for the run identity. Only the analyst running the [DBU query](#attribute-serverless-usage) needs access to `system.billing.usage`.

### Configure and deploy

Run `uv sync --locked` from the repository root to install the local bundle tooling. Create `.databricks/bundle/dev/variable-overrides.json` with your own values. This directory is ignored by Git.

```json
{
  "service_principal_application_id": "<application-id>",
  "destination_catalog": "governance",
  "destination_schema": "history"
}
```

[Tag the sources](#select-tables-with-unity-catalog-tags) and check the scope before starting the job. A catalog tagged `full` includes all its visible Delta tables unless overridden. The first load collects their entire retained history.

```bash
databricks bundle validate --strict -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev collector
```

The last command starts an optional immediate run. The schedule is active on deployment. Set `"pause_status": "PAUSED"` to start with manual runs only. To change the schedule, edit the overrides and redeploy to the same target. For example, `"quartz_cron_expression": "0 0 * * * ?"` runs hourly. Use `timezone_id` for the time zone. More frequent runs check every tracked table more often while preserving the same checkpoints.

The same file accepts [collection settings](#many-small-tables) for `parallelism` (16), `history_batch_size` (16) and `write_batch_size` (10,000).

### Uninstall the collector

**Uninstalling deletes the four destination tables by default**, including saved history and checkpoints. Use `uninstall_keep_tables` to preserve `table_commits`, `collector_state`, `collector_events` and `collector_runs` for a later deployment.

Run these commands from the repository root with the same target, CLI profile and bundle variables you used to deploy. The [bundle scripts](databricks.yml) run locally using uv and your CLI credentials. The caller needs permission to remove the bundle and, for the default cleanup, to read and delete its managed Delta tables. Use a dedicated destination for each deployment. Pause the schedule and let active runs finish before removing the collector.

Preview the workspace, job and table actions first. Add `--profile <name>` to each command if you deployed with a named profile.

```bash
databricks bundle run -t dev uninstall_preview
```

Choose **one** of the following commands. Review the plan and type the target name when prompted.

```bash
# Remove the collector and delete its four destination tables
databricks bundle run -t dev uninstall

# Remove the collector and keep its tables
databricks bundle run -t dev uninstall_keep_tables
```

The script checks the deployed job's destination and refuses to proceed during an active run. It uses `databricks bundle destroy` to remove the selected deployment's resources and files. The current bundle owns one scheduled job. The separate benchmark bundle, source tables and tags, destination schema, unrelated tables, service principal and usage policy remain in place.

The default cleanup skips absent tables. Each existing table must be a managed Delta table with schema version 3 and the expected column names and types. Missing or incompatible metadata stops the uninstall before bundle removal. The script rechecks the planned tables after interactive confirmation and verifies each table's identity and schema again immediately before deletion. If a deletion fails or a table has been replaced, it stops and lists the remaining names for manual review. A failed bundle removal stops all table deletions. Use `uninstall_keep_tables` to remove the bundle without any table API calls.

For unattended use, run [the underlying script](scripts/uninstall.py) directly with `--yes` to skip confirmation. It accepts `--keep-tables` and `--dry-run`.

### Configure tags and cost attribution

| Setting | Default | Purpose |
|---|---|---|
| `tracking_tag_name` | `history_tracking` | Unity Catalog key for selecting sources at catalog, schema and table level |
| `job_tags` | `application=databricks-history-tracking`, `component=collector`, `environment=<target>`, `managed_by=databricks-bundle` | Labels on the Databricks job |
| `usage_policy_id` | Omitted | Existing serverless usage policy whose tags appear in billing |
| `require_usage_policy` | `"false"` in `dev`, `"true"` in `prod` | Reject validation and deployment if the policy ID is missing |

Use `.databricks/bundle/prod/variable-overrides.json` and `-t prod` for production. The following example replaces **all** default tag keys and values. Use `"job_tags": {}` to clear the job tags. Keep values as strings and keep sensitive data out of tags.

```json
{
  "service_principal_application_id": "<application-id>",
  "destination_catalog": "governance",
  "destination_schema": "history_prod",
  "tracking_tag_name": "corp_history",
  "usage_policy_id": "<serverless-usage-policy-id>",
  "job_tags": {
    "CostCenter": "0042",
    "Team": "Data Platform",
    "Stage": "PROD"
  }
}
```

The [deployment code](resources/cost_tags.py) copies the resolved job tags and explicit policy ID into the wheel arguments. The collector needs no Jobs API call to read them. Your administrator manages the policy's billing tags separately. If finance groups spend by `CostCenter`, put that key on the policy too. When the bundle omits a policy ID, Databricks can apply a default policy. The recorded ID stays null in that case.

### Attribute serverless usage

Databricks can emit [several billing records per job run](https://docs.databricks.com/aws/en/admin/system-tables/serverless-billing). This query combines the collector attempts for each job run before joining the [billing records](https://docs.databricks.com/aws/en/admin/system-tables/billing). It includes billing corrections and keeps runs with missing usage visible. Replace `CostCenter` with a tag key from your policy.

```sql
WITH attempts AS (
  SELECT workspace_id, job_id, job_run_id, collect_set(run_id) AS collector_run_ids
  FROM governance.history.collector_runs
  WHERE job_run_id IS NOT NULL
  GROUP BY workspace_id, job_id, job_run_id
), billed AS (
  SELECT workspace_id, usage_metadata.job_id AS job_id,
         usage_metadata.job_run_id AS job_run_id,
         collect_set(custom_tags['CostCenter']) AS cost_centers,
         sum(usage_quantity) AS dbus
  FROM system.billing.usage
  WHERE usage_unit = 'DBU' AND usage_metadata.job_run_id IS NOT NULL
  GROUP BY workspace_id, usage_metadata.job_id, usage_metadata.job_run_id
)
SELECT workspace_id, job_id, job_run_id, collector_run_ids, cost_centers, dbus
FROM attempts LEFT JOIN billed USING (workspace_id, job_id, job_run_id);
```

Null DBUs mean no matching usage is available yet. Failures before the first `collector_runs` write must be checked directly in billing by job ID. To estimate list cost, apply the [list price](https://docs.databricks.com/aws/en/admin/system-tables/pricing) for each SKU and usage interval before summing.

## Run the collector manually

Install the package in an environment with a Delta-enabled Spark session and the Databricks SDK. Create the destination schema, [tag the source tables](#select-tables-with-unity-catalog-tags) and use the same identity for Spark and the SDK. Run one collector at a time per destination.

```python
from databricks.sdk import WorkspaceClient

from databricks_history_tracking.collector import run_collector
from databricks_history_tracking.core.store import Destination

result = run_collector(
    spark,
    Destination("governance", "history"),
    tables=WorkspaceClient().tables,
    parallelism=16,
    history_batch_size=16,
    write_batch_size=10_000,
)
print(result.run_id, result.metrics)
for table, error in result.failures.items():
    print(table, error)
```

[`run_collector`](src/databricks_history_tracking/collector.py) creates or checks the four destination tables, discovers targets and reads checkpoint columns once for the run. It saves commits first, then events, then state. An interrupted run can safely replay the same commits. A failed table keeps its last successful checkpoint. Unresolved table IDs appear in `result.failures` by name and count toward `PARTIAL` without creating a state row.

History queries use table names. After reading history, the collector checks each name against its Unity Catalog ID again before saving any of that table's commits. A changed, missing or ambiguous ID causes the collector to discard that read, keep the previous checkpoint and report `PARTIAL`. The next run discovers the current names and IDs. Avoid swapping names during collection. A swap reversed between the two checks can go undetected.

### Many small tables

The example shows the defaults. The collector checks every tracked table on each run. Batching reduces SQL requests, but each source still has its own Delta log. We plan to [evaluate ways to skip checks on idle tables](#history-checks-under-consideration).

| Setting | Effect |
|---|---|
| `parallelism` | Up to 16 workers share the work of fetching groups and retrying individual tables. |
| `history_batch_size` | On compatible runtimes, combine up to 16 bounded `DESCRIBE HISTORY` queries with `UNION ALL` in one SQL request. Set to 1 for standalone requests. |
| `write_batch_size` | Merge up to 10,000 rows at a time. Also controls how many reads are grouped for ID verification. |

The collector verifies a batch when it reaches `write_batch_size` commits or tables, or at the end of the run. Each batch needs one additional paginated listing per represented schema. A single table's history stays together for verification even when it needs multiple MERGEs. Smaller batches can increase the number of listings.

For a tracked table, the collector starts with the latest four versions. A grouped request filters out versions older than the checkpoint, so an unchanged table returns one row. An empty result triggers an unfiltered check for a version regression. A new table starts with up to 32 versions in a group.

The collector checks that each grouped result contains every version from the checkpoint plus one (or zero on first load) through the newest version returned. If any version is missing, even in a short result, the collector reads that table individually before reporting a gap or advancing the checkpoint. The retry uses a larger limit for tracked tables and the full retained history for new tables.

The first group tests SQL support. A syntax error switches the run to standalone reads, as happens with local Delta Lake. Other group errors trigger individual retries for that group, so one inaccessible table does not block the rest. `collector_runs.history_reads` counts SQL requests, including failed attempts and retries. A successful group counts once, regardless of how many logs it reads.

## Read a single table with Spark

The [Spark reader](src/databricks_history_tracking/core/history.py) takes an existing Delta-enabled Spark session, the source table's stable ID and its last saved version. The destination schema must already exist.

```python
from databricks_history_tracking.core.history import read_table_history
from databricks_history_tracking.core.sql import TableName
from databricks_history_tracking.core.store import Destination, ensure_tables


def read_orders(spark, table_id, last_version=None):
    destination = Destination("governance", "history")
    ensure_tables(spark, destination)
    return read_table_history(
        spark,
        TableName("main", "sales", "orders"),
        table_id=table_id,
        last_version=last_version,
        destination=destination,
    )
```

The reader returns commits in ascending version order. The caller handles persistence. Save the commits with `commit_records` and `write`, record any gaps, then advance the state to the returned `last_version`. The [Spark tests](tests/spark/test_history.py) show how to read and write commits.

### Incremental reads and recovery

- **First read.** The reader returns all commits still in the log. If the oldest version is above zero and there is no checkpoint, it checks for earlier commits already saved under the same ID. Only versions before the earliest known commit are outside the tracked interval.
- **Subsequent reads.** By default the standalone reader uses `DESCRIBE HISTORY ... LIMIT 1`. That covers an unchanged table or one new commit. Set `initial_limit` to reuse a larger first window. If concurrent writes push older commits out of the result, the reader retries with a larger limit. It raises an error if it exhausts the retry budget.
- **Gaps.** For each missing range, `read_table_history` checks `table_commits` for the same `table_id`. It returns only the versions missing from both places. Incremental reads with no gaps skip this lookup.

If a first load saves versions 0–1 and stops before its first checkpoint, a retry whose source log starts at version 5 reports a gap for 2–4. A newly tracked table with the same retained history and no saved commits starts at 5 without a gap.

For example, a run writes versions 101–105 and stops before updating its state from 100. By the next run the source log starts at 104. Versions 101–103 are already in the destination, so the retry reports no gap. If only 101 was saved, the retry reports 102–103. Replaying 104 and 105 is safe because the write matches commits by `(table_id, version)`.

## Data model

`ensure_tables` creates missing tables and checks the `history_tracking.schema_version` property on each one. If `table_commits` is missing while `collector_state` contains any non-null checkpoint, initialization stops before creating a run. Restore the matching history and checkpoints before retrying. To start over, use a fresh destination schema. The [schema definitions](src/databricks_history_tracking/core/schema.py) list the columns, types and keys.

> **Destination schema version 3.** Initialization stops on earlier versions. Use a fresh schema or [upgrade version 2](#upgrade-from-schema-version-2). Version 1 needs a separate migration.

| Table | Content | Write mode |
|---|---|---|
| `table_commits` | History columns, required table ID and three-part name, collection time and run ID | Insert new `(table_id, version)` keys |
| `collector_state` | Last collected version, last success and error details | Upsert by `table_id`, preserving the last successful version and time on errors |
| `collector_events` | Gaps, version regressions and invalid tags, including object type and original tag value | Insert new `event_id` keys |
| `collector_runs` | Status, times, errors, counts, maximum lag, parallelism, compute type, job identifiers, policy ID and job tags | Upsert by `run_id` |

### Upgrade from schema version 2

Pause collection and wait for active runs to finish. Verify all four tables have version 2. As the destination owner, adjust the names below and run the statements once. Existing rows keep null job metadata. Resume with the new wheel after all four properties are updated.

```sql
ALTER TABLE governance.history.collector_runs ADD COLUMNS (
  workspace_id STRING, job_id STRING, job_run_id STRING,
  usage_policy_id STRING, job_tags MAP<STRING, STRING>
);
ALTER TABLE governance.history.table_commits SET TBLPROPERTIES ('history_tracking.schema_version' = '3');
ALTER TABLE governance.history.collector_state SET TBLPROPERTIES ('history_tracking.schema_version' = '3');
ALTER TABLE governance.history.collector_events SET TBLPROPERTIES ('history_tracking.schema_version' = '3');
ALTER TABLE governance.history.collector_runs SET TBLPROPERTIES ('history_tracking.schema_version' = '3');
```

### Recording a run

`run_collector` uses [`track_run`](src/databricks_history_tracking/core/runs.py) automatically with a fresh `run_id` for each attempt. It writes `RUNNING` before collection and updates the same row when the block exits. A process killed mid-run can leave a `RUNNING` row with no finish time.

The job passes [Databricks identifiers](https://docs.databricks.com/aws/en/jobs/dynamic-value-references) as strings. Retries can share `workspace_id`, `job_id` and `job_run_id`. Each attempt records the deployment snapshot of `job_tags` and the explicit `usage_policy_id`. All five fields are null for manual Python calls without `job_context`.

If you use the context manager directly, it yields a metrics object. Report each table once, after checking any gaps against the destination.

- Use `metrics.record_read(result, collected_at=...)` for a completed read.
- Use `metrics.record_failure(history_reads=...)` for a handled read error.

The final status reflects the outcome of the block.

- `SUCCESS` means the block finished with no table failures.
- `PARTIAL` means the block finished with one or more failed tables, including version regressions. The job still succeeds. The collector saves individual errors in `collector_state` when the table ID is available.
- `FAILED` means an exception escaped the block. The tracker records `error_message` and re-raises the exception.

The maximum lag is the longest delay in whole seconds between a commit and its collection, including the first load. It stays null when no commit timestamp is available. Run duration is `finished_at - started_at`.

Use [`event_record`](src/databricks_history_tracking/core/events.py) to derive a stable ID from the affected table and version range, or from the tagged object and its original tag value. Replaying a write preserves the first detection time and run ID.

## Example queries

To inspect every recorded change in the sales schema, query the raw commits.

```sql
SELECT *
FROM governance.history.table_commits
WHERE table_catalog = 'main' AND table_schema = 'sales'
ORDER BY timestamp DESC;
```

To find the most active tables in the last seven days, count commits by table ID.

```sql
SELECT table_id, COUNT(*) AS commits, MAX(timestamp) AS last_commit
FROM governance.history.table_commits
WHERE timestamp >= current_timestamp() - INTERVAL 7 DAYS
GROUP BY table_id
ORDER BY commits DESC
LIMIT 20;
```

## Select tables with Unity Catalog tags

[`discover_targets`](src/databricks_history_tracking/unity_catalog/targets.py) selects visible Delta tables using the `history_tracking` tag by default. To use another key, set `tracking_tag_name` in the bundle or pass it to `run_collector` and `discover_targets`. The most specific valid assignment wins, in order of table, schema and catalog. Use `full` for one row per commit or `disabled` to skip a table. Without a valid assignment, tracking is off.

Values are case-sensitive. An invalid assignment such as `Full` produces an `invalid_tag` event and leaves inheritance intact. A bad schema tag produces one event even if many tables inherit it. The four collector tables in the configured destination are always excluded, including when tagged directly.

For an enabled table, the collector keys an invalid table tag by its Unity Catalog ID. If discovery cannot resolve the ID, the run reports `PARTIAL` and defers the event. The next successful lookup records the assignment once if it is still invalid. Invalid tags on catalogs, schemas and disabled tables use the object's qualified name.

This example enables collection for `main`, excludes `staging` and opts `main.staging.orders` back in.

```sql
ALTER CATALOG main SET TAGS ('history_tracking' = 'full');
ALTER SCHEMA main.staging SET TAGS ('history_tracking' = 'disabled');
ALTER TABLE main.staging.orders SET TAGS ('history_tracking' = 'full');
```

To preview the selection, pass a Spark session and the tables service from the Databricks SDK. Use the same identity for both.

```python
from datetime import datetime, timezone
from uuid import uuid4

from databricks.sdk import WorkspaceClient

from databricks_history_tracking.core.store import Destination
from databricks_history_tracking.unity_catalog.targets import discover_targets

selection = discover_targets(
    spark,
    Destination("governance", "history"),
    tables=WorkspaceClient().tables,
    run_id=str(uuid4()),
    detected_at=datetime.now(timezone.utc),
)
for target in selection.targets:
    print(target.table, target.table_id, target.mode.value)
for table, error in selection.failures.items():
    print(table, error)
```

Discovery reads the three tag levels in one SQL query and requests a paginated table listing for each enabled schema. Tables with unresolved IDs appear in `selection.failures` under their qualified names. The caller can write `selection.events` to `collector_events` with the same run ID. Discovery itself reads metadata only.

## Local development

On every push and pull request, [GitHub Actions](.github/workflows/ci.yml) runs two jobs in parallel. One checks formatting, lint, unit tests, the built wheel and bundle configuration. The other runs the Spark and Delta Lake tests on Linux with Java 21. Neither job needs a Databricks workspace.

The package requires Python 3.10 or later. The repository pins Python 3.12 for development with `uv`. Run the unit tests and code checks from the repository root.

```bash
uv sync --locked
uv run pytest tests/unit
uv run ruff check
uv run ruff format --check
```

To check the wheel entry point, schedules, policy requirement and tag overrides, install the Databricks CLI and run the offline bundle tests. They build a fresh wheel in a temporary directory and use a local HTTP server.

```bash
uv run pytest tests/bundle
```

The integration tests use local Spark and Delta Lake. Use a JDK 17 or 21 on Linux or WSL. The first run downloads the Delta JARs from Maven Central.

```bash
uv run --group spark pytest tests/spark
```

### Changelog

Describe what users gain or need to do differently since the last published release. Cover behavior, configuration, deployment requirements and the data contract. Internal refactoring, tests, CI and internal documentation do not need fragments.

Add, edit or remove the relevant fragment in the same commit as the change. Use a unique filename such as `changelog.d/+collector-uninstall.added.md` and a short English Markdown note without a leading bullet.

- Use `added` for a new feature. Until it ships, fold fixes and refinements into that note. If the feature is withdrawn before release, delete the note.
- Use `fixed`, `changed` or `removed` only for behavior present in a previous release. For changes to a published data contract, use `changed` and link to any required migration.
- Use `deprecated` for deprecation notices and `security` for security updates.

For pull requests targeting `main`, the CI run summary shows the pending release notes as they would appear after merging.

To preview the release notes locally, run Towncrier from the repository root. Replace `0.1.0` with the target version.

```bash
uv run towncrier build --draft --version 0.1.0
```

To prepare a release, update the version and consolidate the fragments into `CHANGELOG.md`. Replace `0.1.0` with the target version.

```bash
uv version 0.1.0
uv run towncrier build --yes --version 0.1.0
```

Review the generated notes and fragment deletions. Commit them with `pyproject.toml` and `uv.lock`, then tag the release commit `v0.1.0`.

## Benchmarks

The [benchmark suite](scripts/benchmark/README.md#deploy-the-benchmark-bundle) has a separate [bundle](scripts/benchmark/databricks.yml). Deploy it from `scripts/benchmark/` to build the collector wheel locally and upload the benchmark notebooks and modules to the workspace. Neither job needs GitHub access. Both are unscheduled and have their own cost settings, independent of the daily collector.

Use an existing catalog and [prepare a test schema](scripts/benchmark/README.md#prepare-a-test-schema). Set `schema` to reuse it across runs. Leaving it empty lets the benchmark create a temporary schema per suite.

The default action previews three measurements on 100 synthetic tables. An explicit `action=run` creates the test data. The suite can compare history reads on 100, 1,000 or 9,900 tables, replay a day of changes and attribute serverless usage per trial. CI runs local checks with small fixtures.

We ran the [scale example](scripts/benchmark/README.md#profiles-and-cost-controls) on Databricks serverless (`PERFORMANCE_OPTIMIZED`) with 9,900 synthetic Delta tables in Unity Catalog. All 15 configurations passed the commit and checkpoint checks for the `mixed` workload. All nine configurations that grouped `DESCRIBE HISTORY` queries with `UNION ALL` completed without group errors. The collector still rechecked individual tables when a group returned incomplete history.

Billing records covered all 15 trials. With the current defaults (D16, `parallelism=16`, `history_batch_size=16`), the collector took 716.5 seconds and the worker job used 2.033 DBUs. Compared with 8 workers and the same group size, D16 took 28.6% less time and used 4.5% more DBUs.

The fastest trial used 16 workers and groups of 4 tables, taking 657 seconds and consuming 2.234 DBUs. The benchmark-only `LIMIT 1` baseline with 8 workers used the fewest DBUs (1.849) and took 1,051 seconds. DBU figures include worker notebook overhead and exclude the coordinator.

## Limitations

- Commits that expired before they were saved cannot be recovered from the source log.
- A first load can bring the full retained history of several tables into driver memory concurrently. Lower `parallelism` to reduce concurrent reads and `write_batch_size` to buffer fewer results for verification. A single history can exceed this batch size.
- Raw operation parameters can include sensitive predicate values. Restrict access to the destination tables.
- The scale benchmark ran each configuration once, before the collector added the post-read ID check. Its timings and DBU figures exclude the extra Unity Catalog listings. Throughput, usage and peak Python memory may differ on serverless Standard, during first loads or when catching up on long histories.

## Roadmap

| Version | Scope |
|---|---|
| v0.1 | Incremental collector, tag configuration, state and event handling, idempotent MERGE, [daily serverless job](#deploy-the-daily-serverless-job) |
| v0.2 | Choice of serverless compute or a job cluster with configurable cluster tags, normalized metrics in `table_commits_normalized`, dashboard, alerts, [optional row expiry and liquid clustering](#planned-history-storage-options) |
| v0.3 | `aggregated` mode with hourly metrics in `table_commits_hourly`, predicate redaction and CLI |
| v1.0 | Stable data contract, guaranteed migrations |

### Planned history storage options

The v0.2 plan includes two independent options for the destination table `table_commits`.

- **Row expiry** will be off by default. You can set how many days to keep each row from `collected_at`, the recorded collection time. This gives backfilled commits the full retention period. Expiry leaves collector checkpoints and source Delta logs untouched.
- **Liquid clustering** will become configurable. The current collector uses fixed keys `(table_id, timestamp)`. With the new option enabled, the initial key will be `collected_at`. Where supported, [automatic liquid clustering](https://docs.databricks.com/aws/en/tables/automatic-liquid-clustering) can then adapt the keys to query patterns. Otherwise, `collected_at` will remain the fixed key on tables that support liquid clustering.

### History checks under consideration

We plan to compare two strategies against checking every tracked table on every run (`all`). These names describe benchmark scenarios. Neither strategy is available as a job setting or a `history_tracking` tag value.

| Strategy | Which tables to check | Trade-off |
|---|---|---|
| `adaptive` | Use previously collected commits to check active tables more often and idle tables less often. | Requires no additional permissions. The first commit after a quiet period may take longer to appear. |
| `lineage` | Prioritize recent write targets from a restricted view of [Unity Catalog table lineage](https://docs.databricks.com/aws/en/admin/system-tables/lineage). | The service principal needs access to the view. Lineage events can arrive late or be missing. |

Both strategies would still discover tags on every run, check new and previously failed tables immediately, and revisit every tracked table within a bounded interval. A skipped check would leave the checkpoint unchanged. The benchmark would compare reads avoided and collection delay against a full check before we decide whether to ship either strategy.

## License

Licensed under the [Apache License 2.0](LICENSE).

## Disclaimer

This project is not affiliated with, endorsed by or supported by Databricks.
