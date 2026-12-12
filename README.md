# databricks-history-tracking

Keep the Delta commit history of many tables in one place. Query changes across a schema or catalog long after the source logs expire.

> **Pre-alpha · v0.1 in development.** You can run the Python collector manually. The deployment bundle, scheduled job and validation on Databricks serverless are still pending.

## Why

`DESCRIBE HISTORY` shows who changed a Delta table, which operation ran and which metrics it recorded. It works one table at a time, and the source log has a retention period of 30 days by default (`delta.logRetentionDuration`).

Saving each commit with its table ID makes it possible to ask “What changed in the sales schema last week?” with a single SQL query. This complements the information available in system tables.

| System table | Scope |
|---|---|
| `system.query.history` | Statement execution on SQL warehouses and serverless compute |
| `system.access.table_lineage` | Reads and writes between source and target tables |
| `system.storage.table_metrics_history` | Changes in table storage size |
| `system.access.audit` | Audit events such as DDL and permission changes |

## Run the collector

Install the package in an environment with a Delta-enabled Spark session and the Databricks SDK. Create the destination schema, [tag the source tables](#select-tables-with-unity-catalog-tags) and use the same identity for Spark and the SDK. Run one collector at a time per destination.

```python
from databricks.sdk import WorkspaceClient

from databricks_history_tracking.collector import run_collector
from databricks_history_tracking.core.store import Destination

result = run_collector(
    spark,
    Destination("governance", "history"),
    tables=WorkspaceClient().tables,
    parallelism=8,
    history_batch_size=16,
    write_batch_size=10_000,
)
print(result.run_id, result.metrics)
for table, error in result.failures.items():
    print(table, error)
```

[`run_collector`](src/databricks_history_tracking/collector.py) creates or checks the four destination tables, discovers targets and reads checkpoint columns once for the run. It saves commits first, then events, then state. An interrupted run can safely replay the same commits. A failed table keeps its last successful checkpoint. Unresolved table IDs appear in `result.failures` by name and count toward `PARTIAL` without creating a state row.

### Many small tables

The example shows the defaults. The collector checks every tracked table on each run. Batching reduces SQL requests, but each source still has its own Delta log. We plan to [evaluate ways to skip checks on idle tables](#history-checks-under-consideration).

| Setting | Effect |
|---|---|
| `parallelism` | Up to 8 workers share the work of fetching groups and retrying individual tables. |
| `history_batch_size` | On compatible runtimes, combine up to 16 bounded `DESCRIBE HISTORY` queries with `UNION ALL` in one SQL request. Set to 1 for standalone requests. |
| `write_batch_size` | Merge up to 10,000 rows at a time across tables. An empty batch skips the write. |

For a tracked table, the collector starts with the latest four versions. A grouped request filters out versions older than the checkpoint, so an unchanged table returns one row. An empty result triggers an unfiltered check for a version regression. A new table starts with up to 32 versions in a group. If a window may have missed commits, the collector reads that table again with a larger limit or the full retained history for a first load.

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

- **First read.** The reader returns all commits still in the log. Versions that expired before tracking began are outside the tracked interval.
- **Subsequent reads.** By default the standalone reader uses `DESCRIBE HISTORY ... LIMIT 1`. That covers an unchanged table or one new commit. Set `initial_limit` to reuse a larger first window. If concurrent writes push older commits out of the result, the reader retries with a larger limit. It raises an error if it exhausts the retry budget.
- **Gaps.** For each missing range, `read_table_history` checks `table_commits` for the same `table_id`. It returns only the versions missing from both places. Reads with no gaps skip this lookup.

For example, a run writes versions 101–105 and stops before updating its state from 100. By the next run the source log starts at 104. Versions 101–103 are already in the destination, so the retry reports no gap. If only 101 was saved, the retry reports 102–103. Replaying 104 and 105 is safe because the write matches commits by `(table_id, version)`.

## Data model

`ensure_tables` creates missing tables and checks the `history_tracking.schema_version` property on each one. The [schema definitions](src/databricks_history_tracking/core/schema.py) list the columns, types and keys.

> **Destination schema version 2.** An existing version 1 table stops initialization. For local testing, use a fresh destination schema. Existing data requires a separate migration.

| Table | Content | Write mode |
|---|---|---|
| `table_commits` | History columns, required table ID and three-part name, collection time and run ID | Insert new `(table_id, version)` keys |
| `collector_state` | Last collected version, last success and error details | Upsert by `table_id`, preserving the last successful version and time on errors |
| `collector_events` | Gaps, version regressions and invalid tags, including object type and original tag value | Insert new `event_id` keys |
| `collector_runs` | Status, start and finish times, errors, counts, maximum lag, parallelism and compute type | Upsert by `run_id` |

### Recording a run

`run_collector` uses [`track_run`](src/databricks_history_tracking/core/runs.py) automatically with a fresh `run_id` for each attempt. It writes `RUNNING` before collection and updates the same row when the block exits. A process killed mid-run can leave a `RUNNING` row with no finish time.

If you use the context manager directly, it yields a metrics object. Report each table once, after checking any gaps against the destination.

- Use `metrics.record_read(result, collected_at=...)` for a completed read.
- Use `metrics.record_failure(history_reads=...)` for a handled read error.

The final status reflects the outcome of the block.

- `SUCCESS` means the block finished with no table failures.
- `PARTIAL` means the block finished with one or more failed tables, including version regressions. The collector saves individual errors in `collector_state` when the table ID is available.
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

[`discover_targets`](src/databricks_history_tracking/unity_catalog/targets.py) selects visible Delta tables using the `history_tracking` tag. The most specific valid assignment wins, in order of table, schema and catalog. Use `full` for one row per commit or `disabled` to skip a table. Without a valid assignment, tracking is off.

Values are case-sensitive. An invalid assignment such as `Full` produces an `invalid_tag` event and leaves inheritance intact. A bad schema tag produces one event even if many tables inherit it. The four collector tables in the configured destination are always excluded, including when tagged directly.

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

On every push and pull request, [GitHub Actions](.github/workflows/ci.yml) runs two jobs in parallel. One checks formatting, lint and unit tests. The other runs the Spark and Delta Lake tests on Linux with Java 21. Neither job needs a Databricks workspace.

The package requires Python 3.10 or later. The repository pins Python 3.12 for development with `uv`. Run the unit tests and code checks from the repository root.

```bash
uv sync --locked
uv run pytest tests/unit
uv run ruff check
uv run ruff format --check
```

The integration tests use local Spark and Delta Lake. Use a JDK 17 or 21 on Linux or WSL. The first run downloads the Delta JARs from Maven Central.

```bash
uv run --group spark pytest tests/spark
```

## Benchmarks

The [Databricks benchmark suite](scripts/benchmark/README.md) lives in `scripts/benchmark/`, outside the collector wheel. Its notebook starts in preview mode. It can compare history reads on synthetic Delta tables, replay a day of changes and attribute serverless job usage when billing data is available. The profiles cover 100, 1,000 and 10,000 tables. CI runs only local checks with small fixtures.

## Limitations

- Commits that expired before they were saved cannot be recovered from the source log.
- A first load can bring the full retained history of several tables into driver memory concurrently. Lower `parallelism` to reduce peak memory. The write batch size controls MERGE size only.
- Raw operation parameters can include sensitive predicate values. Restrict access to the destination tables.
- The tests cover local Spark with Delta Lake. Grouped history syntax, throughput and memory use on Databricks serverless with Unity Catalog still need workspace validation.

## Roadmap

| Version | Scope |
|---|---|
| v0.1 | Incremental collector, tag configuration, state and event handling, idempotent MERGE, [daily serverless job](#planned-collection-schedule) |
| v0.2 | Choice of serverless compute or a job cluster at deployment, normalized metrics in `table_commits_normalized`, dashboard, alerts, [optional row expiry and liquid clustering](#planned-history-storage-options) |
| v0.3 | `aggregated` mode with hourly metrics in `table_commits_hourly`, predicate redaction and CLI |
| v1.0 | Stable data contract, guaranteed migrations |

### Planned collection schedule

The v0.1 serverless job will run **once a day at 01:00** in the job's configured time zone by default. Each run will check every tracked table. After the first load, the collector saves only commits newer than each table's checkpoint.

The bundle will let you configure the schedule and time zone. A daily run suits historical analysis. If you need to spot unusual changes sooner, you can schedule hourly runs at the cost of checking every tracked table more often.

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
