# databricks-history-tracking

Keep the Delta commit history of many tables in one place. Query changes across a schema or catalog long after the source logs expire.

> **Pre-alpha · v0.1 in development.** The Python package can discover tagged Unity Catalog tables, read their history incrementally, check for missing versions and write commits to Delta. The scheduled collector and deployment bundle are still in development.

## Why

`DESCRIBE HISTORY` shows who changed a Delta table, which operation ran and which metrics it recorded. It works one table at a time, and the source log has a retention period of 30 days by default (`delta.logRetentionDuration`).

Saving each commit with its table ID makes it possible to ask “What changed in the sales schema last week?” with a single SQL query. This complements the information available in system tables.

| System table | Scope |
|---|---|
| `system.query.history` | Statement execution on SQL warehouses and serverless compute |
| `system.access.table_lineage` | Reads and writes between source and target tables |
| `system.storage.table_metrics_history` | Changes in table storage size |
| `system.access.audit` | Audit events such as DDL and permission changes |

## Read a table with Spark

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
- **Subsequent reads.** A single `DESCRIBE HISTORY ... LIMIT 1` is enough for an unchanged table. If concurrent writes push older commits out of the result, the reader retries with a larger limit. It raises an error if it exhausts the retry budget.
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

After `ensure_tables`, wrap collection in [`track_run`](src/databricks_history_tracking/core/runs.py) with a fresh `run_id` for each attempt. It writes `RUNNING` before collection and updates the same row when the block exits. A process killed mid-run can leave a `RUNNING` row with no finish time.

The context manager yields a metrics object. Report each table once, after checking any gaps against the destination.

- Use `metrics.record_read(result, collected_at=...)` for a completed read.
- Use `metrics.record_failure(history_reads=...)` for a handled read error.

The final status reflects the outcome of the block.

- `SUCCESS` means the block finished with no table failures.
- `PARTIAL` means the block finished with one or more failed tables, including version regressions. Individual errors belong in `collector_state`.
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

## Limitations

- Commits that expired before they were saved cannot be recovered from the source log.
- The first read brings all available history for one table into driver memory.
- Raw operation parameters can include sensitive predicate values. Restrict access to the destination tables.
- The tests cover local Spark with Delta Lake. Validation on Databricks serverless with Unity Catalog is still pending.

## Roadmap

| Version | Scope |
|---|---|
| v0.1 | Incremental collector, tag configuration, state and event handling, idempotent MERGE, serverless job |
| v0.2 | Choice of serverless compute or a job cluster at deployment, normalized metrics in `table_commits_normalized`, dashboard, alerts and retention |
| v0.3 | `aggregated` mode with hourly metrics in `table_commits_hourly`, predicate redaction and CLI |
| v1.0 | Stable data contract, guaranteed migrations |

## License

Licensed under the [Apache License 2.0](LICENSE).

## Disclaimer

This project is not affiliated with, endorsed by or supported by Databricks.
