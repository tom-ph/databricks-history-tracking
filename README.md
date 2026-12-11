# databricks-history-tracking

Keep the Delta commit history of many tables in one place. Query changes across a schema or catalog long after the source logs expire.

> **Pre-alpha · v0.1 in development.** The Python package can read one table incrementally, check for missing versions and write commits to Delta. The scheduled collector, Unity Catalog tag resolution and Databricks deployment bundle are still in development.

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

| Table | Content | Write mode |
|---|---|---|
| `table_commits` | History columns, table ID and name, collection time and run ID | Insert new `(table_id, version)` keys |
| `collector_state` | Last collected version, last success and error details | Upsert by `table_id` |
| `collector_events` | Gaps, version regressions and invalid tags | Insert new `event_id` keys |
| `collector_runs` | Run times, table counts, commits, gaps and history reads | Append |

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

## Planned configuration for v0.1

The Databricks Asset Bundle will install a scheduled serverless job that runs as a service principal. It will select Delta tables using the `history_tracking` tag in Unity Catalog. Setting tags alone has no effect until the collector is available and deployed.

The two supported values planned for v0.1 are `full` (one row per commit) and `disabled` (skip the table). The most specific valid tag wins, in order of table, schema and catalog. Without a valid tag, tracking is off.

For example, the following configuration will track all tables in `main` except those in `staging`, with one table explicitly enabled again.

```sql
ALTER CATALOG main SET TAGS ('history_tracking' = 'full');
ALTER SCHEMA main.staging SET TAGS ('history_tracking' = 'disabled');
ALTER TABLE main.staging.orders SET TAGS ('history_tracking' = 'full');
```

## Local development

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
| v0.2 | Normalized metrics in `table_commits_normalized`, dashboard, alerts and retention |
| v0.3 | `aggregated` mode with hourly metrics in `table_commits_hourly`, predicate redaction and CLI |
| v1.0 | Stable data contract, guaranteed migrations |

## License

Licensed under the [Apache License 2.0](LICENSE).

## Disclaimer

This project is not affiliated with, endorsed by or supported by Databricks.
