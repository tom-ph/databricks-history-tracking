# Data model

The first run creates four Delta tables in the destination schema.

| Table | One row per | Use it to |
|---|---|---|
| [`table_commits`](#table_commits) | Commit | Query the history of the tracked tables |
| [`collector_state`](#collector_state) | Tracked table | See the last version collected and current errors |
| [`collector_events`](#collector_events) | Detected problem | Find gaps and invalid tags |
| [`collector_runs`](#collector_runs) | Collector run | Check the outcome and volume of each run |

The definitions live in [schema.py](../src/databricks_history_tracking/core/schema.py).

**Time zones.** Databricks stores all [`TIMESTAMP`](https://docs.databricks.com/aws/en/sql/language-manual/data-types/timestamp-type) values in UTC and displays them in the SQL session's time zone. To view them in UTC, run `SET TIME ZONE 'UTC'` before your query. The bundle's [`timezone_id`](configuration.md#timezone_id) only controls the job schedule.

## `table_commits`

The key is `(table_id, version)`, so repeating a run does not create duplicates.

| Columns | Content |
|---|---|
| `table_id` | Unity Catalog ID of the table. It does not change when the table is renamed |
| `table_catalog`, `table_schema`, `table_name` | Name of the table when the commit was collected |
| `version`, `timestamp`, `userId`, `userName`, `operation`, `operationParameters`, `job`, `notebook`, `clusterId`, `readVersion`, `isolationLevel`, `isBlindAppend`, `operationMetrics`, `userMetadata`, `engineInfo` | The [columns of `DESCRIBE HISTORY`](https://docs.databricks.com/aws/en/tables/history) |
| `collected_at` | When the collector read the commit |
| `run_id` | Collector run that read the commit |

`operationParameters` can contain values used in query filters. Restrict access to the table.

## `collector_state`

| Columns | Content |
|---|---|
| `table_id`, `table_catalog`, `table_schema`, `table_name` | The tracked table |
| `last_version` | Checkpoint: the newest version collected |
| `last_success_at` | Last successful read |
| `last_error` | Error of the last read, if it failed |
| `consecutive_failures` | Failed reads since the last success |
| `updated_at`, `run_id` | When and by which run the row was last written |

A failed read does not change `last_version` or `last_success_at`.

## `collector_events`

| `event_type` | Meaning | Versions |
|---|---|---|
| `gap` | Commits are missing from both the source log and `table_commits` | `first_version` to `last_version` are missing |
| `version_regression` | The source log ends before the version already collected | `first_version` is the newest version in the log, `last_version` is the checkpoint |
| `invalid_tag` | A tracking tag has an unsupported value, stored in `tag_value` | Empty |

`object_type` and `object_name` identify the catalog, schema or table. `table_id` is set for tables when available. `detected_at` and `run_id` refer to the first detection. The same event is recorded once.

## `collector_runs`

| Columns | Content |
|---|---|
| `run_id`, `collector_version` | Run and version of the collector |
| `status`, `error_message` | [Outcome](operations.md#check-a-run) and error, if the whole run failed |
| `started_at`, `finished_at` | Start and end of the run |
| `tables_checked` | Sum of the next three columns |
| `tables_up_to_date`, `tables_collected`, `tables_failed` | Tables without new commits, with new commits and not read |
| `commits_collected`, `gaps_detected` | Commits read and gaps found |
| `history_reads` | SQL requests for history, including retries. A group of tables counts as one |
| `max_lag_seconds` | Longest delay between a commit and its collection |
| `parallelism`, `compute_type` | Configuration of the run |
| `workspace_id`, `job_id`, `job_run_id`, `usage_policy_id`, `job_tags` | Job details for [cost attribution](costs.md#attribute-serverless-usage). Empty when the collector runs outside the job |

## Example queries

The most active tables in the last seven days:

```sql
SELECT table_catalog, table_schema, table_name, COUNT(*) AS commits
FROM governance.history.table_commits
WHERE timestamp >= current_timestamp() - INTERVAL 7 DAYS
GROUP BY ALL
ORDER BY commits DESC
LIMIT 20;
```

Everything that changed in one schema:

```sql
SELECT timestamp, table_name, version, operation, userName, operationMetrics
FROM governance.history.table_commits
WHERE table_catalog = 'main' AND table_schema = 'sales'
ORDER BY timestamp DESC;
```

To monitor the collector itself, see [operations](operations.md#check-a-run).

## Schema version

Each table stores a `history_tracking.schema_version` property. This release uses version 3. A run stops before collecting anything if a table has another version.

## Related system tables

The history complements these [Databricks system tables](https://docs.databricks.com/aws/en/admin/system-tables/).

| System table | Scope |
|---|---|
| `system.query.history` | Statements on SQL warehouses and serverless compute |
| `system.access.table_lineage` | Reads and writes between tables |
| `system.access.audit` | Audit events such as DDL and permission changes |
| `system.storage.table_metrics_history` | Changes in table storage size |
