# databricks-history-tracking

Collect the Delta history of every table in a Unity Catalog metastore into one place, with long-term retention, configured through Unity Catalog tags.

> **Status: design phase.** Nothing described below is implemented yet. This README describes the intended behavior.

## Why

`DESCRIBE HISTORY` tells you what happened to a Delta table: who wrote to it, with which operation, how many rows were inserted, updated or deleted. But:

- it works on one table at a time, so you cannot ask "what happened in this schema last week?";
- the history expires after 30 days by default (`delta.logRetentionDuration`);
- no system table exposes per-commit operation metrics across all tables:

| System table | What it does not cover |
|---|---|
| `system.query.history` | Only SQL warehouses and serverless compute. One row per statement, not per commit. The written table is not a column. |
| `system.access.table_lineage` | Who writes to a table, not how much. |
| `system.storage.table_metrics_history` | Storage size, not operations. |
| `system.access.audit` | DDL and permission events, no data metrics. |

This project fills that gap. It lets you:

- query the full history of a schema or catalog with one SQL statement;
- rank tables by rows or bytes written in the last week;
- get an alert when a table loses more than N rows in a day;
- detect operations that wipe or rewrite a table (TRUNCATE, overwrite, REPLACE);
- keep the history for as long as you need.

## How it works

1. **You configure it with tags.** Set a `history_tracking` tag on a catalog, schema or table. Tables inherit the most specific tag, as with Predictive Optimization.
2. **A serverless job collects the history incrementally.** It checks each tracked table with `DESCRIBE HISTORY ... LIMIT 1` and reads only the commits it has not seen yet.
3. **Commits land in tables you own.** A raw table, a normalized view with uniform metrics, and an hourly table for high-frequency tables.
4. **A dashboard and SQL alerts are installed with it.**

## Quick start

> TODO: installation is not available yet.

The project will be deployed as a Databricks Asset Bundle:

```bash
# Planned
git clone https://github.com/<owner>/databricks-history-tracking.git
cd databricks-history-tracking
databricks bundle deploy --target prod --var="destination_catalog=governance"
```

Enable tracking for a whole catalog, except one schema:

```sql
ALTER CATALOG main SET TAGS ('history_tracking' = 'full');
ALTER SCHEMA  main.staging SET TAGS ('history_tracking' = 'disabled');
```

## Configuration

### Tracking modes

| Tag value | Behavior |
|---|---|
| `full` | One row per commit |
| `aggregated` | One row per table per hour. For tables written in micro-batches. |
| `disabled` | The table is not tracked |

A table with no `history_tracking` tag anywhere in its hierarchy is not tracked: tracking is opt-in.

### Inheritance

The most specific tag wins: table, then schema, then catalog.

```sql
ALTER CATALOG main SET TAGS ('history_tracking' = 'full');
ALTER TABLE   main.events.clickstream SET TAGS ('history_tracking' = 'aggregated');
```

Here every table in `main` is tracked in `full` mode, except `main.events.clickstream`, which is tracked in `aggregated` mode.

To control who can disable tracking, use governed tags to restrict who can assign the `disabled` value.

### Installation settings

> TODO: destination catalog and schema, schedule, retention, predicate redaction.

## Data model

| Table | Content |
|---|---|
| `table_commits` | Raw history: the `DESCRIBE HISTORY` columns plus `table_id`, `table_catalog`, `table_schema`, `table_name`. Append-only. |
| `table_commits_normalized` | Uniform metrics across operations: `rows_inserted`, `rows_updated`, `rows_deleted`, `bytes_added`, `bytes_removed`, `is_data_rewrite`, `is_maintenance`. |
| `table_commits_hourly` | One row per table per hour, for tables in `aggregated` mode. |
| `collector_state` | Last collected version and last error for each table. |
| `collector_runs` | One row per run: tables checked, skipped and failed, duration, lag. |
| `collector_events` | Gaps in the history and other events that need attention. |

> TODO: full column reference.

### Gaps

If a table's history expired before the collector read it, the collector records a `gap` event with the missing versions instead of silently skipping them.

## Example queries

Full history of a schema:

```sql
SELECT *
FROM governance.history.table_commits
WHERE table_catalog = 'main' AND table_schema = 'sales'
ORDER BY timestamp DESC;
```

Top 20 tables by rows inserted in the last 7 days:

```sql
SELECT table_catalog, table_schema, table_name,
       SUM(rows_inserted) AS rows_inserted,
       SUM(bytes_added)   AS bytes_added
FROM governance.history.table_commits_normalized
WHERE timestamp >= current_timestamp() - INTERVAL 7 DAYS
GROUP BY ALL
ORDER BY rows_inserted DESC
LIMIT 20;
```

Tables with more than 1000 deleted rows in the last 24 hours:

```sql
SELECT table_catalog, table_schema, table_name,
       SUM(rows_deleted) AS rows_deleted
FROM governance.history.table_commits_normalized
WHERE timestamp >= current_timestamp() - INTERVAL 1 DAY
GROUP BY ALL
HAVING SUM(rows_deleted) > 1000;
```

## Requirements

- A Databricks workspace with Unity Catalog
- Serverless jobs
- A service principal to run the collector

> TODO: minimum privileges for the service principal.

## Limitations

- **Latency:** data arrives with a delay equal to the job schedule, not in real time.
- **Rows removed by overwrite and TRUNCATE are not counted.** The file statistics of managed tables are not accessible. These operations are flagged with `is_data_rewrite`, without a row count.
- **History lost while the job is down cannot be recovered.** If the collector does not run for longer than a table's log retention, the missing commits are reported as `gap` events.

## Roadmap

| Version | Scope |
|---|---|
| v0.1 | Incremental collector, tag configuration, state table, idempotent MERGE |
| v0.2 | Normalized view, dashboard, alerts |
| v0.3 | `aggregated` mode, predicate redaction, CLI |
| v1.0 | Stable data contract, guaranteed migrations |

## Contributing

> TODO

## License

Licensed under the [Apache License 2.0](LICENSE).

## Disclaimer

This project is not affiliated with, endorsed by or supported by Databricks.
