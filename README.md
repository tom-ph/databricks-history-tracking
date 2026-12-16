# databricks-history-tracking

Keep the Delta history of your Unity Catalog tables after it expires, and query it in one place.

`DESCRIBE HISTORY` tells you who changed a Delta table, when and how. It works on one table at a time, and by default the history is kept for 30 days. This project deploys a scheduled Databricks job that copies those commits into a central table. You choose which tables to track with Unity Catalog tags.

> **Pre-alpha.** The data contract may change before v1.0. Read the [changelog](CHANGELOG.md) before upgrading.

## How it works

1. **Tag** a catalog, schema or table with `history_tracking = full`.
2. **A daily serverless job** finds the tagged tables and reads the commits added since its last run.
3. **The commits are saved** to a schema you own, together with checkpoints, run results and any gaps found in the history.

The collector reads table metadata and history. It does not read the rows of your tables.

For example, this query lists every `DELETE` on the sales schema in the last 90 days.

```sql
SELECT timestamp, table_name, userName, operationParameters
FROM governance.history.table_commits
WHERE table_catalog = 'main' AND table_schema = 'sales'
  AND operation = 'DELETE'
  AND timestamp >= current_timestamp() - INTERVAL 90 DAYS
ORDER BY timestamp DESC;
```

## Get started

You need a Unity Catalog workspace with serverless compute, a service principal to run the job and a schema for the results.

1. Download the deployment ZIP from [GitHub Releases](https://github.com/tom-ph/databricks-history-tracking/releases).
2. Follow the [installation guide](release/README.md) to prepare permissions, configure the bundle and deploy it.
3. Tag a first schema, run the job and query `table_commits`.

```sql
ALTER SCHEMA main.sales SET TAGS ('history_tracking' = 'full');
```

## Documentation

| Guide | What it covers |
|---|---|
| [Installation](release/README.md) | Prerequisites, permissions, deployment, upgrade and removal |
| [Configuration](docs/configuration.md) | Every bundle parameter, with defaults and accepted values |
| [Selecting tables](docs/selecting-tables.md) | Tags, inheritance, exclusions and how to preview the selection |
| [Data model](docs/data-model.md) | The four tables, their columns and example queries |
| [Operations](docs/operations.md) | Checking runs, handling failures and gaps, uninstalling |
| [Costs and performance](docs/costs.md) | Cost attribution, benchmark results and tuning |
| [How collection works](docs/how-it-works.md) | Incremental reads, recovery guarantees and limitations |
| [Python API](docs/python-api.md) | Running the collector from a notebook or another orchestrator |
| [Development](docs/development.md) | Local setup, tests, packaging and releases |

## Good to know

- Commits that expired before the first run cannot be recovered.
- The saved history can contain user names and values used in query filters. Restrict access to the destination schema.
- By default, if any selected table fails, the job saves the results for the other tables and then fails. [Check the run results](docs/operations.md#check-a-run).

## Roadmap

- **v0.2** focuses on memory and cost measurements, ready-made queries for daily checks, optional expiry of old rows and fewer reads on quiet tables.
- **Later** ideas include hourly aggregated metrics, predicate redaction and a small CLI. v1.0 requires a stable data contract and tested migrations.

## License

Licensed under the [Apache License 2.0](LICENSE). This project is not affiliated with, endorsed by or supported by Databricks.
