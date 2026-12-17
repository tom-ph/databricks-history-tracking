# Databricks History Tracking

[![CI](https://github.com/tom-ph/databricks-history-tracking/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/tom-ph/databricks-history-tracking/actions/workflows/ci.yml)
[![GitHub release](https://img.shields.io/github/v/release/tom-ph/databricks-history-tracking?label=release)](https://github.com/tom-ph/databricks-history-tracking/releases/latest)
[![PyPI](https://img.shields.io/pypi/v/databricks-history-tracking)](https://pypi.org/project/databricks-history-tracking/)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776AB)](https://github.com/tom-ph/databricks-history-tracking/blob/main/pyproject.toml)
[![Apache License 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)](https://github.com/tom-ph/databricks-history-tracking/blob/main/LICENSE)

**Keep Delta commit history beyond the default 30 days. Query it across tables with a single SQL statement.**

[`DESCRIBE HISTORY`](https://docs.databricks.com/aws/en/tables/history) covers one Delta table at a time. Use Unity Catalog tags to select tables and collect their commit history in a central Delta table you own.

> **Pre-alpha.** The data contract may change before v1.0. Read the [changelog](https://github.com/tom-ph/databricks-history-tracking/blob/main/CHANGELOG.md) before upgrading.

## One bundle, one job, four Delta tables

The [deployment ZIP](https://github.com/tom-ph/databricks-history-tracking/releases) contains a self-contained Databricks bundle with the prebuilt collector, the job definition and an example configuration. You can deploy it without cloning the repository, building a wheel or writing a notebook.

Use the [bundle configuration](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/configuration.md) to set the service principal, job permissions, job tags, schedule and time zone. You can also select a serverless usage policy for cost attribution and customize the Unity Catalog tag used to select tables.

1. **Deploy the bundle.** It creates one serverless job in your Databricks workspace.
2. **Run the job.** On its first run, the job creates [four Delta tables](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/data-model.md) in your existing destination schema and collects all available history for the selected tables.
3. **Enable the schedule.** The job runs daily at 01:00 Europe/Berlin by default. It saves new commits to `table_commits`, updates checkpoints in `collector_state`, records issues in `collector_events` and logs each run in `collector_runs`.

## Key features

- **Select tables by tag.** Track a whole catalog or schema and override the selection on individual tables.
- **Resume after interruptions.** Each table has its own checkpoint. Retries skip commits already saved, even if a run stopped before updating the checkpoint.
- **Follow renames.** History follows the Unity Catalog table ID. A new table that reuses an old name gets a separate history.
- **Detect gaps.** Once tracking starts, the collector reports ranges of versions that expired before it could save them.
- **Monitor each run.** Check failures, lag and commit counts, and [attribute serverless usage](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/costs.md#attribute-serverless-usage) by job run.

> [!TIP]
> **Tested on 9,900 synthetic Delta tables.** We compared 15 configurations on Databricks serverless compute in Performance Optimized mode. With 16 workers processing groups of 16 tables, the collector completed an incremental run in **about 12 minutes**. The worker job used **2.03 DBUs**.
>
> [Benchmark results, methodology and limitations →](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/costs.md#benchmark-results)

## How it works

The job checks Unity Catalog tags on every run. Tag another schema and the next run picks it up automatically, without a redeploy. The collector reads metadata and history without scanning the rows in your source tables.

<details open>
<summary>Data flow and destination tables · <a href="https://github.com/tom-ph/databricks-history-tracking#how-it-works">View on GitHub</a></summary>

```mermaid
flowchart LR
    tags["Unity Catalog tags"] -->|Select tables| collector["Serverless collector"]
    tables["Delta tables"] -->|DESCRIBE HISTORY| collector
    subgraph destination["Your destination schema"]
        commits["table_commits · Commit history"]
        state["collector_state · Checkpoints"]
        events["collector_events · Gaps and invalid tags"]
        runs["collector_runs · Run results"]
    end
    collector --> commits
    collector --> state
    collector --> events
    collector --> runs
```

</details>

## Explore your Delta history with SQL

These queries use the history collected so far in `governance.history`.

<details open>
<summary><strong>Which operations ran across the sales schema in the last 7 days?</strong></summary>

```sql
SELECT operation, COUNT(*) AS commits, COUNT(DISTINCT table_id) AS tables_affected
FROM governance.history.table_commits
WHERE table_catalog = 'main' AND table_schema = 'sales'
  AND timestamp >= current_timestamp() - INTERVAL 7 DAYS
GROUP BY operation
ORDER BY commits DESC;
```

</details>

<details>
<summary><strong>Who ran <code>DELETE</code> in the last 90 days?</strong></summary>

```sql
SELECT timestamp, table_name, version, userName, job.jobName AS job_name
FROM governance.history.table_commits
WHERE table_catalog = 'main' AND table_schema = 'sales'
  AND operation = 'DELETE'
  AND timestamp >= current_timestamp() - INTERVAL 90 DAYS
ORDER BY timestamp DESC;
```

</details>

<details>
<summary><strong>Which tables haven't changed in the last 30 days?</strong></summary>

Look for tables with no recorded commits in that period. For a daily schedule, include only tables that passed their latest check within the last two days.

```sql
SELECT s.table_catalog, s.table_schema, s.table_name, s.last_success_at AS last_checked
FROM governance.history.collector_state s
LEFT ANTI JOIN governance.history.table_commits c
  ON c.table_id = s.table_id
 AND c.timestamp >= current_timestamp() - INTERVAL 30 DAYS
WHERE s.consecutive_failures = 0
  AND s.last_success_at >= current_timestamp() - INTERVAL 2 DAYS;
```

</details>

<details>
<summary><strong>Which tables have multiple writers?</strong></summary>

Count distinct user and service principal IDs across common data changes in the last 30 days. Grouping by table ID keeps a renamed table's history together.

```sql
SELECT MAX_BY(CONCAT_WS('.', table_catalog, table_schema, table_name), version) AS table_name,
       COUNT(DISTINCT userId) AS writers, SORT_ARRAY(COLLECT_SET(userName)) AS writer_names
FROM governance.history.table_commits
WHERE timestamp >= current_timestamp() - INTERVAL 30 DAYS
  AND operation IN ('WRITE', 'MERGE', 'UPDATE', 'DELETE', 'COPY INTO', 'STREAMING UPDATE')
  AND userId IS NOT NULL
GROUP BY table_id
HAVING COUNT(DISTINCT userId) > 1
ORDER BY writers DESC;
```

</details>

<details>
<summary><strong>Which jobs write the most data?</strong></summary>

Rank jobs by the bytes they wrote in the last 30 days. The totals cover only commits that report both a job ID and the [`numOutputBytes` metric](https://docs.databricks.com/aws/en/tables/history-schema#operation-metrics).

```sql
SELECT job.jobId AS job_id, MAX_BY(job.jobName, timestamp) AS job_name,
       SUM(TRY_CAST(operationMetrics['numOutputBytes'] AS BIGINT)) AS bytes_written
FROM governance.history.table_commits
WHERE timestamp >= current_timestamp() - INTERVAL 30 DAYS
  AND job.jobId IS NOT NULL
GROUP BY job.jobId
HAVING bytes_written IS NOT NULL
ORDER BY bytes_written DESC
LIMIT 10;
```

</details>

## Get started

### Scheduled job on Databricks

You need a Unity Catalog workspace with serverless compute, a service principal to run the job and a schema for the results.

1. Download and extract the deployment ZIP from [GitHub Releases](https://github.com/tom-ph/databricks-history-tracking/releases).
2. Follow the [installation guide](https://github.com/tom-ph/databricks-history-tracking/blob/main/release/README.md) to grant permissions, install the deployment tools and configure the bundle.
3. Tag a catalog or a schema to track its Delta tables.

```sql
-- Track just the sales schema
ALTER SCHEMA main.sales SET TAGS ('history_tracking' = 'full');

-- Or track the entire catalog instead
-- ALTER CATALOG main SET TAGS ('history_tracking' = 'full');
```

From the extracted directory, deploy the bundle and start the first run for the `dev` target.

```bash
databricks bundle deploy -t dev
databricks bundle run -t dev collector
```

The example configuration starts with the schedule paused. [Check the results](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/operations.md#check-a-run), then set `"pause_status": "UNPAUSED"` in `variable-overrides.json` and run `databricks bundle deploy -t dev` again to enable daily collection.

### Notebooks and custom jobs

```bash
pip install databricks-history-tracking
```

Use the [Python API](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/python-api.md) to run the collector on compute that provides Spark, Delta Lake and the Databricks SDK. Installing the package alone does not schedule a job.

## Documentation

| Guide | What it covers |
|---|---|
| [Installation](https://github.com/tom-ph/databricks-history-tracking/blob/main/release/README.md) | Prerequisites, permissions, deployment, upgrade and removal |
| [Configuration](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/configuration.md) | Every bundle parameter, with defaults and accepted values |
| [Selecting tables](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/selecting-tables.md) | Tags, inheritance, exclusions and how to preview the selection |
| [Data model](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/data-model.md) | The four tables, their columns and example queries |
| [Operations](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/operations.md) | Checking runs, handling failures and gaps, uninstalling |
| [Costs and performance](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/costs.md) | Cost attribution, benchmark results and tuning |
| [How collection works](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/how-it-works.md) | Incremental reads, recovery guarantees and limitations |
| [Python API](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/python-api.md) | Running the collector from a notebook or another orchestrator |
| [Development](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/development.md) | Local setup, tests, packaging and releases |

## Good to know

- Collection starts with the history still available. Expired commits cannot be recovered, and saving commit metadata does not extend Delta time travel.
- The saved history can contain user names and values used in query filters. Restrict access to the destination schema.
- By default, if any selected table fails, the job saves the results for the other tables and then fails. [Check the run results](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/operations.md#check-a-run).

## Roadmap

This roadmap reflects our current plans. Features and target versions may change as the project evolves.

### v0.2 — Table properties and monitoring

- **Table properties history.** Track changes to selected Delta settings, such as log retention and Change Data Feed, and see when the collector first observed each change.
- **Dashboard and SQL alerts.** Monitor writes, deletes, table freshness and gaps in the collected history. Use ready-made queries to check which tables entered or left the daily collection.
- **Deployment options.** Choose serverless or a job cluster and configure retention and liquid clustering for `table_commits`.

### v0.3 — Schema evolution and privacy

- **Schema evolution tracking.** See which columns were added or removed and how their types and nullability changed over time.
- **Privacy controls.** Optionally redact sensitive values in query filters before saving commit history.
- **Hourly summaries and CLI.** Aggregate frequent commits by table and hour, and check the latest run from the command line.

### v1.0 — Stable data contract

Publish a stable schema for the collector tables, with tested migrations and documented procedures for upgrading and restoring collected history.

## License

Licensed under the [Apache License 2.0](https://github.com/tom-ph/databricks-history-tracking/blob/main/LICENSE). This project is not affiliated with, endorsed by or supported by Databricks.
