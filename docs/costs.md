# Costs and performance

- [Attribute serverless usage](#attribute-serverless-usage)
- [Benchmark results](#benchmark-results)
- [Tuning](#tuning)

## Attribute serverless usage

Two kinds of tags are involved, and they are configured separately.

| Tags | Set by | Where they appear |
|---|---|---|
| Job tags | [`job_tags`](configuration.md#job_tags) | On the Databricks job and in `collector_runs` |
| Billing tags | The policy in [`usage_policy_id`](configuration.md#usage_policy_id) | In `system.billing.usage` |

To group costs by a tag such as `CostCenter`, add it to the usage policy. This query returns the DBUs of each job run.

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

- Only the identity that runs the query needs access to `system.billing.usage`.
- `dbus` is null until the usage records arrive.
- A job run can have several billing records and several collector attempts. The query combines both before joining them.
- Job runs that failed before the first write to `collector_runs` are missing here. Look them up in the billing table by job ID.
- For a cost estimate, apply the [list price](https://docs.databricks.com/aws/en/admin/system-tables/pricing) of each SKU and period before summing.

## Benchmark results

These results come from one run per configuration on 9,900 synthetic Delta tables with a mix of quiet and active tables, on serverless `PERFORMANCE_OPTIMIZED`.

| Configuration | Collector time | Worker DBUs |
|---|---:|---:|
| 16 workers, groups of 16 (default) | 716.5 s | 2.033 |
| 8 workers, groups of 16 | 1,003.2 s | 1.945 |
| 16 workers, groups of 4 (fastest) | 657 s | 2.234 |
| 8 workers, benchmark-only `LIMIT 1` baseline (fewest DBUs) | 1,051 s | 1.849 |

Treat them as a relative comparison.

- The job runs in `STANDARD` mode by default, which has not been measured at this scale.
- The collector has since added a check of table IDs after each read. Its cost is not included.
- First loads and long histories behave differently from this daily workload.
- DBUs include the benchmark notebook and exclude its coordinator.

To measure your own workload, use the [benchmark suite](../scripts/benchmark/README.md).

## Tuning

Every run checks all tracked tables, so cost depends mostly on the number of tables and on the schedule.

| Goal | Change |
|---|---|
| Lower cost | Run less often with [`quartz_cron_expression`](configuration.md#quartz_cron_expression), within the log retention of your tables |
| Shorter runs | Set [`serverless_performance_mode`](configuration.md#serverless_performance_mode) to `PERFORMANCE_OPTIMIZED`. It usually costs more |
| Less memory on a first load | Lower [`parallelism`](configuration.md#parallelism), then [`write_batch_size`](configuration.md#write_batch_size). Tagging a few schemas at a time also helps |
| Isolate problems with grouped reads | Set [`history_batch_size`](configuration.md#history_batch_size) to `1` |
