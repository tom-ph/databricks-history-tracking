# Operations

The queries on this page use `governance.history` as the destination.

## Check a run

```sql
SELECT started_at, status, tables_checked, tables_failed, commits_collected, gaps_detected, error_message
FROM governance.history.collector_runs
ORDER BY started_at DESC
LIMIT 10;
```

| Status | Meaning | Databricks job |
|---|---|---|
| `SUCCESS` | Every selected table was read | Succeeds |
| `PARTIAL` | At least one table failed. The collector saved the other results | Fails by default. Succeeds with [`fail_on_partial`](configuration.md#fail_on_partial) set to `false` |
| `FAILED` | The run stopped with an error | Fails |
| `RUNNING` | The run is active, or its process was killed | |

**A successful job does not prove that every table is covered.** An empty selection or a gap in an otherwise successful read does not fail the job. Check `gaps_detected` and look for unexpected drops in `tables_checked`, for example after a change of permissions or tags.

A run that stops before it can write its row appears only in the Databricks job history.

To receive an email when the job fails, set [`notification_emails`](configuration.md#notification_emails). If Databricks retries the task, each attempt gets its own `run_id`. [Job notifications](https://docs.databricks.com/aws/en/jobs/notifications) reflect the final outcome.

## Failed tables

```sql
SELECT table_catalog, table_schema, table_name, consecutive_failures, last_success_at, last_error
FROM governance.history.collector_state
WHERE consecutive_failures > 0
ORDER BY consecutive_failures DESC;
```

A failed table keeps its checkpoint, and the next run tries again. Fix the cause before the missing commits expire from the source log. The most common cause is a missing privilege.

If a table has no ID that the service principal can read, it counts in `tables_failed` but has no row here. The job log shows its name.

## Gaps and invalid tags

```sql
SELECT detected_at, event_type, object_name, first_version, last_version, tag_value
FROM governance.history.collector_events
ORDER BY detected_at DESC;
```

- **`gap`**: those commits expired before they were collected and cannot be recovered. Run the job more often, or increase `delta.logRetentionDuration` on the source table.
- **`version_regression`**: the source log ends before the saved checkpoint. The collector keeps the checkpoint and counts the table as failed. Check what happened to the source table.
- **`invalid_tag`**: correct the [tag value](selecting-tables.md#tag-values).

## The history table is missing

If `table_commits` is missing but `collector_state` still has checkpoints, the run stops. Recreating an empty history would hide the loss. Restore the matching `table_commits` and `collector_state`, or start again in a new destination schema.

## Upgrade

Follow the [installation guide](../release/README.md#upgrade). The collector resumes from the saved checkpoints.

## Uninstall

| Command | Job and bundle files | Four tables |
|---|---|---|
| `uninstall_preview` | Shows the plan of `uninstall` | Kept |
| `uninstall` | Removed | Kept |
| `uninstall_delete_tables` | Removed | **Deleted** |

Run them as `databricks bundle run -t <target> <command>`, from the bundle directory, with the same identity and parameters used to deploy. Pause the schedule first. The command stops if a run is active.

`uninstall` and `uninstall_delete_tables` show the plan and ask you to type the target name. They never touch the source tables and their tags, the destination schema, other tables, the service principal or the usage policy.

### Safeguards for table deletion

`uninstall_delete_tables` deletes a table only if it is a managed Delta table with the expected schema version, columns and types. It checks this before removing the bundle and again just before each deletion. If a check or a deletion fails, it stops and lists the tables left to review.

You need permission to read and delete the four tables.

### Unattended use

Run the script directly from the extracted ZIP. `--yes` skips the confirmation and `--dry-run` only shows the plan. Tables are kept unless you add `--delete-tables`.

```bash
uv run --no-project --python .venv python scripts/uninstall.py -t <target> --yes
```
