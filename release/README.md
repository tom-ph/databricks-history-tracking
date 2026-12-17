# Installation guide

This guide deploys the collector from the release ZIP. The ZIP contains a prebuilt
wheel, the bundle configuration and this guide as `README.md`.

The bundle has two targets, `dev` and `prod`. Replace `<target>` with one of them in
every command. They differ only in the job name and in the usage policy, which `prod`
requires by default.

## Prepare the workspace

On your machine, install [uv](https://docs.astral.sh/uv/) and
[Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) 1.17.0 or
later. Authenticate the CLI to a workspace with Unity Catalog and serverless compute.

The bundle does not create the following objects. Prepare them first.

1. **Service principal.** It runs the job. Note its application ID. The identity that
   deploys the bundle needs the
   [Service Principal User role](https://docs.databricks.com/aws/en/dev-tools/bundles/run-as)
   on it and permission to create jobs.
2. **Destination schema.** Use a dedicated schema for each deployment. The first run
   creates four tables in it. Restrict access, because the history can include user names
   and values used in query filters.
3. **Usage policy**, for `prod`. Use an existing
   [serverless usage policy](https://docs.databricks.com/aws/en/admin/usage/budget-policies)
   that the deploying identity can select.

Then grant the service principal these privileges.

| Location | Privileges |
|---|---|
| Destination | `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE` |
| Tracked tables | `USE CATALOG`, `USE SCHEMA`, `SELECT` |

```sql
CREATE SCHEMA governance.history;
GRANT USE CATALOG ON CATALOG governance TO `<application-id>`;
GRANT USE SCHEMA, CREATE TABLE ON SCHEMA governance.history TO `<application-id>`;

GRANT USE CATALOG ON CATALOG main TO `<application-id>`;
GRANT USE SCHEMA, SELECT ON SCHEMA main.sales TO `<application-id>`;
```

If the four tables already exist and another identity created them, also grant `SELECT`
and `MODIFY` on them.

## Install the tools

Check the ZIP against the SHA-256 digest in the release, then extract it into an empty
directory. Run all the following commands from that directory.

```bash
uv venv
uv pip install --python .venv --require-hashes -r requirements.txt
```

This needs a Python package index, an internal mirror or a populated uv cache. The
collector itself comes from the wheel in `dist/`.

## Configure

Copy `variable-overrides.example.json` to
`.databricks/bundle/<target>/variable-overrides.json`, creating the directories as needed.
Set the application ID, the destination catalog and schema, and the usage policy for
`prod`. Add your address to `notification_emails` to receive an email when the job fails. The
example leaves the schedule paused, so you can check a manual run first.

To share the job, set [`job_permissions`](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/configuration.md#job_permissions)
for this target. For example, `[{"group_name": "data-engineers", "level": "CAN_VIEW"}]`
lets a group view results. A non-empty list must include all direct grants you want
to keep. With the CLI's direct deployment engine, the default `[]` leaves existing
grants in place. Review `databricks bundle plan -t <target>` before deploying.
Runs always use the configured service principal.

Keep credentials out of this file. Keep a copy outside the extracted directory to reuse it
with the next version.

The
[configuration reference](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/configuration.md)
describes every parameter.

If you need a job setting without a bundle parameter, such as a timeout or webhook
notifications, edit `resources/collector.job.yml` in the extracted ZIP before deploying.
You can use the prebuilt wheel unchanged. See
[Customizing the job](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/configuration.md#customizing-the-job).

## Select the first tables

Start with one schema. The first run reads all the history still available for the
selected tables.

```sql
ALTER SCHEMA main.sales SET TAGS ('history_tracking' = 'full');
```

The tag also works on catalogs and single tables. Use `disabled` to skip a schema or a
table. See
[selecting tables](https://github.com/tom-ph/databricks-history-tracking/blob/main/docs/selecting-tables.md)
for the rules.

## Deploy and run

```bash
databricks bundle validate --strict -t <target>
databricks bundle deploy -t <target>
databricks bundle run -t <target> collector
```

With a named CLI profile, add `--profile <name>` to each command.

Check the latest run. If any selected table fails, the collector saves the results
for the other tables and records `PARTIAL`. By default, the job then fails. Set
`"fail_on_partial": "false"` to let the job succeed on `PARTIAL` if you monitor table
failures separately. A run that selects no tables still succeeds.

```sql
SELECT status, collector_version, tables_checked, tables_failed, commits_collected
FROM governance.history.collector_runs
ORDER BY started_at DESC LIMIT 1;
```

If the status is `SUCCESS` and the table count is what you expect, set `pause_status`
to `UNPAUSED` and deploy again. The job then runs every day at 01:00 Europe/Berlin,
unless you change the schedule.

## Upgrade

1. Read the release notes for changes to the destination tables.
2. Pause the schedule and wait for active runs to finish.
3. Extract the new ZIP into a new directory and repeat [Install the tools](#install-the-tools).
4. Copy your `variable-overrides.json` to the same target directory in the new bundle.
5. If you customized `resources/collector.job.yml`, reapply your edits to the new file.
   The old file points to the previous version of the wheel.
6. [Validate and deploy](#deploy-and-run) to the same target with the same identity.

The collector resumes from its saved checkpoints. Do not uninstall the old version first.

## Uninstall

Pause the schedule and wait for active runs to finish. Each command below shows its plan and
asks for confirmation, except the preview, which changes nothing.

```bash
# Show what would be removed
databricks bundle run -t <target> uninstall_preview

# Remove the job and keep the four tables
databricks bundle run -t <target> uninstall
```

If you deploy again to the same destination, the collector resumes from the saved
checkpoints.

**To also delete the four tables, with all the saved history**, run this command instead.

```bash
databricks bundle run -t <target> uninstall_delete_tables
```
