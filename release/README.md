# Databricks history tracking

This bundle deploys one daily collector on serverless Standard. The job uses the wheel
in `dist/`. The same ZIP works for both `dev` and `prod`.

## Prepare the deployment

Check the ZIP against the SHA-256 digest from the release, then extract it into an
empty directory. Keep both `.python-version` and the directory structure intact.
Run the commands below from that directory with [uv](https://docs.astral.sh/uv/)
and [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install)
1.17.0 or later.

```bash
uv venv
uv pip install --python .venv --require-hashes -r requirements.txt
```

The local environment runs the bundle configuration and uninstall scripts. The
collector comes from the included wheel. The pinned Databricks bundle tooling needs
an accessible package index, mirror or populated uv cache.

Authenticate the CLI to the intended workspace. The deployer needs to create jobs,
upload the wheel and run jobs as the service principal. That principal needs read
access to the uploaded wheel and the following Unity Catalog privileges.

| Location | Privileges |
|---|---|
| Tracked sources | `USE CATALOG`, `USE SCHEMA`, `SELECT` |
| Existing destination schema | `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE` |
| Existing collector tables | `SELECT`, `MODIFY` |

Use a dedicated destination per deployment. Restrict access to it because history
can include user names and predicates.

## Configure and run

Copy `variable-overrides.example.json` to
`.databricks/bundle/dev/variable-overrides.json`, creating the directories as needed.
Replace the placeholders with the service principal application ID, destination
catalog and schema. Keep credentials outside the file. For production use
`.databricks/bundle/prod/variable-overrides.json`, set `usage_policy_id` and use
`-t prod` throughout. Use the same CLI profile for each command on a target.

Check the source tags visible to the service principal before the first run.
`history_tracking=full` selects Delta tables and `disabled` skips them. Table tags
override schema tags, which override catalog tags. The first run reads all retained
history for the selected tables. To skip entire catalogs, list their exact names
in `exclude_catalogs`. The example leaves the schedule paused.

```bash
databricks bundle validate --strict -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev collector
```

Check the latest `collector_runs` row for the expected version, status and table
count. A job can finish successfully with a `PARTIAL` collection or zero tables.
Compare `collector_state` with the expected sources, inspect `table_commits` and
review `collector_events` for gaps or invalid tags.

To schedule daily collection at 01:00 Europe/Berlin, set `pause_status` to
`UNPAUSED` and deploy again. Keep the overrides outside the extracted directory
as well so they can be reused with the next version.

## Upgrade or remove

For an upgrade, check the release notes for schema changes. Pause the schedule,
wait for active runs to finish, then deploy the new ZIP from a fresh directory
using the same workspace, deployer, target and destination. The collector resumes
from the saved checkpoints. An upgrade requires no uninstall.

To remove the job and keep the four tables, pause the schedule, wait for active
runs to finish and run the following commands with the original settings.

```bash
databricks bundle run -t dev uninstall_preview
databricks bundle run -t dev uninstall
```

The preview shows the plan without making changes. A later deployment to the same
destination resumes from the saved checkpoints.

**The separate `uninstall_delete_tables` command also deletes the four tables,
including saved history and checkpoints, after confirmation.**
