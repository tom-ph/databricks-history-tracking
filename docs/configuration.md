# Configuration

This page lists every parameter of the collector bundle. Only three are required.

- [Set parameters](#set-parameters)
- [Parameter summary](#parameter-summary)
- [Identity and destination](#identity-and-destination)
- [Table selection](#table-selection)
- [Schedule and notifications](#schedule-and-notifications)
- [Performance](#performance)
- [Tags and billing](#tags-and-billing)
- [Targets](#targets)
- [Customizing the job](#customizing-the-job)
- [Complete example](#complete-example)

## Set parameters

Create `.databricks/bundle/<target>/variable-overrides.json` in the bundle directory. `<target>` is `dev` or `prod`, see [targets](#targets). This is the smallest valid file for `dev`. The `prod` target also requires [`usage_policy_id`](#usage_policy_id).

```json
{
  "service_principal_application_id": "<application-id>",
  "destination_catalog": "governance",
  "destination_schema": "history"
}
```

Changes take effect at the next `databricks bundle deploy`. If a parameter is set in several places, the first of these wins.

1. The `--var="name=value"` command-line flag
2. The `BUNDLE_VAR_<name>` environment variable
3. `variable-overrides.json`
4. The value set by the target in [databricks.yml](../databricks.yml)
5. The default

Set `job_permissions`, `exclude_catalogs`, `notification_emails` and `job_tags` in the file. They are lists or maps, which the flag and environment variable do not support.

> **Check the spelling of parameter names.** The CLI ignores unknown names in `variable-overrides.json` without a warning, even with `--strict`. To see the values in use, run `databricks bundle validate --strict -t <target> -o json` and look under `variables`.

## Parameter summary

| Parameter | Default | Purpose |
|---|---|---|
| [`service_principal_application_id`](#service_principal_application_id) | **Required** | Identity that runs the job |
| [`job_permissions`](#job_permissions) | `[]` | Who can view, run or manage the collector job |
| [`destination_catalog`](#destination_catalog) | **Required** | Catalog of the four collector tables |
| [`destination_schema`](#destination_schema) | **Required** | Schema of the four collector tables |
| [`tracking_tag_name`](#tracking_tag_name) | `history_tracking` | Tag that selects the tables to track |
| [`exclude_catalogs`](#exclude_catalogs) | `[]` | Catalogs to skip regardless of tags |
| [`quartz_cron_expression`](#quartz_cron_expression) | `0 0 1 * * ?` | When the job runs |
| [`timezone_id`](#timezone_id) | `Europe/Berlin` | Time zone of the schedule |
| [`pause_status`](#pause_status) | `UNPAUSED` | Whether the schedule is active |
| [`fail_on_partial`](#fail_on_partial) | `true` | Whether the job fails when any selected table fails |
| [`notification_emails`](#notification_emails) | `[]` | Who gets an email when a run fails |
| [`serverless_performance_mode`](#serverless_performance_mode) | `STANDARD` | Lower cost or faster runs |
| [`parallelism`](#parallelism) | `16` | Concurrent history requests |
| [`history_batch_size`](#history_batch_size) | `16` | Tables per history request |
| [`write_batch_size`](#write_batch_size) | `10000` | Rows per write |
| [`job_tags`](#job_tags) | Four tags | Tags on the Databricks job |
| [`usage_policy_id`](#usage_policy_id) | Empty | Serverless usage policy for billing |
| [`require_usage_policy`](#require_usage_policy) | `false` in `dev`, `true` in `prod` | Whether a deployment needs a usage policy |

## Identity and destination

### `service_principal_application_id`

**Required.** Application ID (a UUID) of the service principal that runs the job. Do not use its display name or numeric ID.

The service principal must already exist. The bundle does not create it. The identity that deploys the bundle needs the Service Principal User role on it. See the [installation guide](../release/README.md#prepare-the-workspace) for the Unity Catalog permissions.

If you change it later, grant the new service principal `SELECT` and `MODIFY` on the existing collector tables.

### `job_permissions`

Set [job access](https://docs.databricks.com/aws/en/jobs/privileges) separately for each target. Prefer groups so you can change membership without redeploying.

```json
{
  "job_permissions": [
    {"group_name": "data-engineers", "level": "CAN_VIEW"},
    {"group_name": "data-operations", "level": "CAN_MANAGE_RUN"},
    {"group_name": "data-platform-admins", "level": "CAN_MANAGE"}
  ]
}
```

List each principal once. Each entry needs a `level` and exactly one of `group_name` (group name), `user_name` (workspace username) or `service_principal_name` (application ID).

| Level | Access |
|---|---|
| `CAN_VIEW` | View the job and its run history and results |
| `CAN_MANAGE_RUN` | Also start and cancel runs, including runs with different parameters |
| `CAN_MANAGE` | Also manage job settings and permissions and delete the job |

The deployer owns the job. The bundle rejects explicit `IS_OWNER` grants. Job permissions leave Unity Catalog privileges unchanged. **Runs use the configured service principal's privileges, whoever starts them.** Grant run and management access only to trusted principals.

A non-empty list replaces the job's direct grants when applied. Include every grant you want to keep. Review `databricks bundle plan -t <target>` before deploying.

**Clearing the list does not revoke access.** With the [direct deployment engine in CLI 1.17.0](https://github.com/databricks/cli/pull/6647), omitting `job_permissions` or setting it to `[]` (the default) stops the bundle from managing permissions and leaves existing grants in place. To revoke the last grant, deploy the empty list and then use the [Permissions API](https://docs.databricks.com/api/workspace/jobs/setpermissions) to keep only the job owner.

### `destination_catalog`

**Required.** Existing catalog that contains the destination schema.

### `destination_schema`

**Required.** Existing schema where the first run creates `table_commits`, `collector_state`, `collector_events` and `collector_runs`. The collector does not create the schema.

Use a dedicated schema for each deployment. If you point a deployment at a new schema, collection starts again from the commits still in the source logs. The tables in the previous schema stay in place.

## Table selection

### `tracking_tag_name`

Name of the Unity Catalog tag that selects tables. The accepted tag values are `full` and `disabled`, as described in [selecting tables](selecting-tables.md). Change the name if your organization has a naming standard for tags or if two deployments need different selections.

Tables that are no longer selected keep their saved commits and checkpoints.

### `exclude_catalogs`

List of catalogs to skip, even when a schema or table in them is tagged `full`. Use it, for example, to keep a test deployment away from production catalogs that its service principal can see.

```json
{"exclude_catalogs": ["sales_prod", "finance_prod"]}
```

- Names match exactly, ignoring case and surrounding spaces. Wildcards are not supported.
- New catalogs are included unless you list them.
- Removing a catalog from the list resumes collection from its saved checkpoints.

## Schedule and notifications

### `quartz_cron_expression`

[Quartz cron expression](https://www.quartz-scheduler.org/documentation/quartz-2.3.0/tutorials/crontrigger.html) with seconds as the first field.

| Example | Schedule |
|---|---|
| `0 0 1 * * ?` | Every day at 01:00 (default) |
| `0 0 * * * ?` | Every hour |
| `0 0 6 ? * MON-FRI` | Weekdays at 06:00 |

Every run checks all tracked tables, so more frequent runs cost more. They do not create duplicates. Keep the interval well below the log retention of your tables, which is 30 days by default. Commits that expire between two runs are lost.

### `timezone_id`

Time zone of the schedule, as a Java time zone ID such as `UTC` or `America/New_York`.

### `pause_status`

`UNPAUSED` activates the schedule as soon as you deploy. `PAUSED` keeps the job available for manual runs only. Use uppercase. Other values fail validation.

The example file in the deployment ZIP sets `PAUSED`, so you can check a manual run first.

### `fail_on_partial`

By default (`true`), the job fails if the collector reports one or more failed tables.
The collector first saves the results for the other tables and records `PARTIAL` in
`collector_runs`. Failed tables keep their previous checkpoints.

Set `"fail_on_partial": "false"` if you [monitor failed tables separately](operations.md#failed-tables).
The job then succeeds on `PARTIAL`, even if every selected table failed. Errors that stop
the whole run still fail the job.

### `notification_emails`

List of addresses that Databricks emails when a job run fails. The default is an empty list, which sends nothing.

```json
{"notification_emails": ["data-platform@example.com"]}
```

- A `PARTIAL` run triggers a failure email only if [`fail_on_partial`](#fail_on_partial) is `true` and the job still fails after any retries.
- The bundle does not check the addresses. Make sure they are correct, because a wrong one means no email.
- Set recipients here and not in the Databricks UI. The next deployment replaces changes made in the UI.

## Performance

The defaults suit most deployments. See [tuning](costs.md#tuning) for when to change them.

### `serverless_performance_mode`

[Serverless performance mode](https://docs.databricks.com/aws/en/compute/serverless/performance-modes) of the job. Use uppercase. Other values fail validation.

| Value | Use it when |
|---|---|
| `STANDARD` (default) | Cost matters more than start time, as for a nightly run |
| `PERFORMANCE_OPTIMIZED` | The job must start and finish sooner, for example with an hourly schedule or a large first load. It usually costs more |

To use another mode for a single run, leave the parameter as it is and start the job with the CLI. The job ID is in its URL, shown by `databricks bundle summary -t <target>`.

```bash
databricks jobs run-now <job-id> --performance-target PERFORMANCE_OPTIMIZED
```

### `parallelism`

Maximum number of history requests running at the same time. Whole number of at least 1. Lower it if the first load of many long histories uses too much memory.

### `history_batch_size`

Maximum number of tables read in one SQL request. Whole number of at least 1. Set it to `1` to read every table separately.

### `write_batch_size`

Maximum number of rows per `MERGE`. Whole number of at least 1. It also limits how many table reads are held in memory before the collector verifies and saves them. The history of a single table can exceed this limit.

> An invalid `parallelism`, `history_batch_size` or `write_batch_size` passes `bundle validate` and makes the job run fail.

## Tags and billing

### `job_tags`

Tags shown on the Databricks job. Each run also saves them in `collector_runs.job_tags`. The defaults are as follows.

| Tag | Default value |
|---|---|
| `application` | `databricks-history-tracking` |
| `component` | `collector` |
| `environment` | The target name |
| `managed_by` | `databricks-bundle` |

Your map **replaces all the defaults**. Repeat the ones you want to keep, or use `{}` for no tags.

```json
{"job_tags": {"CostCenter": "0042", "Team": "Data Platform"}}
```

Databricks allows up to 25 tags per job. Keys cannot be empty and values must be strings, so write `"0042"` and not `42`. Do not put sensitive data in tags.

These tags are separate from the billing tags, which come from the [usage policy](#usage_policy_id).

### `usage_policy_id`

ID of an existing [serverless usage policy](https://docs.databricks.com/aws/en/admin/usage/budget-policies). The tags of the policy appear in `system.billing.usage`, so you can [attribute the cost of the job](costs.md#attribute-serverless-usage). The identity that deploys the bundle needs permission to use the policy.

If you leave it empty, Databricks can apply a default policy. The collector then records no policy ID.

### `require_usage_policy`

`true` rejects validation and deployment when `usage_policy_id` is empty. The default is `true` for the `prod` target and `false` for `dev`.

To deploy `prod` without a usage policy, set it to `false`.

## Targets

A target is a separate deployment of the bundle, selected with `-t <target>`. Each one has its own job and its own `variable-overrides.json`.

| Target | Job name | Usage policy |
|---|---|---|
| `dev` | `databricks-history-tracking-dev` | Optional |
| `prod` | `databricks-history-tracking-prod` | Required by default |

There are no other differences between the two. Without `-t`, the CLI uses `dev`.

Always deploy a target with the same identity. By default, the CLI stores the deployment under the workspace folder of that identity, so a different one would create a second job.

## Customizing the job

If the bundle has no parameter for a [Databricks job setting](https://docs.databricks.com/aws/en/dev-tools/bundles/resources#job), edit [`resources/collector.job.yml`](../resources/collector.job.yml) in the extracted ZIP before deploying. You can use the prebuilt wheel unchanged.

For example, to limit each run to one hour, add `timeout_seconds: 3600` directly under `resources.jobs.collector`, at the same indentation as `max_concurrent_runs`. Both `dev` and `prod` use this file.

Use `variable-overrides.json` for `job_permissions`, `job_tags` and `usage_policy_id`. The [Python mutator](../resources/cost_tags.py) sets these fields from bundle variables during deployment and overwrites any values you put in the job YAML.

The job definition also includes these settings without bundle parameters.

| Setting | Value |
|---|---|
| Compute | Serverless |
| Serverless environment version | `6` |
| Concurrent runs | 1 |

Keep a record of your edits and reapply them to the new job definition when you [upgrade](../release/README.md#upgrade).

## Complete example

```json
{
  "service_principal_application_id": "<application-id>",
  "job_permissions": [
    {"group_name": "data-operations", "level": "CAN_MANAGE_RUN"}
  ],
  "destination_catalog": "governance",
  "destination_schema": "history",
  "tracking_tag_name": "history_tracking",
  "exclude_catalogs": ["sandbox"],
  "quartz_cron_expression": "0 0 1 * * ?",
  "timezone_id": "Europe/Rome",
  "pause_status": "UNPAUSED",
  "fail_on_partial": "true",
  "notification_emails": ["data-platform@example.com"],
  "serverless_performance_mode": "STANDARD",
  "parallelism": 16,
  "history_batch_size": 16,
  "write_batch_size": 10000,
  "job_tags": {
    "application": "databricks-history-tracking",
    "CostCenter": "0042"
  },
  "usage_policy_id": "<policy-id>",
  "require_usage_policy": "true"
}
```

The [benchmark bundle](../scripts/benchmark/README.md#configure-the-bundle) is a separate deployment with its own parameters.
