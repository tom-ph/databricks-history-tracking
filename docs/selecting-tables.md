# Selecting tables

The collector tracks Delta tables according to a Unity Catalog tag, `history_tracking` by default. Set another name with [`tracking_tag_name`](configuration.md#tracking_tag_name).

## Tag values

| Value | Effect |
|---|---|
| `full` | Save every commit |
| `disabled` | Skip |

Values are case-sensitive. Without a valid tag, a table is not tracked.

## Inheritance

You can tag catalogs, schemas and tables. The most specific valid tag wins: first the table, then the schema, then the catalog.

This example tracks the `main` catalog, skips its `staging` schema and tracks one table in that schema.

```sql
ALTER CATALOG main SET TAGS ('history_tracking' = 'full');
ALTER SCHEMA main.staging SET TAGS ('history_tracking' = 'disabled');
ALTER TABLE main.staging.orders SET TAGS ('history_tracking' = 'full');
```

## What is never tracked

- **Excluded catalogs.** Catalogs listed in [`exclude_catalogs`](configuration.md#exclude_catalogs) are skipped, whatever their tags.
- **The collector's own tables** in the configured destination, even when tagged.
- **Lakeflow internal table names.** The collector skips `event_log_<pipeline_id>` and `__materialization_mat_<pipeline_id>_<suffix>` even when tagged `full`. The ID must be a complete UUID with underscores in place of hyphens. This rule also applies to user tables with matching names. Tables such as `event_log_orders` and `__materialization_custom` remain eligible.
- **Tables the service principal cannot see.** Unity Catalog hides them, so the collector cannot report them as missing.
- **Tables in other formats.** Only Delta tables are selected.

## Changes over time

| Change | Result |
|---|---|
| Table renamed | Its history continues under the same table ID |
| Table dropped and created again | The new table has a new ID and a separate history |
| Tag removed or catalog excluded | Collection stops. Saved commits and checkpoints stay |
| Tag restored | Collection resumes from the checkpoint |

Commits that expire from the source log while a table is not tracked are lost.

## Invalid values

An invalid value such as `Full` is ignored, so the table inherits from the level above. The collector records an `invalid_tag` event in [`collector_events`](data-model.md#collector_events) once per object and value, even if many tables inherit from it.

## Preview the selection

Run this in a notebook with the collector wheel installed, using the **same identity as the job**. Pass the same tag name and exclusions as the deployment. It reads only metadata and writes nothing.

```python
from datetime import datetime, timezone
from uuid import uuid4

from databricks.sdk import WorkspaceClient

from databricks_history_tracking.core.store import Destination
from databricks_history_tracking.unity_catalog.targets import discover_targets

selection = discover_targets(
    spark,
    Destination("governance", "history"),
    tables=WorkspaceClient().tables,
    tracking_tag_name="history_tracking",
    exclude_catalogs=[],
    run_id=str(uuid4()),
    detected_at=datetime.now(timezone.utc),
)
for target in selection.targets:
    print(target.table, target.mode.value)
for table, error in selection.failures.items():
    print("Cannot identify", table, error)
```
