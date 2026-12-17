# Python API

Use the Python API to run the collector from a notebook or another orchestrator. For a scheduled job, use the [bundle](../release/README.md).

Install a released version from [PyPI](https://pypi.org/project/databricks-history-tracking/) or use the same wheel from [GitHub Releases](https://github.com/tom-ph/databricks-history-tracking/releases). In a Databricks notebook, run this in a separate cell.

```python
%pip install databricks-history-tracking
```

The package has no declared dependencies and expects a Spark session with Delta Lake and the Databricks SDK, as on Databricks compute. The [permissions](../release/README.md#prepare-the-workspace) are the same as for the job.

## Run the collector

```python
from databricks.sdk import WorkspaceClient

from databricks_history_tracking.collector import run_collector
from databricks_history_tracking.core.store import Destination

result = run_collector(
    spark,
    Destination("governance", "history"),
    tables=WorkspaceClient().tables,
)
print(result.run_id, result.metrics)
for table, error in result.failures.items():
    print(table, error)
```

The destination schema must exist. Use the same identity for Spark and the SDK, and run one collector at a time for each destination.

| Argument | Default | Same as |
|---|---|---|
| `tracking_tag_name` | `"history_tracking"` | [`tracking_tag_name`](configuration.md#tracking_tag_name) |
| `exclude_catalogs` | `()` | [`exclude_catalogs`](configuration.md#exclude_catalogs) |
| `parallelism` | `16` | [`parallelism`](configuration.md#parallelism) |
| `history_batch_size` | `16` | [`history_batch_size`](configuration.md#history_batch_size) |
| `write_batch_size` | `10_000` | [`write_batch_size`](configuration.md#write_batch_size) |
| `compute_type` | `"serverless"` | Label saved in `collector_runs` |

A table that cannot be read appears in `result.failures` and does not raise an exception. Errors that stop the whole run are raised. The [`fail_on_partial`](configuration.md#fail_on_partial) setting applies only to the bundled job.

To list the selected tables without collecting them, see [preview the selection](selecting-tables.md#preview-the-selection).

## Read one table

`read_table_history` returns the new commits of one table and saves nothing. The caller provides the table ID and the last version it has saved.

```python
from databricks_history_tracking.core.history import read_table_history
from databricks_history_tracking.core.sql import TableName
from databricks_history_tracking.core.store import Destination, ensure_tables

destination = Destination("governance", "history")
ensure_tables(spark, destination)
read = read_table_history(
    spark,
    TableName("main", "sales", "orders"),
    table_id="<table-id>",
    last_version=None,
    destination=destination,
)
print(read.status, read.last_version, read.gaps)
```

Commits are returned from the oldest to the newest. If you save them yourself, write the commits first and the checkpoint last. The [Spark tests](../tests/spark/test_history.py) show a complete example.
