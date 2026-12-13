# Databricks notebook source
# MAGIC %md
# MAGIC One measured collector run. Launched by the benchmark notebook.

# COMMAND ----------

import json
import sys

from databricks.sdk import WorkspaceClient


def main():
    get = dbutils.widgets.get
    sys.path.insert(0, get("directory"))
    if wheel := get("wheel"):
        sys.path.insert(0, wheel)
    from dht_bench.measure import measure
    from dht_bench.plan import Trial

    trial = Trial(get("method"), int(get("workers")), get("mode"))
    result = measure(
        spark,
        WorkspaceClient().tables,
        get("catalog"),
        get("schema"),
        trial,
        suite_id=get("suite_id"),
    )
    dbutils.notebook.exit(json.dumps(result))


main()
