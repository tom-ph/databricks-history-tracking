# Databricks notebook source
# MAGIC %md
# MAGIC # Delta history benchmarks
# MAGIC Use an isolated test catalog. Preview the matrix before running it.
# MAGIC The report action only reads archived records and optionally the billing table.

# COMMAND ----------

import json
import math
import sys
from dataclasses import replace
from pathlib import Path

from databricks.sdk import WorkspaceClient

dbutils.widgets.dropdown("action", "preview", ["preview", "run", "report"])
dbutils.widgets.dropdown("profile", "smoke", ["smoke", "comparison", "scale"])
dbutils.widgets.dropdown("billing", "off", ["off", "on"])
for key in ("directory", "wheel", "catalog", "output", "suite_id", "dbu_price", "lineage_view"):
    dbutils.widgets.text(key, "")
dbutils.widgets.text("options", "{}")

# COMMAND ----------


def main():
    get = dbutils.widgets.get
    directory = get("directory").rstrip("/")
    if not directory.startswith("/Workspace/") or not Path(directory, "dht_bench").is_dir():
        raise ValueError("Set directory to the absolute /Workspace/.../scripts/benchmark path")
    if directory not in sys.path:
        sys.path.insert(0, directory)
    from dht_bench.plan import PROFILES
    from dht_bench.report import Archive, billing, summarize

    action = get("action")
    price = float(get("dbu_price")) if get("dbu_price") else None
    if price is not None and (not math.isfinite(price) or price < 0):
        raise ValueError("Set dbu_price to a finite nonnegative number")
    if action != "report":
        plan = replace(PROFILES[get("profile")], **json.loads(get("options")))
        print(plan)
        print(f"{plan.measurements} measurements planned. Budget in minutes: {plan.minutes}")
        if action == "preview":
            return
    if not get("output").startswith("/Volumes/"):
        raise ValueError("Specify a report directory under /Volumes/")
    archive = Archive(get("output"))
    client = WorkspaceClient()
    if action == "report":
        records = archive.load(get("suite_id"))
    elif action == "run":
        wheel = get("wheel")
        if not (wheel.startswith("/Volumes/") and wheel.endswith(".whl") and Path(wheel).is_file()):
            raise ValueError("Set wheel to the collector wheel in a Unity Catalog volume")
        # The collector wheel is pure Python. The driver can import it directly.
        if wheel not in sys.path:
            sys.path.insert(0, wheel)
        from dht_bench.jobs import submitter
        from dht_bench.runner import run_suite

        jobs = submitter(client, directory, wheel) if set(plan.modes) - {"INLINE"} else None
        records = run_suite(
            spark,
            client.tables,
            get("catalog"),
            plan,
            submit=jobs,
            lineage_view=get("lineage_view") or None,
            save=archive.save,
        )
    else:
        raise ValueError("Unknown action")
    usage = None
    if get("billing") == "on":
        try:
            usage = billing(spark, records, client.get_workspace_id())
        except Exception as exc:
            print(f"Billing unavailable ({type(exc).__name__})")
    summary = summarize(records, usage, price)
    print("Suite", records[0]["suite_id"], records[-1]["kind"])
    for row in records:
        if row["kind"] in ("unavailable", "stopped", "failed"):
            print(row)
    for rows in (summary, [r for r in records if r["kind"] == "shadow"]):
        if rows:
            import pandas as pd

            display(pd.DataFrame(rows).dropna(axis=1, how="all"))


main()
