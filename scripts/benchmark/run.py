# Databricks notebook source
# MAGIC %md
# MAGIC # Delta history benchmarks
# MAGIC Use a test schema in an existing catalog. Preview the matrix before running it.
# MAGIC The report action only reads archived records and optionally the billing table.

# COMMAND ----------

import json
import math
import sys
from dataclasses import asdict, replace
from pathlib import Path

from databricks.sdk import WorkspaceClient

dbutils.widgets.dropdown("action", "preview", ["preview", "run", "report"])
dbutils.widgets.dropdown("profile", "smoke", ["smoke", "comparison", "scale"])
dbutils.widgets.dropdown("mode", "INLINE", ["INLINE", "STANDARD", "PERFORMANCE_OPTIMIZED"])
dbutils.widgets.dropdown("billing", "off", ["off", "on"])
for key in (
    "directory",
    "wheel",
    "catalog",
    "schema",
    "output",
    "suite_id",
    "dbu_price",
    "lineage_view",
    "worker_job_id",
    "coordinator_job_id",
    "coordinator_run_id",
):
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
    from dht_bench.plan import PROFILES, SCHEMA_OBJECT_LIMIT
    from dht_bench.report import Archive, billing, summarize

    action = get("action")
    price = float(get("dbu_price")) if get("dbu_price") else None
    if price is not None and (not math.isfinite(price) or price < 0):
        raise ValueError("Set dbu_price to a finite nonnegative number")
    if action != "report":
        options = json.loads(get("options"))
        if not isinstance(options, dict):
            raise ValueError("Expected a JSON object for options")
        options.setdefault("modes", [get("mode")])
        plan = replace(PROFILES[get("profile")], **options)
        print(plan)
        print(f"{plan.measurements} measurements planned. Budget in minutes: {plan.minutes}")
        print(f"Suite requires {plan.schema_objects} of {SCHEMA_OBJECT_LIMIT} schema objects")
        if action == "preview":
            target = {"catalog": get("catalog"), "schema": get("schema") or "<temporary>"}
            print("Benchmark destination", target)
            return {
                "plan": asdict(plan),
                "measurements": plan.measurements,
                "schema_objects": plan.schema_objects,
                "schema_object_limit": SCHEMA_OBJECT_LIMIT,
                **target,
            }
    if not get("output").startswith("/Volumes/"):
        raise ValueError("Specify a report directory under /Volumes/")
    archive = Archive(get("output"))
    client = WorkspaceClient()
    if action == "report":
        records = archive.load(get("suite_id"))
    elif action == "run":
        wheel = get("wheel")
        coordinator = None
        worker_job_id = None
        if get("worker_job_id"):
            # Both jobs already have the same wheel installed by the bundle.
            worker_job_id = int(get("worker_job_id"))
            coordinator = {
                "workspace_id": client.get_workspace_id(),
                "job_id": int(get("coordinator_job_id")),
                "job_run_id": int(get("coordinator_run_id")),
            }
        else:
            if not (
                wheel.startswith("/Volumes/") and wheel.endswith(".whl") and Path(wheel).is_file()
            ):
                raise ValueError("Set wheel to the collector wheel in a Unity Catalog volume")
            if wheel not in sys.path:
                sys.path.insert(0, wheel)
        from dht_bench.jobs import submitter
        from dht_bench.runner import run_suite

        jobs = None
        if set(plan.modes) - {"INLINE"}:
            jobs = submitter(client, directory, wheel, worker_job_id=worker_job_id)
        records = run_suite(
            spark,
            client.tables,
            get("catalog"),
            plan,
            schema=get("schema"),
            submit=jobs,
            lineage_view=get("lineage_view") or None,
            save=archive.save,
            coordinator=coordinator,
        )
    else:
        raise ValueError("Unknown action")
    usage = None
    notes = [row for row in records if row["kind"] in ("unavailable", "stopped", "failed")]
    if get("billing") == "on":
        try:
            usage = billing(spark, records, client.get_workspace_id())
        except Exception as exc:
            notes.append(
                dict(kind="unavailable", reason=f"Billing unavailable ({type(exc).__name__})")
            )
    summary = summarize(records, usage, price)
    print("Suite", records[0]["suite_id"], records[-1]["kind"])
    shadow = [row for row in records if row["kind"] == "shadow"]
    if get("coordinator_job_id"):
        return {
            "suite_id": records[0]["suite_id"],
            "status": records[-1]["kind"],
            "summary": summary,
            "notes": notes,
            "shadow": shadow,
        }
    for row in notes:
        print(row)
    for rows in (summary, shadow):
        if rows:
            import pandas as pd

            display(pd.DataFrame(rows).dropna(axis=1, how="all"))


result = main()
if result is not None and dbutils.widgets.get("coordinator_job_id"):
    dbutils.notebook.exit(json.dumps(result))
