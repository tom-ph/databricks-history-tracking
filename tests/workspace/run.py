"""Opt-in check of the daily collector. No live job is started without --run."""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def stage(directory, target, dev):
    # Keep the existing dev deployment, local overrides and previously built wheels out.
    for name in ("pyproject.toml", "README.md", "LICENSE", ".gitignore"):
        shutil.copyfile(ROOT / name, directory / name)
    for name in ("src", "resources"):
        shutil.copytree(ROOT / name, directory / name, ignore=shutil.ignore_patterns("__pycache__"))
    for name in ("check.py", "check_job.py"):
        shutil.copyfile(HERE / name, directory / name)

    config = (ROOT / "databricks.yml").read_text(encoding="utf-8")
    config = config.replace("  dev:\n", f"  {target}:\n")
    config = config.replace("venv_path: .venv", f"venv_path: {Path(sys.prefix).as_posix()}")
    config = config.replace(
        ":configure_collector", ":configure_collector\n    - check_job:add_checks"
    )
    config = config.replace('    - "!LICENSE"', '    - "!LICENSE"\n    - "!check.py"')
    (directory / "databricks.yml").write_text(config, encoding="utf-8")
    variables = {
        "destination_catalog": dev["destination_catalog"],
        "service_principal_application_id": dev["service_principal_application_id"],
        "usage_policy_id": dev.get("usage_policy_id", ""),
        "destination_schema": target,
        "tracking_tag_name": target,
        "pause_status": "PAUSED",
    }
    overrides = directory / ".databricks" / "bundle" / target / "variable-overrides.json"
    overrides.parent.mkdir(parents=True)
    overrides.write_text(json.dumps(variables), encoding="utf-8")


def check_deployment(config, target, dev):
    job = config["resources"]["jobs"]["collector"]
    tasks = {task["task_key"]: task for task in job["tasks"]}
    params = tasks["collect"]["python_wheel_task"]["parameters"]
    if not (
        re.fullmatch(r"dht_check_[0-9a-f]{32}", target)
        and config["bundle"]["target"] == target
        and config["workspace"]["root_path"].endswith("/" + target)
        and job["name"] == f"databricks-history-tracking-{target}"
        and job["run_as"]["service_principal_name"] == dev["service_principal_application_id"]
        and job["schedule"]["pause_status"] == "PAUSED"
        and job["performance_target"] == "STANDARD"
        and job.get("usage_policy_id", "") == dev.get("usage_policy_id", "")
        and set(tasks) == {"setup", "collect", "verify"}
        and tasks["verify"]["environment_key"] == tasks["collect"]["environment_key"]
        and f"--destination-catalog={dev['destination_catalog']}" in params
        and f"--destination-schema={target}" in params
        and f"--tracking-tag-name={target}" in params
    ):
        raise ValueError("Unexpected deployment configuration. Refusing to run.")


def cleanup(cli, catalog, target, schema_id, principal):
    name = f"{catalog}.{target}"
    if not schema_id or cli("schemas", "get", name)["schema_id"] != schema_id:
        raise RuntimeError(f"Schema identity changed. Check {name} manually.")
    known = {
        "orders",
        "orders_away",
        "customers",
        "ignored",
        "collector_runs",
        "collector_state",
        "collector_events",
        "table_commits",
    }
    tables = cli("tables", "list", catalog, target) or []
    for table in tables:
        if (
            table["name"] not in known
            or table["full_name"] != f"{name}.{table['name']}"
            or table.get("table_type") != "MANAGED"
            or table.get("created_by") != principal
            or not table.get("table_id")
        ):
            raise RuntimeError(f"Unexpected tables in {name}. Review before cleanup.")
    for table in tables:
        current = cli("tables", "get", table["full_name"])
        if current["table_id"] != table["table_id"]:
            raise RuntimeError(f"Table replaced during cleanup: {table['full_name']}")
        cli("tables", "delete", table["full_name"])
    # Never cascade to unexpected objects.
    if cli("schemas", "get", name)["schema_id"] != schema_id:
        raise RuntimeError(f"Schema replaced during cleanup: {name}")
    cli("schemas", "delete", name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True, help="Databricks development profile")
    parser.add_argument("--run", action="store_true", help="Deploy and run the test job twice")
    args = parser.parse_args()
    path = ROOT / ".databricks/bundle/dev/variable-overrides.json"
    dev = json.loads(path.read_text(encoding="utf-8-sig"))
    catalog = dev["destination_catalog"]
    target = f"dht_check_{uuid4().hex}"
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("BUNDLE_VAR_", "DATABRICKS_BUNDLE_"))
    }
    print(f"Test destination {catalog}.{target}", flush=True)

    with TemporaryDirectory() as tmp:
        directory = Path(tmp)
        stage(directory, target, dev)

        def cli(*command):
            cmd = ["databricks", "--profile", args.profile, "-o", "json", *command]
            result = subprocess.run(cmd, check=True, stdout=subprocess.PIPE, cwd=directory, env=env)
            if command[:2] in (("bundle", "deploy"), ("bundle", "destroy")):
                return
            return json.loads(result.stdout) if result.stdout.strip() else None

        def bundle(*command):
            return cli("bundle", *command, "-t", target)

        check_deployment(bundle("validate", "--strict"), target, dev)
        if not args.run:
            print("Validated. Pass --run to start the workspace check.")
            return

        schema = cli("schemas", "create", target, catalog)
        if not schema.get("schema_id") or schema.get("full_name") != f"{catalog}.{target}":
            raise RuntimeError(f"Unable to identify the new schema. Check {catalog}.{target}.")
        job_id = None
        try:
            bundle("deploy")
            job_id = bundle("summary")["resources"]["jobs"]["collector"]["id"]
            print(f"Deployed test job {job_id}", flush=True)
            for attempt in (1, 2):
                run = cli(
                    "jobs",
                    "run-now",
                    str(job_id),
                    "--idempotency-token",
                    f"{target}-{attempt}",
                    "--timeout",
                    "20m",
                )
                if (
                    run["state"]["result_state"] != "SUCCESS"
                    or run["effective_performance_target"] != "STANDARD"
                ):
                    raise RuntimeError(f"Unexpected result for run {run['run_id']}")
                [verify] = [t for t in run["tasks"] if t["task_key"] == "verify"]
                output = cli("jobs", "get-run-output", str(verify["run_id"]))
                summary = json.loads(output["notebook_output"]["result"])
                print(f"Run {run['run_id']}: {summary}", flush=True)
                if summary["runs"] != attempt:
                    raise RuntimeError("Unexpected number of collector runs")
                if attempt == 2 and "recovery" not in summary:
                    raise RuntimeError("Missing recovery checks")
        finally:
            if job_id and cli("jobs", "list-runs", "--job-id", str(job_id), "--active-only"):
                raise RuntimeError(f"Job {job_id} is still running. Check {catalog}.{target}.")
            bundle("destroy", "--auto-approve")
            cleanup(
                cli, catalog, target, schema["schema_id"], dev["service_principal_application_id"]
            )


if __name__ == "__main__":
    main()
