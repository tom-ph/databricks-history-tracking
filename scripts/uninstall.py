"""Remove one collector deployment. Delete its destination tables only on request."""

import argparse
import json
import os
import subprocess
from pathlib import Path

from databricks_history_tracking.core.schema import (
    ALL_TABLES,
    SCHEMA_VERSION,
    SCHEMA_VERSION_PROPERTY,
)

ROOT = Path(__file__).resolve().parents[1]
BUNDLE = "databricks-history-tracking"


def deployment(cli, target):
    # Use remote bundle state for identity. Local overrides may have changed since deploy.
    config = cli("bundle", "summary", "--force-pull")
    bundle = config["bundle"]
    if bundle["name"] != BUNDLE or bundle["target"] != target:
        raise ValueError("Unexpected bundle or target")
    job = config["resources"]["jobs"]["collector"]
    job_id = str(job.get("id", ""))
    if not job_id.isdecimal():
        raise ValueError(f"No deployed collector found for {target}. Check the profile and target.")

    live = cli("jobs", "get", job_id)["settings"]
    if live["name"] != job["name"]:
        raise ValueError("The deployed job name differs from the bundle")
    tasks = [t for t in live["tasks"] if t["task_key"] == "collect"]
    wheel = tasks[0].get("python_wheel_task", {}) if len(tasks) == 1 else {}
    if (
        wheel.get("package_name") != "databricks_history_tracking"
        or wheel.get("entry_point") != "collect"
    ):
        raise ValueError("The deployed task does not run the collector")

    def destination_part(part):
        value = config["variables"][f"destination_{part}"]["value"]
        if not value.strip() or not value.isprintable() or any(c in value for c in "./\\"):
            raise ValueError(f"Invalid destination {part}")
        flag = f"--destination-{part}"
        actual = [p for p in wheel["parameters"] if p.partition("=")[0] == flag]
        if actual != [f"{flag}={value}"]:
            raise ValueError(f"Destination {part} differs from the deployed job. Check overrides.")
        return value

    destination = f"{destination_part('catalog')}.{destination_part('schema')}"
    return job_id, job["url"], destination


def normalized_type(text):
    # The collector DDL quotes struct fields. UC can render the same types without quotes.
    return (text or "").lower().replace("`", "").replace(" ", "")


def table_id(cli, name, spec):
    table = cli("tables", "get", name)
    if (
        table.get("full_name", "").lower() != name.lower()
        or table.get("table_type") != "MANAGED"
        or table.get("data_source_format") != "DELTA"
        or not table.get("table_id")
    ):
        raise ValueError(f"Cannot identify {name} as a managed collector table")
    version = (table.get("properties") or {}).get(SCHEMA_VERSION_PROPERTY)
    if version != str(SCHEMA_VERSION):
        raise ValueError(f"{name} has schema version {version!r}, expected {SCHEMA_VERSION}")
    columns = table.get("columns") or []
    actual = {c["name"]: normalized_type(c.get("type_text")) for c in columns}
    expected = {c.name: normalized_type(c.type) for c in spec.columns}
    if len(columns) != len(expected) or actual != expected:
        raise ValueError(f"Column names or types differ from collector schema for {name}")
    return table["table_id"]


def verify_table(cli, name, spec, expected_id):
    if table_id(cli, name, spec) != expected_id:
        raise ValueError(f"{name} was replaced after the preview")


def uninstall(cli, options):
    job_id, url, destination = deployment(cli, options.target)
    print(f"Destroy {BUNDLE} ({options.target}), including job {job_id} and bundle files")
    print(url)
    pending = {}
    for spec in ALL_TABLES:
        name = f"{destination}.{spec.name}"
        if not options.delete_tables:
            print(f"Keep {name}")
        elif cli("tables", "exists", name)["table_exists"]:
            pending[name] = (spec, table_id(cli, name, spec))
            print(f"Delete {name}")
        else:
            print(f"Already absent: {name}")

    if not options.dry_run and not options.yes:
        answer = input(f"Type {options.target} to confirm removal: ")
        if answer != options.target:
            raise SystemExit("Cancelled. No changes made.")
        if deployment(cli, options.target) != (job_id, url, destination):
            raise ValueError("Deployment changed during confirmation. Review the plan again.")
        for name, (spec, expected_id) in pending.items():
            verify_table(cli, name, spec, expected_id)

    if cli("jobs", "list-runs", "--job-id", job_id, "--active-only", "--limit", "1"):
        raise ValueError("The collector has active runs. Wait for them to finish and retry.")
    if options.dry_run:
        print("Dry run. No changes made.")
        return

    # Never delete data if bundle removal fails. Keep history until the other drops succeed.
    cli("bundle", "destroy", "--auto-approve", write=True)
    print("Collector bundle removed.")
    for name in reversed(list(pending)):
        spec, expected_id = pending[name]
        try:
            verify_table(cli, name, spec, expected_id)
            cli("tables", "delete", name, write=True)
        except (OSError, RuntimeError, ValueError, KeyError) as exc:
            raise RuntimeError(
                f"Bundle removed. Table cleanup stopped: {exc}\n"
                f"Check these tables before manual cleanup: {', '.join(pending)}"
            ) from exc
        del pending[name]
        print(f"Deleted {name}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    # Named bundle scripts inherit the selected target on both Windows and Unix.
    target = os.environ.get("DATABRICKS_BUNDLE_TARGET")
    parser.add_argument(
        "-t", "--target", choices=["dev", "prod"], default=target, required=not target
    )
    parser.add_argument("-p", "--profile", help="Databricks CLI profile used for deployment")
    parser.add_argument(
        "--delete-tables",
        action="store_true",
        help="Also delete the four collector tables, including history and checkpoints",
    )
    parser.add_argument("--dry-run", action="store_true", help="Show the plan without deleting")
    parser.add_argument("--yes", action="store_true", help="Skip the confirmation prompt")
    options = parser.parse_args(argv)
    if target and options.target != target:
        parser.error("The explicit target differs from DATABRICKS_BUNDLE_TARGET")
    flags = ["--target", options.target]
    if options.profile:
        flags.extend(["--profile", options.profile])

    def cli(*args, write=False):
        cmd = ["databricks", *flags, *args]
        if not write:
            cmd.extend(["--output", "json"])
        result = subprocess.run(cmd, cwd=ROOT, capture_output=True, encoding="utf-8")
        if result.returncode:
            reason = result.stderr.strip() or result.stdout.strip()
            raise RuntimeError(f"databricks {' '.join(args)} failed. {reason}")
        if not write:
            return json.loads(result.stdout)

    try:
        uninstall(cli, options)
    except (OSError, EOFError, KeyError, RuntimeError, ValueError) as exc:
        parser.exit(1, f"Uninstall stopped. {exc}\n")


if __name__ == "__main__":
    main()
