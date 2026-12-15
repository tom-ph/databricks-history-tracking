"""Exercise the uninstall script without starting the CLI or contacting a workspace."""

import json
import runpy
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from databricks_history_tracking.core.schema import (
    ALL_TABLES,
    SCHEMA_VERSION,
    SCHEMA_VERSION_PROPERTY,
)

ROOT = Path(__file__).resolve().parents[2]
main = runpy.run_path(str(ROOT / "scripts/uninstall.py"))["main"]
TARGET = ["--target", "dev", "--profile", "demo"]
DELETE = [*TARGET, "--delete-tables"]
DEST = "data-lab.history"
DESTROY = ("bundle", "destroy", "--auto-approve")


@pytest.fixture
def workspace(monkeypatch):
    monkeypatch.delenv("DATABRICKS_BUNDLE_TARGET", raising=False)
    job = {"id": "42", "url": "https://example.test/jobs/42", "name": "collector-dev"}
    wheel = {
        "package_name": "databricks_history_tracking",
        "entry_point": "collect",
        "parameters": ["--destination-catalog=data-lab", "--destination-schema=history"],
    }
    tables = {}
    for spec in ALL_TABLES:
        name = f"{DEST}.{spec.name}"
        tables[name] = {
            "full_name": name,
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "table_id": f"id-{spec.name}",
            "properties": {SCHEMA_VERSION_PROPERTY: str(SCHEMA_VERSION)},
            "columns": [
                {"name": c.name, "type_text": c.type.lower().replace("`", "").replace(" ", "")}
                for c in spec.columns
            ],
        }
    state = SimpleNamespace(
        job=job, wheel=wheel, tables=tables, active=[], writes=[], fail=None, replace=None
    )

    def run(cmd, *, cwd, **kwargs):
        assert cwd == ROOT
        assert cmd[:5] == ["databricks", *TARGET]
        if cmd[-2:] != ["--output", "json"]:
            action = tuple(cmd[5:])
            state.writes.append(action)
            if action == state.fail:
                return subprocess.CompletedProcess(cmd, 1, "", "permission denied")
            if action == DESTROY and state.replace:
                state.tables[state.replace]["table_id"] = "another-table"
            return subprocess.CompletedProcess(cmd, 0)

        match cmd[5:-2]:
            case ["bundle", "summary", "--force-pull"]:
                response = {
                    "bundle": {"name": "databricks-history-tracking", "target": "dev"},
                    "resources": {"jobs": {"collector": job}},
                    "variables": {
                        "destination_catalog": {"value": "data-lab"},
                        "destination_schema": {"value": "history"},
                    },
                }
            case ["jobs", "get", "42"]:
                task = {"task_key": "collect", "python_wheel_task": wheel}
                response = {"settings": {"name": job["name"], "tasks": [task]}}
            case ["jobs", "list-runs", "--job-id", "42", "--active-only", "--limit", "1"]:
                response = state.active
            case ["tables", "exists", name]:
                response = {"table_exists": name in state.tables}
            case ["tables", "get", name]:
                response = state.tables[name]
            case _:
                pytest.fail(f"Unexpected command {cmd}")
        return subprocess.CompletedProcess(cmd, 0, json.dumps(response))

    monkeypatch.setattr(subprocess, "run", run)
    return state


def test_delete_tables_destroys_bundle_then_only_the_four_collector_tables(workspace, monkeypatch):
    monkeypatch.setattr("builtins.input", lambda prompt: "dev")
    workspace.tables[f"{DEST}.orders"] = {}
    main(DELETE)
    assert workspace.writes[0] == DESTROY
    assert sorted(workspace.writes[1:]) == [
        ("tables", "delete", f"{DEST}.{name}")
        for name in ("collector_events", "collector_runs", "collector_state", "table_commits")
    ]


def test_default_keeps_tables_without_requiring_table_access(workspace, monkeypatch, capsys):
    monkeypatch.setattr("builtins.input", lambda prompt: "dev")
    workspace.tables = None
    main(TARGET)
    assert workspace.writes == [DESTROY]
    assert capsys.readouterr().out.count(f"Keep {DEST}.") == 4


def test_bundle_supplies_target_and_rejects_a_conflicting_override(workspace, monkeypatch):
    monkeypatch.setenv("DATABRICKS_BUNDLE_TARGET", "dev")
    main(["--profile", "demo", "--dry-run"])
    with pytest.raises(SystemExit) as exc:
        main(["--target", "prod", "--yes"])
    assert exc.value.code == 2
    assert not workspace.writes


def test_dry_run_shows_existing_and_missing_tables_without_writes(workspace, capsys):
    del workspace.tables[f"{DEST}.collector_state"]
    main([*DELETE, "--yes", "--dry-run"])
    preview = capsys.readouterr().out
    assert "https://example.test/jobs/42" in preview
    assert f"Delete {DEST}.table_commits" in preview
    assert f"Already absent: {DEST}.collector_state" in preview
    assert not workspace.writes


def test_wrong_confirmation_stops_before_removal(workspace, monkeypatch):
    monkeypatch.setattr("builtins.input", lambda prompt: "prod")
    with pytest.raises(SystemExit, match="Cancelled"):
        main(DELETE)
    assert not workspace.writes


@pytest.mark.parametrize("reason", ["missing job", "wrong schema", "active run", "unmarked table"])
def test_unsafe_plan_never_changes_the_workspace(workspace, reason):
    if reason == "missing job":
        del workspace.job["id"]
    elif reason == "wrong schema":
        workspace.wheel["parameters"][1] = "--destination-schema=other"
    elif reason == "active run":
        workspace.active.append({"run_id": 1})
    else:
        workspace.tables[f"{DEST}.collector_runs"]["properties"] = {}
    with pytest.raises(SystemExit) as exc:
        main([*DELETE, "--yes"])
    assert exc.value.code == 1
    assert not workspace.writes


@pytest.mark.parametrize("version", ["invalid", "2", "999"])
def test_unsupported_version_stops_before_removing_bundle(workspace, version, capsys):
    table = workspace.tables[f"{DEST}.collector_runs"]
    table["properties"][SCHEMA_VERSION_PROPERTY] = version
    with pytest.raises(SystemExit):
        main([*DELETE, "--yes"])
    assert not workspace.writes
    assert "collector_runs" in capsys.readouterr().err


@pytest.mark.parametrize("change", ["key only", "extra", "type", "missing type", "struct"])
def test_incompatible_columns_stop_before_removing_bundle(workspace, change):
    columns = workspace.tables[f"{DEST}.collector_runs"]["columns"]
    if change == "key only":
        columns[:] = [column for column in columns if column["name"] == "run_id"]
    elif change == "extra":
        columns.append({"name": "other", "type_text": "string"})
    elif change == "type":
        columns[0]["type_text"] = "bigint"
    elif change == "missing type":
        del columns[0]["type_text"]
    else:
        commits = workspace.tables[f"{DEST}.table_commits"]["columns"]
        next(c for c in commits if c["name"] == "job")["type_text"] = "struct<jobId:int>"
    with pytest.raises(SystemExit):
        main([*DELETE, "--yes"])
    assert not workspace.writes


def test_failed_bundle_removal_preserves_tables(workspace):
    workspace.fail = DESTROY
    with pytest.raises(SystemExit):
        main([*DELETE, "--yes"])
    assert workspace.writes == [DESTROY]


def test_schema_changed_during_confirmation_preserves_bundle(workspace, monkeypatch):
    def confirm(prompt):
        workspace.tables[f"{DEST}.collector_runs"]["columns"].pop()
        return "dev"

    monkeypatch.setattr("builtins.input", confirm)
    with pytest.raises(SystemExit):
        main(DELETE)
    assert not workspace.writes


def test_replaced_table_is_never_deleted(workspace, capsys):
    workspace.replace = f"{DEST}.collector_runs"
    with pytest.raises(SystemExit):
        main([*DELETE, "--yes"])
    assert ("tables", "delete", workspace.replace) not in workspace.writes
    assert "was replaced" in capsys.readouterr().err


def test_partial_cleanup_reports_remaining_tables(workspace, capsys):
    workspace.fail = ("tables", "delete", f"{DEST}.collector_state")
    with pytest.raises(SystemExit):
        main([*DELETE, "--yes"])
    assert workspace.writes[-1] == workspace.fail
    error = capsys.readouterr().err
    assert "permission denied" in error
    assert f"{DEST}.table_commits" in error and f"{DEST}.collector_events" not in error
