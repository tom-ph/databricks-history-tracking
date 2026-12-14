"""Exercise notebook parameters and outputs without a Databricks session."""

import json
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from scripts.benchmark.dht_bench import plan

BENCHMARK = Path(__file__).resolve().parents[2]


@pytest.fixture
def notebook(monkeypatch):
    params = {
        "directory": "/Workspace/Users/test/.bundle/benchmark/dev/files",
        "catalog": "lab",
        "output": "/Volumes/lab/main/test/results",
        "worker_job_id": "42",
        "coordinator_job_id": "12",
        "coordinator_run_id": "34",
    }
    dbutils = Mock()
    dbutils.widgets.get.side_effect = params.__getitem__
    dbutils.widgets.text.side_effect = params.setdefault
    dbutils.widgets.dropdown.side_effect = lambda name, value, choices: params.setdefault(
        name, value
    )
    sdk = Mock()
    sdk.WorkspaceClient.return_value.get_workspace_id.return_value = 91
    modules = SimpleNamespace(
        runner=Mock(), jobs=Mock(), measure=Mock(), report=Mock(), plan=plan, sdk=sdk
    )
    modules.report.summarize.return_value = []
    monkeypatch.setitem(sys.modules, "databricks.sdk", sdk)
    for name in ("runner", "jobs", "measure", "report", "plan"):
        monkeypatch.setitem(sys.modules, f"dht_bench.{name}", getattr(modules, name))
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setattr(Path, "is_dir", lambda path: path.name == "dht_bench")

    def execute(name="run", **options):
        params.update(options)
        runpy.run_path(str(BENCHMARK / f"{name}.py"), {"spark": Mock(), "dbutils": dbutils})
        return json.loads(dbutils.notebook.exit.call_args.args[0])

    return execute, modules


def test_preview_plans_without_touching_workspace_or_storage(notebook):
    execute, modules = notebook
    preview = execute()
    assert preview["measurements"] == 3
    assert preview["plan"]["modes"] == ["INLINE"]
    assert preview["schema"] == "<temporary>"
    modules.sdk.WorkspaceClient.assert_not_called()
    modules.report.Archive.assert_not_called()
    modules.runner.run_suite.assert_not_called()


def test_scale_preview_includes_support_objects_and_counts_trials(notebook):
    execute, modules = notebook
    options = dict(methods="ABCDE", workers=[4, 8, 16], workloads=["mixed"], repeats=1, minutes=540)
    preview = execute(profile="scale", mode="PERFORMANCE_OPTIMIZED", options=json.dumps(options))
    assert preview["measurements"] == 15
    assert preview["plan"]["tables"] == 9900
    assert preview["schema_objects"] == 9910
    assert preview["schema_object_limit"] == 10_000
    modules.sdk.WorkspaceClient.assert_not_called()


@pytest.mark.parametrize("action", ["preview", "run"])
def test_over_quota_override_rejected_before_archiving_or_running(notebook, action):
    execute, modules = notebook
    with pytest.raises(ValueError, match=r"10000 sources .*10 support objects = 10010"):
        execute(action=action, profile="scale", options='{"tables":10000,"workloads":["mixed"]}')
    modules.sdk.WorkspaceClient.assert_not_called()
    modules.report.Archive.assert_not_called()
    modules.runner.run_suite.assert_not_called()


@pytest.mark.parametrize("mode", ["INLINE", "STANDARD"])
def test_coordinator_uses_installed_wheel_and_launches_workers_only_when_requested(notebook, mode):
    execute, modules = notebook
    modules.runner.run_suite.return_value = [{"suite_id": "suite", "kind": "complete"}]
    result = execute(action="run", mode=mode, schema="my_test")
    assert result["suite_id"] == "suite" and result["status"] == "complete"
    args, kwargs = modules.runner.run_suite.call_args
    assert args[2] == "lab" and args[3].modes == [mode]
    assert kwargs["schema"] == "my_test"
    assert kwargs["coordinator"] == {"workspace_id": 91, "job_id": 12, "job_run_id": 34}
    if mode == "INLINE":
        modules.jobs.submitter.assert_not_called()
        assert kwargs["submit"] is None
    else:
        assert modules.jobs.submitter.call_args.kwargs["worker_job_id"] == 42
        assert kwargs["submit"] == modules.jobs.submitter.return_value


def test_report_reuses_archive_and_does_not_repeat_measurements(notebook):
    execute, modules = notebook
    archive = modules.report.Archive.return_value
    archive.load.return_value = [
        {"suite_id": "past", "kind": "plan"},
        {"kind": "shadow", "strategy": "adaptive"},
        {"kind": "stopped", "reason": "Time budget exhausted"},
    ]
    result = execute(action="report", suite_id="past", billing="on")
    assert result["suite_id"] == "past"
    assert result["notes"][0]["reason"] == "Time budget exhausted"
    assert result["shadow"][0]["strategy"] == "adaptive"
    archive.load.assert_called_once_with("past")
    modules.report.billing.assert_called_once()
    modules.runner.run_suite.assert_not_called()
    modules.jobs.submitter.assert_not_called()


def test_report_distinguishes_unavailable_billing_from_no_usage(notebook):
    execute, modules = notebook
    modules.report.Archive.return_value.load.return_value = [
        {"suite_id": "past", "kind": "plan"},
        {"kind": "complete"},
    ]
    modules.report.billing.side_effect = PermissionError("denied")
    result = execute(action="report", suite_id="past", billing="on")
    assert result["status"] == "complete"
    assert result["notes"] == [
        {"kind": "unavailable", "reason": "Billing unavailable (PermissionError)"}
    ]


def test_worker_uses_installed_wheel_and_returns_one_measurement(notebook):
    execute, modules = notebook
    modules.measure.measure.return_value = {"requests": 12}
    result = execute(
        "worker",
        schema="scratch",
        mode="STANDARD",
        workers="8",
        method="D",
        wheel="",
        suite_id="my_suite",
    )
    assert result == {"requests": 12}
    assert modules.measure.measure.call_args.kwargs["suite_id"] == "my_suite"
    assert modules.measure.measure.call_args.args[2:] == (
        "lab",
        "scratch",
        plan.Trial("D", 8, "STANDARD"),
    )
