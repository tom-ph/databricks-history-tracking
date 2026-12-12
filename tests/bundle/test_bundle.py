"""Resolve the real bundle with a local stand-in for the workspace. Never deploy."""

import json
import os
import shutil
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from zipfile import ZipFile

import pytest

from databricks_history_tracking.main import _arguments

ROOT = Path(__file__).resolve().parents[2]
PRINCIPAL = "00000000-0000-0000-0000-000000000001"


class Workspace(BaseHTTPRequestHandler):
    def do_GET(self):
        path = self.path.partition("?")[0]
        if path == "/api/2.0/preview/scim/v2/Me":
            response = {"id": "123", "userName": "test@example.com", "active": True}
        elif path == "/api/2.0/workspace/get-status":
            response = {"object_type": "DIRECTORY"}
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(response).encode())


@pytest.fixture(scope="module")
def host():
    if not shutil.which("databricks"):
        pytest.skip("Databricks CLI is required for offline bundle validation")
    with ThreadingHTTPServer(("127.0.0.1", 0), Workspace) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


@pytest.fixture
def validate(tmp_path, host):
    # Isolate variable overrides, state, credentials and Git settings from local installations.
    config = (ROOT / "databricks.yml").read_text()
    venv = Path(sys.prefix).as_posix()
    (tmp_path / "databricks.yml").write_text(
        config.replace("venv_path: .venv", f"venv_path: {venv}")
    )
    shutil.copytree(ROOT / "resources", tmp_path / "resources")
    for name in ("README.md", "LICENSE", "pyproject.toml"):
        shutil.copyfile(ROOT / name, tmp_path / name)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("DATABRICKS_", "BUNDLE_VAR_"))}
    env.update(
        HOME=str(tmp_path),
        USERPROFILE=str(tmp_path),
        XDG_CONFIG_HOME=str(tmp_path),
        NO_PROXY="127.0.0.1",
        DATABRICKS_HOST=host,
        DATABRICKS_AUTH_TYPE="pat",
        DATABRICKS_TOKEN="fake-local-token",
        DATABRICKS_CONFIG_FILE=os.devnull,
    )

    def run(target="dev", *, error=None, **variables):
        values = {
            "destination_catalog": "governance",
            "destination_schema": "history",
            "service_principal_application_id": PRINCIPAL,
            **variables,
        }
        overrides = tmp_path / ".databricks" / "bundle" / target / "variable-overrides.json"
        overrides.parent.mkdir(parents=True, exist_ok=True)
        overrides.write_text(json.dumps(values))
        result = subprocess.run(
            ["databricks", "bundle", "validate", "--strict", "-t", target, "-o", "json"],
            cwd=tmp_path,
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        if error:
            assert result.returncode != 0 and error in result.stderr, result.stderr
            return None
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)["resources"]["jobs"]["collector"]

    return run


def task_args(job):
    [task] = job["tasks"]
    params = task["python_wheel_task"]["parameters"]
    for reference, value in (("workspace.id", "1"), ("job.id", "2"), ("job.run_id", "3")):
        params = [arg.replace("{{" + reference + "}}", value) for arg in params]
    return _arguments(params)


def test_daily_serverless_job_and_wheel(validate, tmp_path):
    job = validate()
    assert job["max_concurrent_runs"] == 1
    assert job["performance_target"] == "STANDARD"
    assert job["run_as"] == {"service_principal_name": PRINCIPAL}
    assert job["schedule"] == {
        "quartz_cron_expression": "0 0 1 * * ?",
        "timezone_id": "Europe/Berlin",
        "pause_status": "UNPAUSED",
    }
    args = task_args(job)
    assert (args.destination_catalog, args.destination_schema) == ("governance", "history")
    assert (args.workspace_id, args.job_id, args.job_run_id) == ("1", "2", "3")
    assert (args.parallelism, args.history_batch_size, args.write_batch_size) == (8, 16, 10000)
    assert args.tracking_tag_name == "history_tracking"
    assert "usage_policy_id" not in job and args.usage_policy_id is None
    assert (
        job["tags"]
        == args.job_tags
        == {
            "application": "databricks-history-tracking",
            "component": "collector",
            "environment": "dev",
            "managed_by": "databricks-bundle",
        }
    )
    [task] = job["tasks"]
    [environment] = job["environments"]
    assert task["environment_key"] == environment["environment_key"]
    assert environment["spec"]["environment_version"] == "6"
    assert "job_clusters" not in job
    [pattern] = environment["spec"]["dependencies"]
    # Never pick up an old wheel left behind by a local deployment.
    subprocess.run(["uv", "build", "--wheel", "--out-dir", tmp_path / "dist"], cwd=ROOT, check=True)
    [wheel] = tmp_path.glob(pattern)
    with ZipFile(wheel) as archive:
        assert not any("benchmark" in name or "cost_tags" in name for name in archive.namelist())
    # Import the installed entry point from the wheel alone, without the editable checkout.
    config = task["python_wheel_task"]
    check = """
import sys
from importlib.metadata import distribution
wheel, package, name = sys.argv[1:]
sys.path.insert(0, wheel)
[entry] = distribution(package).entry_points.select(group='console_scripts', name=name)
entry.load()(['--help'])
"""
    subprocess.run(
        [
            sys.executable,
            "-I",
            "-S",
            "-c",
            check,
            wheel,
            config["package_name"],
            config["entry_point"],
        ],
        check=True,
    )


def test_hourly_job_replaces_all_tag_keys_and_snapshots_policy(validate):
    tags = {"CostCenter": "0042", "Team": "Data Platform"}
    job = validate(
        "prod",
        quartz_cron_expression="0 0 * * * ?",
        timezone_id="UTC",
        pause_status="PAUSED",
        job_tags=tags,
        usage_policy_id="example-policy",
        tracking_tag_name="custom_tracking",
        parallelism="4",
        history_batch_size="1",
        write_batch_size="500",
    )
    args = task_args(job)
    assert job["schedule"] == {
        "quartz_cron_expression": "0 0 * * * ?",
        "timezone_id": "UTC",
        "pause_status": "PAUSED",
    }
    assert args.job_tags == job["tags"] == tags
    assert args.usage_policy_id == job["usage_policy_id"] == "example-policy"
    assert args.tracking_tag_name == "custom_tracking"
    assert (args.parallelism, args.history_batch_size, args.write_batch_size) == (4, 1, 500)


def test_allow_no_tags_or_policy_when_explicitly_configured(validate):
    job = validate("prod", job_tags={}, require_usage_policy="false")
    assert task_args(job).job_tags == {}
    assert not job.get("tags")
    assert "usage_policy_id" not in job


def test_prod_requires_explicit_policy_by_default(validate):
    validate("prod", error="usage_policy_id is required")


def test_reject_too_many_job_tags_before_deployment(validate):
    validate(job_tags={f"key_{i}": "value" for i in range(26)}, error="at most 25 tags")
