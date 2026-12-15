"""Resolve the real bundle with a local stand-in for the workspace. Never deploy."""

import json
import shutil
import subprocess
import sys
from pathlib import Path
from zipfile import ZipFile

import pytest

from databricks_history_tracking.main import _arguments

ROOT = Path(__file__).resolve().parents[2]
PRINCIPAL = "00000000-0000-0000-0000-000000000001"


@pytest.fixture
def validate(tmp_path, cli_env):
    # Isolate variable overrides, state, credentials and Git settings from local installations.
    config = (ROOT / "databricks.yml").read_text()
    venv = Path(sys.prefix).as_posix()
    (tmp_path / "databricks.yml").write_text(
        config.replace("venv_path: .venv", f"venv_path: {venv}")
    )
    shutil.copytree(ROOT / "resources", tmp_path / "resources")
    for name in ("README.md", "LICENSE", "pyproject.toml"):
        shutil.copyfile(ROOT / name, tmp_path / name)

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
            env=cli_env,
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
    assert (args.parallelism, args.history_batch_size, args.write_batch_size) == (16, 16, 10000)
    assert args.tracking_tag_name == "history_tracking"
    assert args.exclude_catalogs == []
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
        exclude_catalogs=["dev", "team's test"],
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
    assert args.exclude_catalogs == ["dev", "team's test"]
    assert (args.parallelism, args.history_batch_size, args.write_batch_size) == (4, 1, 500)


def test_allow_no_tags_or_policy_when_explicitly_configured(validate):
    job = validate("prod", job_tags={}, require_usage_policy="false", exclude_catalogs=[])
    assert task_args(job).job_tags == {}
    assert task_args(job).exclude_catalogs == []
    assert not job.get("tags")
    assert "usage_policy_id" not in job


def test_prod_requires_explicit_policy_by_default(validate):
    validate("prod", error="usage_policy_id is required")


def test_reject_too_many_job_tags_before_deployment(validate):
    validate(job_tags={f"key_{i}": "value" for i in range(26)}, error="at most 25 tags")


@pytest.mark.parametrize("excluded", [{"dev": True}, ["prod", "   "]])
def test_reject_invalid_catalog_exclusions_before_deployment(validate, excluded):
    validate(exclude_catalogs=excluded, error="exclude_catalogs")


def test_uninstall_commands_forward_target_and_mode(validate, cli_env, tmp_path):
    validate("prod", usage_policy_id="example-policy")
    # Replace the cleanup script with a probe. No destructive CLI calls in these tests.
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    (scripts / "uninstall.py").write_text(
        "import json, os, sys\n"
        "from pathlib import Path\n"
        "args = [os.environ['DATABRICKS_BUNDLE_TARGET'], *sys.argv[1:]]\n"
        "Path('received.json').write_text(json.dumps(args))\n"
    )
    cli_env.update(
        UV_OFFLINE="1", UV_PROJECT_ENVIRONMENT=sys.prefix, UV_CACHE_DIR=str(tmp_path / "cache")
    )
    for key, flags in (
        ("uninstall_preview", ["--dry-run"]),
        ("uninstall", []),
        ("uninstall_keep_tables", ["--keep-tables"]),
    ):
        subprocess.run(
            ["databricks", "bundle", "run", "-t", "prod", key],
            cwd=tmp_path,
            env=cli_env,
            check=True,
            timeout=60,
        )
        assert json.loads((tmp_path / "received.json").read_text()) == ["prod", *flags]
