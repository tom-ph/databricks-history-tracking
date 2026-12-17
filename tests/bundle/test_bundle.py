"""Resolve the real bundle with a local stand-in for the workspace. Never deploy."""

import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
from email.parser import BytesParser
from pathlib import Path
from zipfile import ZipFile

import pytest

from databricks_history_tracking.main import _arguments

ROOT = Path(__file__).resolve().parents[2]
PRINCIPAL = "00000000-0000-0000-0000-000000000001"


@pytest.fixture(scope="module")
def built_bundle(tmp_path_factory):
    # CI uploads these exact files after validation. Local tests build in isolation.
    if directory := os.environ.get("DHT_BUNDLE_DIR"):
        return Path(directory).resolve()
    dist = tmp_path_factory.mktemp("build") / "dist"
    subprocess.run(
        [sys.executable, ROOT / "scripts/build_bundle.py", "--out-dir", dist],
        cwd=ROOT,
        check=True,
    )
    return dist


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


def test_daily_serverless_job_and_wheel(validate, built_bundle):
    job = validate()
    assert job["max_concurrent_runs"] == 1
    assert job["performance_target"] == "STANDARD"
    assert "email_notifications" not in job
    assert "permissions" not in job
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
    assert args.fail_on_partial is True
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
    [wheel] = built_bundle.glob("*.whl")
    assert Path("dist", wheel.name).match(pattern)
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


def test_release_distributions_and_checksums(built_bundle):
    dist = built_bundle
    [wheel] = dist.glob("*.whl")
    [sdist] = dist.glob("*.tar.gz")
    [bundle] = dist.glob("*.zip")
    sbom = dist / "sbom.cdx.json"
    version = wheel.name.split("-")[1]
    package = f"databricks_history_tracking-{version}"
    assert wheel.name == f"{package}-py3-none-any.whl"
    assert sdist.name == f"{package}.tar.gz"
    assert bundle.name == f"databricks-history-tracking-{version}-bundle.zip"
    assert (dist / "SHA256SUMS").read_text().splitlines() == [
        f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}"
        for path in (wheel, sdist, bundle, sbom)
    ]
    with tarfile.open(sdist) as sources, ZipFile(wheel) as binary:
        files = {name.removeprefix(f"{package}/") for name in sources.getnames()}
        expected = {"pyproject.toml", "README.md", "LICENSE", "PKG-INFO"}
        expected.update(
            path.relative_to(ROOT).as_posix()
            for path in (ROOT / "src/databricks_history_tracking").rglob("*.py")
        )
        assert files - {".gitignore"} == expected
        for metadata in (
            sources.extractfile(f"{package}/PKG-INFO").read(),
            binary.read(f"{package}.dist-info/METADATA"),
        ):
            info = BytesParser().parsebytes(metadata)
            assert info["Name"] == "databricks-history-tracking"
            assert info["Version"] == version
            assert info["Requires-Dist"] is None
            assert info["License-Expression"] == "Apache-2.0"


def test_sbom_matches_deployment_requirements(built_bundle):
    [bundle] = built_bundle.glob("*.zip")
    [wheel] = built_bundle.glob("*.whl")
    with ZipFile(bundle) as archive:
        requirements = archive.read("requirements.txt").decode()
    sbom = json.loads((built_bundle / "sbom.cdx.json").read_text(encoding="utf-8"))
    assert (sbom["bomFormat"], sbom["specVersion"]) == ("CycloneDX", "1.5")
    root = sbom["metadata"]["component"]
    assert root["name"] == "databricks-history-tracking"
    assert root["version"] == wheel.name.split("-")[1]
    pins = set(re.findall(r"^([\w.-]+)==([^\s;]+)", requirements, re.MULTILINE))
    assert {name for name, _ in pins} == {"databricks-bundles"}
    assert {(c["name"], c["version"]) for c in sbom["components"]} == pins
    graph = {node["ref"]: node.get("dependsOn", []) for node in sbom["dependencies"]}
    assert set(graph[root["bom-ref"]]) == {c["bom-ref"] for c in sbom["components"]}


def test_prebuilt_bundle_installs_and_resolves(built_bundle, cli_env, tmp_path):
    [wheel] = built_bundle.glob("*.whl")
    [bundle] = built_bundle.glob("*.zip")
    with ZipFile(bundle) as archive:
        assert set(archive.namelist()) == {
            ".python-version",
            "LICENSE",
            "README.md",
            "databricks.yml",
            f"dist/{wheel.name}",
            "requirements.txt",
            "resources/collector.job.yml",
            "resources/cost_tags.py",
            "scripts/uninstall.py",
            "variable-overrides.example.json",
        }
        archive.extractall(tmp_path)
    included = tmp_path / "dist" / wheel.name
    assert included.read_bytes() == wheel.read_bytes()

    # Install as a user would, without the checkout's virtual environment. This needs the
    # package index: uv sync reads URLs from the lockfile and never caches the index page.
    env = dict(os.environ)
    for key in ("VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT", "PYTHONPATH"):
        env.pop(key, None)

    def uv(*args):
        subprocess.run(["uv", *args], cwd=tmp_path, env=env, check=True, timeout=60)

    uv("venv", "--python", sys.executable)
    uv("pip", "install", "--python", ".venv", "--require-hashes", "-r", "requirements.txt")

    values = json.loads((tmp_path / "variable-overrides.example.json").read_text())
    assert values["job_permissions"] == []
    values.update(
        service_principal_application_id=PRINCIPAL,
        destination_catalog="governance",
        destination_schema="history",
        usage_policy_id="example-policy",
    )
    for target in ("dev", "prod"):
        if target == "prod":
            values["job_permissions"] = [{"group_name": "operations", "level": "CAN_MANAGE_RUN"}]
        overrides = tmp_path / ".databricks" / "bundle" / target / "variable-overrides.json"
        overrides.parent.mkdir(parents=True, exist_ok=True)
        overrides.write_text(json.dumps(values))
        config = json.loads(
            subprocess.check_output(
                ["databricks", "bundle", "validate", "--strict", "-t", target, "-o", "json"],
                cwd=tmp_path,
                env=cli_env,
                timeout=60,
            )
        )
        assert not config.get("artifacts")
        job = config["resources"]["jobs"]["collector"]
        assert job["schedule"]["pause_status"] == "PAUSED"
        if target == "dev":
            assert "permissions" not in job
        else:
            assert values["job_permissions"][0] in job["permissions"]
        args = task_args(job)
        assert args.destination_catalog == "governance"
        assert args.fail_on_partial is True
        [environment] = job["environments"]
        [dependency] = environment["spec"]["dependencies"]
        assert tmp_path / dependency == included
    preview = config["scripts"]["uninstall_preview"]["content"]
    subprocess.run([*shlex.split(preview), "--help"], cwd=tmp_path, env=env, check=True, timeout=60)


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
        fail_on_partial="false",
        notification_emails=["data-platform@example.com", "oncall@example.com"],
        serverless_performance_mode="PERFORMANCE_OPTIMIZED",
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
    assert args.fail_on_partial is False
    assert job["performance_target"] == "PERFORMANCE_OPTIMIZED"
    assert job["email_notifications"] == {
        "on_failure": ["data-platform@example.com", "oncall@example.com"]
    }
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


def test_job_permissions_keep_deployer_as_owner_and_run_as_unchanged(validate):
    grants = [
        {"group_name": "Data Analysts", "level": "CAN_VIEW"},
        {"user_name": "operator@example.com", "level": "CAN_MANAGE_RUN"},
        {"service_principal_name": "00000000-0000-0000-0000-000000000002", "level": "CAN_MANAGE"},
    ]
    job = validate(job_permissions=grants)
    expected = [*grants, {"user_name": "test@example.com", "level": "IS_OWNER"}]
    assert len(job["permissions"]) == len(expected)
    assert all(grant in job["permissions"] for grant in expected)
    assert job["run_as"] == {"service_principal_name": PRINCIPAL}


@pytest.mark.parametrize(
    "grants",
    [
        {"group_name": "team", "level": "CAN_VIEW"},
        [{"user_name": "other@example.com", "level": "IS_OWNER"}],
        [{"group_name": "team", "level": "CAN_RUN"}],
        [{"level": "CAN_MANAGE"}],
        [{"group_name": "   ", "level": "CAN_VIEW"}],
        [{"group_name": "team", "user_name": "a@example.com", "level": "CAN_MANAGE"}],
        [
            {"group_name": "team", "level": "CAN_MANAGE"},
            {"group_name": "team", "level": "CAN_VIEW"},
        ],
    ],
)
def test_reject_invalid_job_permissions_before_deployment(validate, grants):
    validate(job_permissions=grants, error="job_permissions")


def test_reject_invalid_fail_on_partial_before_deployment(validate):
    validate(fail_on_partial="no", error="fail_on_partial must be true or false")


def test_reject_unknown_performance_mode_before_deployment(validate):
    validate(serverless_performance_mode="FAST", error="FAST")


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
        ("uninstall_delete_tables", ["--delete-tables"]),
    ):
        subprocess.run(
            ["databricks", "bundle", "run", "-t", "prod", key],
            cwd=tmp_path,
            env=cli_env,
            check=True,
            timeout=60,
        )
        assert json.loads((tmp_path / "received.json").read_text()) == ["prod", *flags]
