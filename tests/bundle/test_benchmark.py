"""Verify the standalone benchmark deployment with the actual CLI and local API fixtures."""

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
BENCHMARK = Path("scripts/benchmark")


@pytest.fixture
def bundle(tmp_path, cli_env):
    directory = tmp_path / BENCHMARK
    shutil.copytree(
        ROOT / BENCHMARK,
        directory,
        ignore=shutil.ignore_patterns(".databricks", "__pycache__", "dist", ".ruff_cache"),
    )
    overrides = directory / ".databricks/bundle/dev/variable-overrides.json"
    overrides.parent.mkdir(parents=True)

    def run(*args, **variables):
        config = {"catalog": "lab", "output": "/Volumes/lab/main/test/results", **variables}
        overrides.write_text(json.dumps(config))
        result = subprocess.run(
            ["databricks", "bundle", *args, "-t", "dev", "-o", "json"],
            cwd=directory,
            env=cli_env,
            capture_output=True,
            text=True,
            timeout=90,
        )
        assert result.returncode == 0, result.stderr
        return result.stdout

    return run


def test_preview_only_and_workspace_notebooks(bundle):
    config = json.loads(bundle("validate", "--strict"))
    assert config["bundle"]["name"] == "databricks-history-tracking-benchmark"
    jobs = config["resources"]["jobs"]
    assert set(jobs) == {"benchmark", "benchmark_worker"}
    for key, name in (("benchmark", "run"), ("benchmark_worker", "worker")):
        job = jobs[key]
        assert "schedule" not in job and "trigger" not in job and "git_source" not in job
        assert "usage_policy_id" not in job
        assert job["tags"]["component"] == "benchmark"
        assert job["max_concurrent_runs"] == 1
        [task] = job["tasks"]
        assert task["max_retries"] == 0
        assert task["retry_on_timeout"] is False
        assert task["disable_auto_optimization"] is True
        notebook = task["notebook_task"]
        assert notebook["source"] == "WORKSPACE"
        params = notebook["base_parameters"]
        assert params["catalog"] == "lab"
        assert notebook["notebook_path"] == params["directory"] + "/" + name
        if key == "benchmark":
            assert params["schema"] == ""
            assert params["worker_job_id"] == "${resources.jobs.benchmark_worker.id}"
            defaults = {p["name"]: p["default"] for p in job["parameters"]}
            assert (defaults["action"], defaults["profile"], defaults["mode"]) == (
                "preview",
                "smoke",
                "INLINE",
            )
    sync = bundle("sync", "--full", "--dry-run")
    uploaded = json.loads(sync.splitlines()[-1])["put"]
    modules = (ROOT / BENCHMARK / "dht_bench").glob("*.py")
    assert set(uploaded) == {"run.py", "worker.py", *(f"dht_bench/{p.name}" for p in modules)}


def test_both_jobs_use_the_same_local_wheel_and_cost_settings(bundle, tmp_path, cli_env):
    for name in ("pyproject.toml", "uv.lock", "README.md", "LICENSE", ".gitignore"):
        shutil.copyfile(ROOT / name, tmp_path / name)
    shutil.copytree(ROOT / "src", tmp_path / "src")
    # Keep uv's cache available even with an isolated home directory.
    cli_env.update(
        UV_CACHE_DIR=subprocess.check_output(["uv", "cache", "dir"], text=True).strip(),
        UV_PYTHON=sys.executable,
        UV_OFFLINE="1",
        DATABRICKS_BUNDLE_ENGINE="direct",
    )
    tags = {"Team": "Data", "CostCenter": "0042"}
    plan = json.loads(bundle("plan", job_tags=tags, usage_policy_id="example-policy"))["plan"]
    wheels = set()
    for key in ("benchmark", "benchmark_worker"):
        job = plan[f"resources.jobs.{key}"]["new_state"]["value"]
        assert job["tags"] == tags
        assert job["usage_policy_id"] == "example-policy"
        [environment] = job["environments"]
        assert job["tasks"][0]["environment_key"] == environment["environment_key"]
        [wheel] = environment["spec"]["dependencies"]
        assert wheel.startswith("/Workspace/") and wheel.endswith(".whl")
        wheels.add(wheel)
    assert len(wheels) == 1


def test_empty_tag_override_applies_to_both_jobs(bundle):
    config = json.loads(bundle("validate", "--strict", job_tags={}))
    assert all(not job.get("tags") for job in config["resources"]["jobs"].values())


def test_existing_schema_is_configured_on_coordinator_and_forwarded_at_run_time(bundle):
    config = json.loads(bundle("validate", "--strict", schema="team_benchmark"))
    jobs = config["resources"]["jobs"]
    params = jobs["benchmark"]["tasks"][0]["notebook_task"]["base_parameters"]
    assert (params["catalog"], params["schema"]) == ("lab", "team_benchmark")
    assert {"schema", "suite_id"} <= {p["name"] for p in jobs["benchmark_worker"]["parameters"]}
