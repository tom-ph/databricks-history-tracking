"""Resolve the workspace check offline. No real deployment or warehouse is needed."""

import json
import subprocess
from uuid import uuid4

import pytest

from tests.workspace.run import check_deployment, stage


def test_isolated_workspace_check(tmp_path, cli_env):
    target = f"dht_check_{uuid4().hex}"
    dev = {
        "destination_catalog": "lab",
        "destination_schema": "existing",
        "tracking_tag_name": "history_tracking",
        "service_principal_application_id": "00000000-0000-0000-0000-000000000001",
        "usage_policy_id": "test-policy",
        "pause_status": "UNPAUSED",
    }
    stage(tmp_path, target, dev)

    def bundle(*args):
        return subprocess.check_output(
            ["databricks", "bundle", *args, "-t", target, "-o", "json"],
            cwd=tmp_path,
            env=cli_env,
            timeout=60,
            text=True,
        )

    config = json.loads(bundle("validate", "--strict"))
    check_deployment(config, target, dev)
    job = config["resources"]["jobs"]["collector"]
    assert job["usage_policy_id"] == "test-policy"
    tasks = {task["task_key"]: task for task in job["tasks"]}
    assert tasks["collect"]["depends_on"] == [{"task_key": "setup"}]
    assert tasks["verify"]["depends_on"] == [{"task_key": "collect"}]
    assert tasks["verify"]["environment_key"] == tasks["collect"]["environment_key"]
    for key in ("setup", "verify"):
        notebook = tasks[key]["notebook_task"]
        assert notebook["notebook_path"] == config["workspace"]["file_path"] + "/check"
        assert notebook["base_parameters"]["schema"] == target
    files = json.loads(bundle("sync", "--full", "--dry-run").splitlines()[-1])["put"]
    assert set(files) == {"check.py", "README.md", "LICENSE"}
    job["schedule"]["pause_status"] = "UNPAUSED"
    with pytest.raises(ValueError, match="Refusing to run"):
        check_deployment(config, target, dev)
