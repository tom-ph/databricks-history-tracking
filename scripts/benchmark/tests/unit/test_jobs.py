import json
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from scripts.benchmark.dht_bench.jobs import submitter
from scripts.benchmark.dht_bench.plan import BudgetExpired, Trial


@pytest.fixture
def client(monkeypatch):
    models = SimpleNamespace(
        PerformanceTarget=str, SubmitTask=SimpleNamespace, NotebookTask=SimpleNamespace
    )
    monkeypatch.setitem(sys.modules, "databricks.sdk.service", SimpleNamespace(jobs=models))
    client = Mock()
    client.get_workspace_id.return_value = 91
    request = client.jobs.submit.return_value
    client.jobs.run_now.return_value = request
    request.response.run_id = 234
    request.result.return_value = SimpleNamespace(
        run_id=234, start_time=1000, end_time=3000, tasks=[SimpleNamespace(run_id=567)]
    )
    client.jobs.get_run_output.return_value.notebook_output.result = json.dumps({"requests": 12})
    return client


@pytest.mark.parametrize("mode", ["STANDARD", "PERFORMANCE_OPTIMIZED"])
def test_one_trial_one_billing_id(client, mode):
    launch = submitter(client, "/Workspace/Users/me/scripts/benchmark", "/Volumes/a/b/c/dht.whl")
    dest = SimpleNamespace(catalog="test", schema="scratch")
    result = launch(dest, Trial("D", 8, mode), 600, suite_id="current")
    params = client.jobs.submit.call_args.kwargs
    assert params["performance_target"] == mode and params["timeout_seconds"] == 600
    [task] = params["tasks"]
    assert task.max_retries == 0
    assert task.retry_on_timeout is False
    assert task.disable_auto_optimization is True
    assert task.notebook_task.notebook_path == "/Users/me/scripts/benchmark/worker"
    assert task.notebook_task.base_parameters["method"] == "D"
    assert task.notebook_task.base_parameters["schema"] == "scratch"
    assert task.notebook_task.base_parameters["suite_id"] == "current"
    client.jobs.get_run_output.assert_called_once_with(run_id=567)
    assert result["workspace_id"] == 91 and result["job_run_id"] == 234
    assert (result["job_start_ms"], result["job_end_ms"]) == (1000, 3000)
    assert result["requests"] == 12


@pytest.mark.parametrize("mode", ["STANDARD", "PERFORMANCE_OPTIMIZED"])
def test_bundle_reuses_tagged_worker_for_both_modes(client, mode):
    launch = submitter(client, "/Workspace/project", "", worker_job_id=42)
    dest = SimpleNamespace(catalog="test", schema="scratch")
    result = launch(dest, Trial("B", 8, mode), 600, suite_id="current")
    client.jobs.submit.assert_not_called()
    client.jobs.run_now.assert_called_once_with(
        job_id=42,
        performance_target=mode,
        job_parameters={
            "schema": "scratch",
            "suite_id": "current",
            "method": "B",
            "workers": "8",
            "mode": mode,
        },
    )
    client.jobs.get_run_output.assert_called_once_with(run_id=567)
    assert (result["workspace_id"], result["job_id"], result["job_run_id"]) == (91, 42, 234)


@pytest.mark.parametrize("worker_job_id", [None, 42])
def test_timeout_cancels_worker_before_releasing_schema(client, worker_job_id):
    launch = submitter(client, "/Workspace/project", "wheel", worker_job_id=worker_job_id)
    client.jobs.submit.return_value.result.side_effect = TimeoutError
    with pytest.raises(BudgetExpired):
        launch(SimpleNamespace(catalog="c", schema="s"), Trial("B", 8, "STANDARD"), 60)
    client.jobs.cancel_run_and_wait.assert_called_once_with(run_id=234)
