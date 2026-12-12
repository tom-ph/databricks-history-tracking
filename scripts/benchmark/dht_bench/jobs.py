"""Optional one-task serverless runs so billing can be attributed per measurement."""

from __future__ import annotations

import json
from datetime import timedelta
from time import perf_counter

from .plan import BudgetExpired


def submitter(client, directory, wheel):
    from databricks.sdk.service import jobs

    workspace_id = client.get_workspace_id()
    notebook = directory.removeprefix("/Workspace") + "/worker"

    def submit(dest, trial, remaining):
        params = dict(
            directory=directory,
            wheel=wheel,
            catalog=dest.catalog,
            schema=dest.schema,
            method=trial.method,
            workers=str(trial.workers),
            mode=trial.mode,
        )
        started = perf_counter()
        request = client.jobs.submit(
            run_name=f"dht-bench-{trial.method}-{trial.workers}-{trial.mode}",
            performance_target=jobs.PerformanceTarget(trial.mode),
            timeout_seconds=remaining,
            tasks=[
                jobs.SubmitTask(
                    task_key="collect",
                    notebook_task=jobs.NotebookTask(notebook_path=notebook, base_parameters=params),
                )
            ],
        )
        try:
            run = request.result(timeout=timedelta(seconds=remaining))
        except (TimeoutError, KeyboardInterrupt) as exc:
            client.jobs.cancel_run_and_wait(run_id=request.response.run_id)
            if isinstance(exc, TimeoutError):
                raise BudgetExpired from exc
            raise
        elapsed = perf_counter() - started
        output = client.jobs.get_run_output(run_id=run.tasks[0].run_id)
        if not output.notebook_output or not output.notebook_output.result:
            raise RuntimeError(f"No measurement from serverless run {run.run_id}")
        result = json.loads(output.notebook_output.result)
        effective = getattr(run, "effective_performance_target", None)
        if effective and effective.value != trial.mode:
            raise RuntimeError(f"Unexpected performance target for {run.run_id}: {effective}")
        return dict(**result, job_run_id=run.run_id, workspace_id=workspace_id, job_s=elapsed)

    return submit
