"""Optional one-task serverless runs so billing can be attributed per measurement."""

from __future__ import annotations

import json
from datetime import timedelta
from time import perf_counter

from .plan import BudgetExpired


def submitter(client, directory, wheel, *, worker_job_id=None):
    """Run the deployed worker, or submit the standalone notebook with its volume wheel."""
    from databricks.sdk.service import jobs

    workspace_id = client.get_workspace_id()

    def submit(dest, trial, remaining, *, suite_id=""):
        params = dict(
            schema=dest.schema,
            suite_id=suite_id,
            method=trial.method,
            workers=str(trial.workers),
            mode=trial.mode,
        )
        started = perf_counter()
        target = jobs.PerformanceTarget(trial.mode)
        if worker_job_id is not None:
            # The deployed job owns its tags, policy, environment and input paths.
            request = client.jobs.run_now(
                job_id=worker_job_id, job_parameters=params, performance_target=target
            )
        else:
            notebook = directory.removeprefix("/Workspace") + "/worker"
            params.update(directory=directory, wheel=wheel, catalog=dest.catalog)
            request = client.jobs.submit(
                run_name=f"dht-bench-{trial.method}-{trial.workers}-{trial.mode}",
                performance_target=target,
                timeout_seconds=remaining,
                tasks=[
                    jobs.SubmitTask(
                        task_key="collect",
                        max_retries=0,
                        retry_on_timeout=False,
                        disable_auto_optimization=True,
                        notebook_task=jobs.NotebookTask(
                            notebook_path=notebook, base_parameters=params
                        ),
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
        if worker_job_id is not None:
            result["job_id"] = worker_job_id
        return dict(
            **result,
            job_run_id=run.run_id,
            workspace_id=workspace_id,
            job_start_ms=run.start_time,
            job_end_ms=run.end_time,
            job_s=elapsed,
        )

    return submit
