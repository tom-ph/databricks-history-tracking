"""Wrap the existing wheel task in setup and verification tasks in the test copy only."""

from dataclasses import replace

from databricks.bundles.core import Bundle, job_mutator
from databricks.bundles.jobs import Job, NotebookTask, Task, TaskDependency


@job_mutator
def add_checks(bundle: Bundle, job: Job) -> Job:
    [collect] = job.tasks

    def notebook(step, dependencies):
        return Task(
            task_key=step,
            depends_on=dependencies,
            environment_key=collect.environment_key if step == "verify" else None,
            notebook_task=NotebookTask(
                notebook_path="${workspace.file_path}/check",
                base_parameters={
                    "step": step,
                    "catalog": bundle.variables["destination_catalog"],
                    "schema": bundle.target,
                    "run_id": "{{job.run_id}}",
                    "principal": bundle.variables["service_principal_application_id"],
                },
            ),
        )

    return replace(
        job,
        timeout_seconds=900,
        tasks=[
            notebook("setup", []),
            replace(collect, depends_on=[TaskDependency(task_key="setup")]),
            notebook("verify", [TaskDependency(task_key="collect")]),
        ],
    )
