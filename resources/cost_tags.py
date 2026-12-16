"""Configure job tags, the usage policy and complex wheel arguments at deployment."""

import json
from dataclasses import replace

from databricks.bundles.core import Bundle, job_mutator
from databricks.bundles.jobs import Job


def _boolean(bundle: Bundle, name: str) -> bool:
    value = str(bundle.variables[name]).lower()
    if value not in {"true", "false"}:
        raise ValueError(f"{name} must be true or false")
    return value == "true"


@job_mutator
def configure_collector(bundle: Bundle, job: Job) -> Job:
    tags = bundle.variables["job_tags"]
    if not isinstance(tags, dict) or any(
        not isinstance(key, str) or not key.strip() or not isinstance(value, str)
        for key, value in tags.items()
    ):
        raise ValueError("job_tags must map non-empty keys to string values")
    if len(tags) > 25:
        raise ValueError("Databricks jobs support at most 25 tags")

    excluded = bundle.variables["exclude_catalogs"]
    if not isinstance(excluded, list) or not all(
        isinstance(name, str) and name.strip() for name in excluded
    ):
        raise ValueError("exclude_catalogs must be a list of non-empty catalog names")

    policy = bundle.variables["usage_policy_id"].strip()
    if _boolean(bundle, "require_usage_policy") and not policy:
        raise ValueError(f"An explicit usage_policy_id is required for {bundle.target}")

    # Pass a snapshot without granting the run-as principal access to the Jobs API.
    [task] = job.tasks
    wheel = task.python_wheel_task
    parameters = [*wheel.parameters, f"--job-tags={json.dumps(tags, sort_keys=True)}"]
    if excluded:
        parameters.append(f"--exclude-catalogs={json.dumps(excluded)}")
    if not _boolean(bundle, "fail_on_partial"):
        parameters.append("--no-fail-on-partial")
    if policy:
        parameters.append(f"--usage-policy-id={policy}")
    task = replace(task, python_wheel_task=replace(wheel, parameters=parameters))
    return replace(job, tags=tags, usage_policy_id=policy or None, tasks=[task])
