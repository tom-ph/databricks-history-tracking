"""Run a matrix against immutable sources within each measurement round."""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
from uuid import uuid4

from .fixtures import sandbox
from .measure import measure
from .plan import BATCHES, Budget, BudgetExpired, Plan, Trial, changes
from .selection import Shadow, observe_lineage


def run_suite(
    spark,
    tables,
    catalog: str,
    plan: Plan,
    *,
    schema: str = "",
    submit=None,
    lineage_view=None,
    save=None,
    coordinator=None,
):
    """Emit one JSON-compatible record at a time, retaining partial results on timeout."""
    if set(plan.modes) - {"INLINE"} and submit is None:
        raise ValueError("A Jobs submitter is required to compare performance modes")
    if lineage_view and len(lineage_view.split(".")) != 3:
        raise ValueError("Expected a three-part lineage view name")
    suite_id = uuid4().hex
    records = []
    budget = Budget(plan.minutes)

    def emit(kind, **fields):
        record = dict(suite_id=suite_id, kind=kind, **fields)
        if save:
            save(record)
        records.append(record)

    emit(
        "plan",
        config=asdict(plan),
        catalog=catalog,
        measurements=plan.measurements,
        coordinator=coordinator,
    )
    try:
        with sandbox(spark, catalog, plan, budget, schema=schema) as data:
            emit("setup", schema=data.dest.schema, temporary_schema=not schema)
            data.create(tables, suite_id)
            # A user-provided schema needs proof that the current suite owns the fixtures.
            scope = {"suite_id": suite_id} if schema else {}
            # Establish a common starting point for every method, including A.
            seed = measure(
                spark, tables, catalog, data.dest.schema, Trial("B", 8, "INLINE"), **scope
            )
            error = data.check(seed, plan.tables)
            if error:
                raise RuntimeError(f"Invalid initial fixture: {error}")

            def compare(workload, hour, snapshot, expected, delay=0):
                for repeat in range(plan.repeats):
                    for trial in plan.trials(repeat):
                        data.restore(snapshot)
                        remaining = budget.remaining()
                        started_at = datetime.now(timezone.utc).isoformat()
                        if trial.mode == "INLINE":
                            result = measure(
                                spark, tables, catalog, data.dest.schema, trial, **scope
                            )
                        else:
                            result = submit(data.dest, trial, remaining, **scope)
                        measurement = dict(
                            workload=workload,
                            hour=hour,
                            repeat=repeat,
                            max_schedule_delay_hours=delay,
                            started_at=started_at,
                            expected_new=expected,
                            **result,
                        )
                        try:
                            error = data.check(result, expected)
                        except Exception as exc:
                            # The worker already finished and its run ID is needed for billing.
                            emit(
                                "trial",
                                **measurement,
                                validation="incomplete",
                                eligible=False,
                                error=f"Validation interrupted ({type(exc).__name__})",
                            )
                            raise
                        grouped = BATCHES[trial.method] > 1
                        emit(
                            "trial",
                            **measurement,
                            validation="failed" if error else "passed",
                            eligible=not error and (not grouped or result["path"] == "grouped"),
                            error=error,
                        )
                        if error:
                            # Never promote a corrupt result to the next round's seed.
                            raise RuntimeError(f"{trial} failed validation: {error}")

            for workload in plan.workloads:
                daily = workload == "cadence"
                if daily:
                    data.snapshot("day")
                    adaptive = Shadow(data.heads, "adaptive")
                    lineage = Shadow(data.heads, "lineage")
                    seen = {}
                    since = datetime.now(timezone.utc)
                    if not lineage_view:
                        emit("unavailable", strategy="lineage", reason="No view configured")
                schedule = changes(plan, workload)
                for hour, delta in enumerate(schedule, 1):
                    first = workload == "first"
                    if not first:
                        data.snapshot("step")
                    data.change(delta)
                    if daily:
                        emit("shadow", **adaptive.step(hour, delta))
                        if lineage_view:
                            try:
                                signals, seconds = observe_lineage(data, lineage_view, seen, since)
                            except BudgetExpired:
                                raise
                            except Exception as exc:
                                emit("unavailable", strategy="lineage", reason=type(exc).__name__)
                                lineage_view = None
                            else:
                                emit(
                                    "shadow", signal_s=seconds, **lineage.step(hour, delta, signals)
                                )
                    expected = (
                        sum(data.heads.values()) + plan.tables if first else sum(delta.values())
                    )
                    compare(
                        "hourly" if daily else workload, hour, None if first else "step", expected
                    )
                if daily:
                    # Same end-of-day source logs, but start at the original daily checkpoint.
                    delay = max((23 - i for i, step in enumerate(schedule) if step), default=0)
                    compare("daily", 24, "day", sum(sum(step.values()) for step in schedule), delay)
    except BudgetExpired:
        emit("stopped", reason="Time budget exhausted")
    except Exception as exc:
        emit("failed", reason=type(exc).__name__)
        raise
    else:
        emit("complete")
    return records
