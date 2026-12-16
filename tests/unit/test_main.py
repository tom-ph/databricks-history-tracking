import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from databricks_history_tracking import main
from databricks_history_tracking.core.runs import JobContext, RunMetrics
from databricks_history_tracking.core.store import Destination

ARGS = [
    "--destination-catalog=governance",
    "--destination-schema=history",
    "--tracking-tag-name=track_changes",
    "--parallelism=3",
    "--history-batch-size=4",
    "--write-batch-size=500",
    "--workspace-id=12",
    "--job-id=34",
    "--job-run-id=56",
    '--job-tags={"Team": "Data Platform"}',
    "--usage-policy-id=company",
]


@pytest.fixture
def runtime(monkeypatch):
    session = Mock()
    client = Mock()
    monkeypatch.setitem(sys.modules, "pyspark.sql", SimpleNamespace(SparkSession=session))
    monkeypatch.setitem(sys.modules, "databricks.sdk", SimpleNamespace(WorkspaceClient=client))
    collect = Mock(return_value=SimpleNamespace(run_id="uuid", metrics=RunMetrics()))
    monkeypatch.setattr(main, "run_collector", collect)
    return session, client, collect


def test_wheel_passes_job_context_and_reports_partial_failure(runtime, monkeypatch, capsys):
    session, client, collect = runtime
    collect.return_value.metrics = RunMetrics(tables_collected=2, tables_failed=1)
    monkeypatch.setattr(sys, "argv", ["collect", *ARGS, '--exclude-catalogs=["dev", "lab"]'])

    with pytest.raises(RuntimeError, match=r"uuid.*PARTIAL.*1 of 3 tables failed"):
        main.main()
    collect.assert_called_once_with(
        session.builder.getOrCreate.return_value,
        Destination("governance", "history"),
        tables=client.return_value.tables,
        parallelism=3,
        history_batch_size=4,
        write_batch_size=500,
        tracking_tag_name="track_changes",
        exclude_catalogs=["dev", "lab"],
        job_context=JobContext("12", "34", "56", {"Team": "Data Platform"}, "company"),
    )
    assert "run_id=uuid job_run_id=56" in capsys.readouterr().out


def test_all_tables_failed_is_partial_even_without_any_commits(runtime):
    _, _, collect = runtime
    collect.return_value.metrics = RunMetrics(tables_failed=2)
    with pytest.raises(RuntimeError, match=r"PARTIAL.*2 of 2 tables failed"):
        main.main(ARGS)


def test_allow_partial_still_reports_failures_and_propagates_fatal_errors(runtime, capsys):
    _, _, collect = runtime
    collect.return_value.metrics = RunMetrics(tables_up_to_date=1, tables_failed=1)
    args = [*ARGS, "--no-fail-on-partial"]
    assert main.main(args) is None
    assert "tables_failed=1" in capsys.readouterr().out

    collect.side_effect = RuntimeError("write interrupted")
    with pytest.raises(RuntimeError, match="write interrupted"):
        main.main(args)


@pytest.mark.parametrize("metrics", [RunMetrics(), RunMetrics(tables_collected=1, gaps_detected=1)])
def test_empty_selection_and_gaps_do_not_fail_the_job(runtime, metrics):
    _, _, collect = runtime
    collect.return_value.metrics = metrics
    assert main.main(ARGS) is None


@pytest.mark.parametrize(
    "invalid",
    [
        "--job-id={{job.id}}",
        "--workspace-id=",
        "--job-tags=[]",
        '--job-tags={"tag":42}',
        '--exclude-catalogs="prod"',
        '--exclude-catalogs=["dev",null]',
        "--exclude-catalogs=dev,prod",
    ],
)
def test_invalid_arguments_stop_before_starting_spark(invalid):
    with pytest.raises(SystemExit) as exc:
        main.main([*ARGS, invalid])
    assert exc.value.code == 2
