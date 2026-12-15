import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from databricks_history_tracking import main
from databricks_history_tracking.core.runs import JobContext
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


def test_wheel_passes_job_context_and_returns_success_for_partial_run(monkeypatch, capsys):
    session = Mock()
    client = Mock()
    monkeypatch.setitem(sys.modules, "pyspark.sql", SimpleNamespace(SparkSession=session))
    monkeypatch.setitem(sys.modules, "databricks.sdk", SimpleNamespace(WorkspaceClient=client))
    collect = Mock(return_value=SimpleNamespace(run_id="uuid", metrics=Mock(tables_failed=1)))
    monkeypatch.setattr(main, "run_collector", collect)
    monkeypatch.setattr(sys, "argv", ["collect", *ARGS, '--exclude-catalogs=["dev", "lab"]'])

    assert main.main() is None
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
