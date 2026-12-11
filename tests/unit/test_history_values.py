from __future__ import annotations

from datetime import datetime, timezone

import pytest

from databricks_history_tracking.core.history import commit_records, history_values
from databricks_history_tracking.core.schema import HISTORY_COLUMNS, TABLE_COMMITS
from databricks_history_tracking.core.sql import TableName


class FakeRow:
    """Stands in for pyspark.sql.Row, which converts itself with asDict()."""

    def __init__(self, **fields):
        self._fields = fields

    def asDict(self):
        return dict(self._fields)


def history_row(**overrides):
    row = {
        "version": 7,
        "timestamp": datetime(2026, 12, 1, 10, 0),
        "operation": "DELETE",
        "operationParameters": {"predicate": '["(id = 2)"]'},
        "job": FakeRow(jobId="1", jobName="nightly", jobRunId="2", runId="3"),
        "notebook": None,
        "operationMetrics": {"numDeletedRows": "1"},
        "engineInfo": "Apache-Spark/4.2.0 Delta-Lake/4.4.1",
    }
    row.update(overrides)
    return FakeRow(**row)


def test_takes_values_by_name():
    values = history_values(history_row())

    assert list(values) == [column.name for column in HISTORY_COLUMNS]
    assert values["version"] == 7
    assert values["operation"] == "DELETE"
    assert values["operationMetrics"] == {"numDeletedRows": "1"}


def test_missing_fields_are_null():
    values = history_values(history_row())

    assert values["userName"] is None
    assert values["notebook"] is None


def test_unknown_fields_are_dropped():
    values = history_values(history_row(newColumnFromAFutureRuntime="x"))

    assert "newColumnFromAFutureRuntime" not in values


def test_structs_follow_the_known_fields():
    job = FakeRow(jobId="1", jobName="nightly", unknownField="x")

    values = history_values(history_row(job=job))

    # jobId, jobName, jobRunId, runId, jobOwnerId, triggerType
    assert values["job"] == ("1", "nightly", None, None, None, None)


def test_accepts_mappings():
    values = history_values({"version": 1, "job": {"jobId": "9"}})

    assert values["version"] == 1
    assert values["job"][0] == "9"


def test_rejects_other_types():
    with pytest.raises(TypeError):
        history_values(42)


def test_commit_records():
    collected_at = datetime(2026, 12, 11, tzinfo=timezone.utc)

    [record] = commit_records(
        [history_row()],
        table_id="id-1",
        table=TableName("main", "sales", "orders"),
        run_id="run-1",
        collected_at=collected_at,
    )

    values = dict(zip(TABLE_COMMITS.column_names, record, strict=True))
    assert values["table_id"] == "id-1"
    assert (values["table_catalog"], values["table_schema"], values["table_name"]) == (
        "main",
        "sales",
        "orders",
    )
    assert values["version"] == 7
    assert values["collected_at"] == collected_at
    assert values["run_id"] == "run-1"
