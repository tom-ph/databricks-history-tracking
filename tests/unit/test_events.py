from datetime import datetime, timezone

import pytest

from databricks_history_tracking.core.events import event_record
from databricks_history_tracking.core.schema import COLLECTOR_EVENTS


def event(**overrides):
    fields = {
        "event_type": "gap",
        "object_name": "main.sales.orders",
        "run_id": "r1",
        "detected_at": datetime.now(timezone.utc),
        "table_id": "t1",
        "first_version": 10,
        "last_version": 13,
    }
    return dict(
        zip(COLLECTOR_EVENTS.column_names, event_record(**(fields | overrides)), strict=True)
    )


def test_event_key_survives_retries_and_renames():
    gap = event()
    retry = event(run_id="r2", object_name="main.sales.renamed", message="different text")

    assert gap["object_type"] == "TABLE"
    assert gap["tag_value"] is None
    assert gap["event_id"] == retry["event_id"]
    assert gap["event_id"] != event(event_type="version_regression")["event_id"]
    assert gap["event_id"] != event(last_version=14)["event_id"]
    assert gap["event_id"] != event(table_id="t2")["event_id"]


def test_invalid_tag_identity_includes_the_object_and_original_value():
    def key(kind, name, value):
        row = event_record(
            event_type="invalid_tag",
            object_type=kind,
            object_name=name,
            tag_value=value,
            run_id="r1",
            detected_at=datetime.now(timezone.utc),
        )
        return row[COLLECTOR_EVENTS.column_names.index("event_id")]

    original = key("CATALOG", "main", "Full")
    assert original == key("CATALOG", "main", "Full")
    assert original != key("CATALOG", "main", "FULL")
    assert original != key("CATALOG", "other", "Full")
    assert original != key("SCHEMA", "main", "Full")


def test_gap_requires_an_identity_and_a_valid_interval():
    with pytest.raises(ValueError, match="table_id"):
        event(table_id=None)
    with pytest.raises(ValueError, match="first_version"):
        event(first_version=14)
