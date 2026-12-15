from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from databricks_history_tracking.core.schema import ALL_TABLES, COLLECTOR_EVENTS
from databricks_history_tracking.core.sql import TableName
from databricks_history_tracking.core.store import Destination
from databricks_history_tracking.unity_catalog import targets
from databricks_history_tracking.unity_catalog.targets import Mode, Target, resolve_tags


@pytest.mark.parametrize(
    ("tags", "expected"),
    [
        ({}, Mode.DISABLED),
        ({"CATALOG": "full"}, Mode.FULL),
        ({"CATALOG": "disabled", "SCHEMA": "full"}, Mode.FULL),
        ({"CATALOG": "full", "SCHEMA": "disabled"}, Mode.DISABLED),
        ({"TABLE": "full", "SCHEMA": "disabled", "CATALOG": "disabled"}, Mode.FULL),
        ({"TABLE": "disabled", "SCHEMA": "full", "CATALOG": "full"}, Mode.DISABLED),
    ],
)
def test_most_specific_valid_tag_wins(tags, expected):
    assert resolve_tags(tags) == (expected, {})


@pytest.mark.parametrize("value", ["aggregated", "Full", " full ", "on", "", None])
def test_invalid_table_tag_inherits_and_keeps_original_value(value):
    assert resolve_tags({"TABLE": value}) == (Mode.DISABLED, {"TABLE": value})
    assert resolve_tags({"CATALOG": "full", "TABLE": value}) == (Mode.FULL, {"TABLE": value})


def test_reports_invalid_tags_even_when_overridden():
    mode, invalid = resolve_tags({"CATALOG": "on", "SCHEMA": "Full", "TABLE": "full"})
    assert mode is Mode.FULL
    assert invalid == {"CATALOG": "on", "SCHEMA": "Full"}


def discover(monkeypatch, rows, tables, run_id="r1", **kwargs):
    monkeypatch.setattr(targets, "_tagged_tables", lambda *args: iter(rows))
    return targets.discover_targets(
        None,
        Destination("main", "history"),
        tables=tables,
        run_id=run_id,
        detected_at=datetime.now(timezone.utc),
        **kwargs,
    )


def test_skip_sdk_for_disabled_and_collector_tables(monkeypatch):
    rows = [(TableName("main", "history", spec.name), {"TABLE": "full"}) for spec in ALL_TABLES]
    rows.append((TableName("main", "sales", "orders"), {"SCHEMA": "disabled"}))
    tables = Mock()
    result = discover(monkeypatch, rows, tables)

    tables.list.assert_not_called()
    assert result.targets == result.events == ()
    assert result.failures == {}


def test_failed_listing_and_missing_ids_are_reported_without_losing_other_tables(monkeypatch):
    def listing(*, schema_name, **kwargs):
        if schema_name == "private":
            raise PermissionError("access denied")
        yield SimpleNamespace(name="ORDERS", table_id="orders-id")
        yield SimpleNamespace(name="sales", table_id=None)
        yield SimpleNamespace(name="unrelated", table_id="other-id")

    tables = Mock()
    tables.list.side_effect = listing
    private = TableName("main", "private", "orders")
    orders = TableName("main", "public", "orders")
    missing = TableName("main", "public", "dropped")
    no_id = TableName("main", "public", "sales")
    rows = [(table, {"TABLE": "full"}) for table in (private, orders, missing, no_id)]
    result = discover(monkeypatch, rows, tables)

    assert tables.list.call_count == 2
    assert result.targets == (Target("orders-id", orders, Mode.FULL),)
    assert set(result.failures) == {private, missing, no_id}
    assert "access denied" in result.failures[private]
    assert str(missing) in result.failures[missing]
    assert str(no_id) in result.failures[no_id]


def test_conflicting_ids_in_one_listing_do_not_select_either_table(monkeypatch):
    orders = TableName("main", "sales", "orders")
    tables = Mock()
    tables.list.return_value = [
        SimpleNamespace(name="orders", table_id="old"),
        SimpleNamespace(name="ORDERS", table_id="new"),
        SimpleNamespace(name="orders", table_id="old"),
    ]

    result = discover(monkeypatch, [(orders, {"TABLE": "full"})], tables)

    assert not result.targets
    assert "Conflicting" in result.failures[orders]


def test_invalid_table_tag_retries_use_the_resolved_identity(monkeypatch):
    tables = Mock()

    def attempt(name, table_id):
        table = TableName("main", "sales", name)
        tables.list.return_value = [SimpleNamespace(name=name, table_id=table_id)]
        return discover(monkeypatch, [(table, {"TABLE": "Full", "SCHEMA": "full"})], tables)

    missing = attempt("orders", None)
    assert missing.failures and not missing.events
    [original] = attempt("orders", "id-1").events
    [renamed] = attempt("sales", "id-1").events
    [replacement] = attempt("orders", "id-2").events
    key = COLLECTOR_EVENTS.column_names.index("event_id")
    assert original[key] == renamed[key]
    assert original[key] != replacement[key]


def test_repeated_parent_tags_produce_one_event_even_without_targets(monkeypatch):
    tables = Mock()
    rows = [
        (TableName("main", "sales", "orders"), {"CATALOG": "on"}),
        (TableName("main", "hr", "employees"), {"CATALOG": "on"}),
    ]
    first = discover(monkeypatch, rows, tables)
    retry = discover(monkeypatch, rows[::-1], tables, "r2")

    tables.list.assert_not_called()
    assert first.targets == ()
    [original] = first.events
    [replayed] = retry.events
    key = COLLECTOR_EVENTS.column_names.index("event_id")
    assert original[key] == replayed[key]
    [custom] = discover(monkeypatch, rows, tables, tracking_tag_name="corp_key").events
    assert custom[key] != original[key]
    assert "corp_key" in custom[COLLECTOR_EVENTS.column_names.index("message")]


def test_blank_tracking_key_is_rejected(monkeypatch):
    with pytest.raises(ValueError, match="tracking_tag_name"):
        discover(monkeypatch, [], Mock(), tracking_tag_name="  ")


@pytest.mark.parametrize("excluded", ["prod", None, {}, ["dev", "  "], [1]])
def test_invalid_catalog_exclusions_are_rejected(monkeypatch, excluded):
    with pytest.raises(ValueError, match="exclude_catalogs"):
        discover(monkeypatch, [], Mock(), exclude_catalogs=excluded)
