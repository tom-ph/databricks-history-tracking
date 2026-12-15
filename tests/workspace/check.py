# Databricks notebook source
"""Exercise real Unity Catalog tags and compare the stored commits with the source logs."""

import json
import re
from collections import Counter
from dataclasses import replace
from unittest.mock import patch


def check_recovery(spark, orders, customers, run, rows, *, simulate_expiry):
    """Run after both sources have a checkpoint and customers is at version 0."""
    from databricks_history_tracking import collector
    from databricks_history_tracking.core.history import history_fetcher
    from databricks_history_tracking.core.schema import (
        COLLECTOR_EVENTS,
        COLLECTOR_RUNS,
        COLLECTOR_STATE,
        TABLE_COMMITS,
    )
    from databricks_history_tracking.core.sql import quote

    def states():
        return {r.table_name: r for r in rows(COLLECTOR_STATE)}

    def insert(table):
        spark.sql(f"INSERT INTO {table.quoted} VALUES (1)")

    initial = states()
    assert initial["customers"].last_version == 0
    if simulate_expiry:
        for _ in range(3):
            insert(customers)
    # Fill more than one incremental window, so the reader has to widen its search.
    for _ in range(5):
        insert(orders)
    wrote = False

    def interleaved(session, table):
        fetch = history_fetcher(session, table)

        def read(limit):
            nonlocal wrote
            history = fetch(limit)
            if table == orders and not wrote:
                insert(orders)
                wrote = True
            if table == customers and simulate_expiry:
                # Never change retention or delete files from a managed table.
                return [r for r in history if r.version > 2]
            return history

        return read

    with patch.object(collector, "history_fetcher", interleaved):
        collected = run()
    assert wrote and not collected.failures, collected.failures
    before = states()
    assert before["orders"].last_version == initial["orders"].last_version + 6
    assert before["customers"].last_version == history_fetcher(spark, customers)(1)[0].version

    # Make the discovered name unavailable for exactly one real DESCRIBE HISTORY.
    away = replace(orders, table="orders_away")

    def rename(session, source, target):
        # Local Spark only accepts schema.table as the new name.
        name = target.quoted
        if target.catalog == "spark_catalog":
            name = f"{quote(target.schema)}.{quote(target.table)}"
        session.sql(f"ALTER TABLE {source.quoted} RENAME TO {name}")

    def unavailable(session, table):
        fetch = history_fetcher(session, table)
        if table != orders:
            return fetch

        def read(limit):
            rename(session, orders, away)
            try:
                return fetch(limit)
            finally:
                rename(session, away, orders)

        return read

    insert(orders)
    insert(customers)
    with patch.object(collector, "history_fetcher", unavailable):
        partial = run()
    assert set(partial.failures) == {orders}, partial.failures
    failed = states()
    error = failed["orders"]
    assert error.last_error and "NOT_FOUND" in error.last_error, error.last_error
    assert error.consecutive_failures == 1
    assert error.last_version == before["orders"].last_version
    assert error.last_success_at == before["orders"].last_success_at
    assert failed["customers"].last_version == before["customers"].last_version + 1
    assert not any(
        r.run_id == partial.run_id and r.table_name == "orders" for r in rows(TABLE_COMMITS)
    )

    insert(orders)
    recovered = run()
    assert not recovered.failures, recovered.failures
    final = states()
    assert final["orders"].last_error is None and final["orders"].consecutive_failures == 0
    assert final["orders"].last_version == error.last_version + 2
    runs = {r.run_id: r for r in rows(COLLECTOR_RUNS)}
    for result, status, failures, gaps in (
        (collected, "SUCCESS", 0, 1),
        (partial, "PARTIAL", 1, 0),
        (recovered, "SUCCESS", 0, 0),
    ):
        saved = runs[result.run_id]
        assert (saved.status, saved.tables_failed, saved.gaps_detected) == (status, failures, gaps)

    [gap] = rows(COLLECTOR_EVENTS)
    assert gap.event_type == "gap" and gap.run_id == collected.run_id
    assert gap.table_id == initial["customers"].table_id
    assert (gap.first_version, gap.last_version) == (1, 2)
    expected = Counter()
    for name in ("orders", "customers"):
        assert final[name].table_id == initial[name].table_id
        expected.update(
            (initial[name].table_id, version)
            for version in range(final[name].last_version + 1)
            if name != "customers" or version not in (1, 2)
        )
    commits = rows(TABLE_COMMITS)
    assert Counter((r.table_id, r.version) for r in commits) == expected
    return {
        "gap": [gap.first_version, gap.last_version],
        "interleaved_commits": before["orders"].last_version - initial["orders"].last_version,
        "failed_read": runs[partial.run_id].status,
        "recovered_commits": runs[recovered.run_id].commits_collected,
    }


def main(spark, dbutils):
    from databricks.sdk import WorkspaceClient

    get = dbutils.widgets.get
    schema = get("schema")
    if not re.fullmatch(r"dht_check_[0-9a-f]{32}", schema):
        raise ValueError("Expected an isolated test schema")
    catalog = get("catalog")
    namespace = f"`{catalog.replace('`', '``')}`.`{schema}`"
    client = WorkspaceClient()
    if client.current_user.me().user_name != get("principal"):
        raise RuntimeError("The task is not running as the configured service principal")

    def table(name):
        return f"{namespace}.`{name}`"

    sources = ("orders", "customers")
    if get("step") == "setup":
        if not spark.catalog.tableExists(table("collector_runs")):
            for name in (*sources, "ignored"):
                spark.sql(f"CREATE TABLE {table(name)} (id INT) USING DELTA")
            spark.sql(f"ALTER TABLE {table('ignored')} SET TAGS ('{schema}' = 'disabled')")
            spark.sql(f"ALTER SCHEMA {namespace} SET TAGS ('{schema}' = 'full')")
        # One new commit per run. Customers stays idle on the second pass.
        spark.sql(f"INSERT INTO {table('orders')} VALUES (1)")
        return

    runs = spark.table(table("collector_runs")).collect()
    [current] = [row for row in runs if row.job_run_id == get("run_id")]
    assert current.status == "SUCCESS" and current.tables_checked == len(sources)
    assert current.tables_failed == 0 and current.gaps_detected == 0
    assert spark.table(table("collector_events")).isEmpty()

    expected = Counter()
    heads = {}
    for name in sources:
        table_id = client.tables.get(f"{catalog}.{schema}.{name}").table_id
        history = spark.sql(f"DESCRIBE HISTORY {table(name)}").collect()
        heads[table_id] = max(row.version for row in history)
        expected.update((table_id, name, r.version, r.timestamp, r.operation) for r in history)

    commits = spark.table(table("table_commits"))
    fields = ["table_id", "table_name", "version", "timestamp", "operation"]
    actual = Counter(tuple(row) for row in commits.select(*fields).collect())
    assert actual == expected, f"Missing {expected - actual}, unexpected {actual - expected}"
    states = spark.table(table("collector_state")).select("table_id", "last_version").collect()
    assert len(states) == len(heads) and dict(states) == heads
    summary = {
        "runs": len(runs),
        "version": current.collector_version,
        "tables": current.tables_checked,
        "new_commits": current.commits_collected,
        "total_commits": sum(actual.values()),
    }
    if len(runs) == 2:
        from databricks_history_tracking.collector import run_collector
        from databricks_history_tracking.core.sql import TableName
        from databricks_history_tracking.core.store import Destination

        assert current.commits_collected == 1 and current.tables_up_to_date == 1
        destination = Destination(catalog, schema)

        def run():
            return run_collector(
                spark,
                destination,
                tables=client.tables,
                tracking_tag_name=schema,
                history_batch_size=1,
            )

        def rows(spec):
            return spark.table(destination.table(spec).quoted).collect()

        summary["recovery"] = check_recovery(
            spark,
            TableName(catalog, schema, "orders"),
            TableName(catalog, schema, "customers"),
            run,
            rows,
            simulate_expiry=True,
        )
    else:
        assert len(runs) == 1 and current.commits_collected == sum(expected.values())

    dbutils.notebook.exit(json.dumps(summary))


if "dbutils" in globals():
    main(spark, dbutils)  # noqa: F821
