"""Shadow selection over a logical day. The collector still checks all tables."""

from __future__ import annotations

from collections import defaultdict
from time import perf_counter

from databricks_history_tracking.core.sql import TableName, string_literal


class Shadow:
    def __init__(self, names, strategy):
        self.strategy = strategy
        self.last = dict.fromkeys(names, 0)
        self.interval = dict.fromkeys(names, 1)
        self.pending = defaultdict(list)

    def step(self, hour, changes, signals=None, force=()):
        """Decide from prior observations before inspecting this hour's changes."""
        selected = set(force)
        for name, last in self.last.items():
            if self.strategy == "adaptive":
                due = hour - last >= self.interval[name]
            else:
                due = signals is None or name in signals or hour - last >= 6
            if due:
                selected.add(name)
        for name, count in changes.items():
            self.pending[name].extend([hour] * count)
        ages = []
        empty = 0
        for name in selected:
            commits = self.pending.pop(name, [])
            empty += not commits
            self.last[name] = hour
            self.interval[name] = 1 if commits else min(6, self.interval.get(name, 1) * 2)
            ages.extend(hour - arrival for arrival in commits)
        return dict(
            strategy=self.strategy,
            hour=hour,
            checked=len(selected),
            avoided=len(self.last) - len(selected),
            idle_checks=empty,
            changed_skipped=len(changes.keys() - selected),
            pending_commits=sum(map(len, self.pending.values())),
            recovered_late=sum(age > 0 for age in ages),
            max_delay_hours=max(ages, default=0),
        )


def observe_lineage(data, view, seen, since):
    """Only read a supplied projection. Never query the underlying system table."""
    start = perf_counter()
    name = TableName(*view.split(".")).quoted
    rows = data.sql(
        f"SELECT target_table_name, max(event_time) AS latest FROM {name} "
        f"WHERE target_table_catalog = {string_literal(data.dest.catalog)} "
        f"AND target_table_schema = {string_literal(data.dest.schema)} "
        f"AND event_time >= TIMESTAMP {string_literal(since.isoformat())} "
        "GROUP BY target_table_name"
    ).collect()
    signals = set()
    for row in rows:
        key = row.target_table_name
        if key in data.heads and row.latest and (key not in seen or row.latest > seen[key]):
            signals.add(key)
            seen[key] = row.latest
    return signals, perf_counter() - start
