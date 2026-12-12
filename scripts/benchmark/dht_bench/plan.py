"""Deterministic workloads and trial order. No Spark or Databricks imports."""

from __future__ import annotations

import random
from dataclasses import dataclass
from time import monotonic

BATCHES = {"A": 1, "B": 1, "C": 4, "D": 16, "E": 32}
WORKLOADS = ("first", "idle", "mixed", "small", "busy", "catchup", "cadence")
MODES = ("INLINE", "STANDARD", "PERFORMANCE_OPTIMIZED")


@dataclass(frozen=True)
class Plan:
    tables: int
    methods: str
    workers: tuple[int, ...]
    workloads: tuple[str, ...]
    repeats: int
    minutes: int
    seed: int = 42
    modes: tuple[str, ...] = ("INLINE",)
    padding: int = 0
    depth: int = 40
    active_percent: int = 5
    setup_workers: int = 8

    def __post_init__(self):
        sizes = (
            self.tables,
            self.repeats,
            self.minutes,
            self.depth,
            self.padding,
            self.seed,
            self.active_percent,
            self.setup_workers,
            *self.workers,
        )
        if any(type(n) is not int for n in sizes):
            raise ValueError("Counts, limits and seed must be integers")
        if not self.methods or not set(self.methods) <= BATCHES.keys():
            raise ValueError("Choose methods from ABCDE")
        if not self.workloads or not set(self.workloads) <= set(WORKLOADS):
            raise ValueError("Unknown workload")
        if not self.modes or not set(self.modes) <= set(MODES):
            raise ValueError("Unknown performance mode")
        for options in (self.methods, self.workers, self.workloads, self.modes):
            if len(set(options)) != len(options):
                raise ValueError("Duplicate benchmark option")
        if not self.workers or any(not 1 <= w <= 32 for w in (*self.workers, self.setup_workers)):
            raise ValueError("Worker counts must be between 1 and 32")
        if min(self.repeats, self.minutes, self.depth) < 1 or not 1 <= self.tables <= 10_000:
            raise ValueError("Use 1..10000 tables and positive repeats, minutes and depth")
        if not 0 <= self.padding <= 16_384 or not 1 <= self.active_percent <= 100:
            raise ValueError("Invalid metadata padding or active percentage")

    def trials(self, repeat: int):
        # Keep worker counts ascending and vary the method order on each pass.
        for workers in self.workers:
            order = list(self.methods)
            random.Random(self.seed).shuffle(order)
            offset = repeat % len(order)
            order = order[offset:] + order[:offset]
            for method in order:
                for mode in self.modes:
                    yield Trial(method, workers, mode)

    @property
    def measurements(self):
        rounds = sum(25 if w == "cadence" else 1 for w in self.workloads)
        return rounds * self.repeats * len(list(self.trials(0)))


PROFILES = {
    "smoke": Plan(100, "ABD", (4,), ("mixed",), 1, 30),
    "comparison": Plan(1000, "ABCDE", (1, 4, 8, 16, 32), WORKLOADS[:-1], 3, 240),
    "scale": Plan(10_000, "BD", (8,), ("idle", "mixed"), 2, 360),
}


@dataclass(frozen=True)
class Trial:
    method: str
    workers: int
    mode: str


class BudgetExpired(TimeoutError):
    """Distinguish a planned stop from a remote service timeout."""


class Budget:
    """Stop admitting new work after the deadline. Always allow cleanup."""

    def __init__(self, minutes):
        self.end = monotonic() + minutes * 60

    def remaining(self):
        seconds = int(self.end - monotonic())
        if seconds < 1:
            raise BudgetExpired("Benchmark time budget exhausted")
        return seconds


def changes(plan: Plan, workload: str) -> list[dict[str, int]]:
    """One deterministic batch or 24 logical hours with the same daily volume as mixed."""
    hours = 24 if workload == "cadence" else 1
    schedule = [{} for _ in range(hours)]
    if workload in ("idle", "first"):
        return schedule
    rng = random.Random(plan.seed)
    count = max(1, plan.tables * plan.active_percent // 100)
    if workload == "small":
        count = plan.tables
    for i, index in enumerate(rng.sample(range(plan.tables), count)):
        n = 1 + i % 4
        if workload == "catchup":
            n = plan.depth
        elif workload == "busy" or (workload != "small" and i % 5 == 0):
            n = 5 + i % 4
        name = f"t{index:05}"
        for _ in range(n):
            hour = schedule[rng.randrange(hours)]
            hour[name] = hour.get(name, 0) + 1
    return schedule
