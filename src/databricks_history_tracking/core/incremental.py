"""Incremental read of a Delta table's history.

For each table the collector saves the last version it collected. This module
decides which commits to read next and identifies versions missing from the
source log. An interrupted run may already have saved some of those versions.

History is read through a ``fetch`` callable, so this module does not depend on
Spark and can be tested without a cluster.

The collector first reads a small window of recent commits. When that window
covers the new versions it can return immediately. If it needs another read,
the two reads see the Delta log at different times: if
commits arrive in between, a read sized on ``head`` stops short of the saved
version, and the versions it misses look expired although they are still in the
log. A gap is therefore reported only when a read reaches the oldest commit
still in the log. This holds because the history in the log is always a
contiguous run of the newest versions: log cleanup removes only the oldest
commits.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any, Generic, Protocol, TypeVar

DEFAULT_MARGIN = 10
"""Commits read beyond the expected count, to absorb commits written during the read."""

DEFAULT_MAX_READS = 16
"""Most ``fetch`` calls for one table, the ``head`` read included."""


class Commit(Protocol):
    """A row of ``DESCRIBE HISTORY``. Only the version is used here."""

    @property
    def version(self) -> int: ...


C = TypeVar("C", bound=Commit)

Fetch = Callable[[int | None], Sequence[C]]
"""Returns the newest ``limit`` commits of a table, newest first, like
``DESCRIBE HISTORY t LIMIT limit``. ``None`` returns every commit still in the log."""


class Status(str, Enum):
    """What the read found."""

    UP_TO_DATE = "up_to_date"
    """No commit after the saved version."""

    COLLECTED = "collected"
    """New commits were read."""

    VERSION_REGRESSION = "version_regression"
    """The newest version in the log is not newer than the saved one, although
    it should be. The saved version is kept."""


@dataclass(frozen=True)
class VersionRange:
    """Versions from ``first`` to ``last``, both included."""

    first: int
    last: int

    def __post_init__(self) -> None:
        if self.first > self.last:
            raise ValueError(f"empty version range: {self.first}..{self.last}")

    def missing_from(self, versions: Iterable[int]) -> tuple[VersionRange, ...]:
        """Return the missing subranges given available versions in ascending order."""
        missing: list[VersionRange] = []
        expected = self.first
        for version in versions:
            if version < expected:
                continue
            if version > self.last:
                break
            if version > expected:
                missing.append(VersionRange(expected, version - 1))
            expected = version + 1
        if expected <= self.last:
            missing.append(VersionRange(expected, self.last))
        return tuple(missing)


@dataclass(frozen=True)
class TableRead(Generic[C]):
    """Result of reading the history of one table."""

    status: Status

    commits: tuple[C, ...]
    """Commits after the saved version, oldest first, one per version."""

    gaps: tuple[VersionRange, ...]
    """Versions missing from the log, excluding any verified in the destination."""

    last_version: int
    """Version to save in the state: the newest one read, or the saved one if
    nothing was read."""

    head: int
    """Newest version in the log, as seen by the last read."""

    reads: int
    """Number of ``fetch`` calls."""


class HistoryReadError(Exception):
    """The history of a table could not be read."""


class EmptyHistoryError(HistoryReadError):
    """A read returned no commits."""


class TooManyReadsError(HistoryReadError):
    """Commits kept arriving faster than the read could reach the saved version."""


def read_new_commits(
    fetch: Fetch[C],
    last_version: int | None,
    *,
    initial_limit: int | None = None,
    margin: int = DEFAULT_MARGIN,
    max_reads: int = DEFAULT_MAX_READS,
) -> TableRead[C]:
    """Read the commits of a table that come after ``last_version``.

    ``last_version`` is the version saved by the previous run, or ``None`` if the
    table was never collected. In that case the whole history still in the log is
    read, and versions that expired before tracking started are not gaps.

    By default the first request reads the whole log for a new table and the
    latest commit for an existing table. Set ``initial_limit`` to start with a
    bounded window instead. Reuse it if it covers the requested history.
    Otherwise read the newest ``head - last_version + margin`` commits:

    - if the read reaches ``last_version + 1``, it is complete;
    - if it returned fewer rows than the limit, it reached the oldest commit in
      the log, and the versions it misses have expired;
    - if it returned as many rows as the limit, commits may have arrived after
      ``head`` was read: the read is repeated with twice the limit.

    This function sees only the source log. Use ``history.read_table_history``
    to check its candidate gaps against the destination before reporting them.

    Raises:
        EmptyHistoryError: a read returned no commits.
        TooManyReadsError: the read did not complete within ``max_reads`` calls.
    """
    if initial_limit is not None and initial_limit < 1:
        raise ValueError(f"initial_limit must be positive, got {initial_limit}")
    if margin < 0:
        raise ValueError(f"margin must be >= 0, got {margin}")
    if max_reads < 2:
        raise ValueError(f"max_reads must be >= 2, got {max_reads}")

    limit = initial_limit
    if limit is None and last_version is not None:
        limit = 1
    rows = _read(fetch, limit)
    reads = 1
    if last_version is None:
        # A saturated window ending above zero may hide older, unexpired commits.
        if limit is not None and len(rows) >= limit and _oldest(rows) > 0:
            rows = _read(fetch, None)
            reads += 1
        commits = _by_version(rows)
        newest = commits[-1].version
        return TableRead(
            status=Status.COLLECTED,
            commits=commits,
            gaps=_missing(commits, first=commits[0].version),
            last_version=newest,
            head=newest,
            reads=reads,
        )

    head = _newest(rows)
    if head == last_version:
        return _nothing_read(Status.UP_TO_DATE, last_version, head, reads)
    if head < last_version:
        return _nothing_read(Status.VERSION_REGRESSION, last_version, head, reads)

    assert limit is not None
    while len(rows) >= limit and _oldest(rows) > last_version + 1:
        if reads == max_reads:
            raise TooManyReadsError(
                f"{reads} reads did not reach version {last_version + 1}: "
                "commits keep arriving faster than they are read"
            )
        limit = head - last_version + margin if reads == 1 else limit * 2
        rows = _read(fetch, limit)
        reads += 1

    head = _newest(rows)
    if head <= last_version:
        # The log went back to an older version between the two reads.
        return _nothing_read(Status.VERSION_REGRESSION, last_version, head, reads)

    commits = _by_version(row for row in rows if row.version > last_version)
    return TableRead(
        status=Status.COLLECTED,
        commits=commits,
        gaps=_missing(commits, first=last_version + 1),
        last_version=commits[-1].version,
        head=head,
        reads=reads,
    )


def _read(fetch: Fetch[C], limit: int | None) -> Sequence[C]:
    rows = fetch(limit)
    if not rows:
        raise EmptyHistoryError("DESCRIBE HISTORY returned no commits")
    return rows


def _nothing_read(status: Status, last_version: int, head: int, reads: int) -> TableRead[Any]:
    return TableRead(
        status=status,
        commits=(),
        gaps=(),
        last_version=last_version,
        head=head,
        reads=reads,
    )


def _newest(rows: Iterable[Commit]) -> int:
    return max(row.version for row in rows)


def _oldest(rows: Iterable[Commit]) -> int:
    return min(row.version for row in rows)


def _by_version(rows: Iterable[C]) -> tuple[C, ...]:
    """One commit per version, oldest first."""
    unique: dict[int, C] = {}
    for row in rows:
        unique.setdefault(row.version, row)
    return tuple(unique[version] for version in sorted(unique))


def _missing(commits: Sequence[Commit], first: int) -> tuple[VersionRange, ...]:
    """Find gaps up to the newest commit in a nonempty, ordered history."""
    interval = VersionRange(first, commits[-1].version)
    return interval.missing_from(commit.version for commit in commits)
