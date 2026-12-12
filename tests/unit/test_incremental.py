from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

import pytest

from databricks_history_tracking.core.incremental import (
    EmptyHistoryError,
    Status,
    TableRead,
    TooManyReadsError,
    VersionRange,
    read_new_commits,
)


@dataclass(frozen=True)
class FakeCommit:
    version: int


@dataclass
class FakeLog:
    """In-memory Delta log holding the versions from ``oldest`` to ``head``.

    ``before_read`` maps a call number, starting at 1, to a change applied to
    the log just before that call: it simulates commits written during the read.
    """

    oldest: int
    head: int
    holes: frozenset[int] = field(default_factory=frozenset)
    before_read: dict[int, Callable[[FakeLog], None]] = field(default_factory=dict)
    calls: list[int | None] = field(default_factory=list)

    def commit(self, count: int = 1) -> None:
        self.head += count

    def __call__(self, limit: int | None) -> list[FakeCommit]:
        self.calls.append(limit)
        change = self.before_read.get(len(self.calls))
        if change:
            change(self)
        newest_first = [
            FakeCommit(v) for v in range(self.head, self.oldest - 1, -1) if v not in self.holes
        ]
        return newest_first if limit is None else newest_first[:limit]


def commits_before_read(call: int, count: int) -> dict[int, Callable[[FakeLog], None]]:
    return {call: lambda log: log.commit(count)}


def versions(read: TableRead[FakeCommit]) -> list[int]:
    return [commit.version for commit in read.commits]


class TestFirstRun:
    @pytest.mark.parametrize(
        ("oldest", "head", "limits"),
        [(0, 3, [4]), (30, 32, [4]), (30, 33, [4, None]), (0, 10, [4, None])],
    )
    def test_bounded_first_read_never_truncates_the_log(self, oldest, head, limits):
        log = FakeLog(oldest=oldest, head=head)

        read = read_new_commits(log, None, initial_limit=4)

        assert versions(read) == list(range(oldest, head + 1))
        assert read.gaps == ()
        assert log.calls == limits

    def test_reads_the_whole_history(self):
        log = FakeLog(oldest=0, head=5)

        read = read_new_commits(log, None)

        assert read.status is Status.COLLECTED
        assert versions(read) == [0, 1, 2, 3, 4, 5]
        assert read.gaps == ()
        assert read.last_version == 5
        assert log.calls == [None]

    def test_versions_expired_before_tracking_are_not_gaps(self):
        log = FakeLog(oldest=40, head=50)

        read = read_new_commits(log, None)

        assert versions(read) == list(range(40, 51))
        assert read.gaps == ()


class TestIncrementalRead:
    @pytest.mark.parametrize("count", [0, 1, 2, 3, 4])
    def test_reuses_recent_window(self, count):
        log = FakeLog(oldest=0, head=100 + count)

        read = read_new_commits(log, 100, initial_limit=4)

        assert log.calls == [4]
        assert versions(read) == list(range(101, 101 + count))
        assert read.last_version == 100 + count
        assert read.gaps == ()

    def test_latest_commit_already_answers_a_single_version_change(self):
        log = FakeLog(oldest=0, head=101)
        read = read_new_commits(log, 100)

        assert log.calls == [1]
        assert versions(read) == [101]

    def test_skips_a_table_that_did_not_change(self):
        log = FakeLog(oldest=0, head=100)

        read = read_new_commits(log, 100)

        assert read.status is Status.UP_TO_DATE
        assert read.commits == ()
        assert read.last_version == 100
        assert log.calls == [1]

    def test_reads_only_the_new_commits(self):
        log = FakeLog(oldest=0, head=105)

        read = read_new_commits(log, 100, margin=0)

        assert read.status is Status.COLLECTED
        assert versions(read) == [101, 102, 103, 104, 105]
        assert read.gaps == ()
        assert read.last_version == 105
        assert log.calls == [1, 5]

    def test_adds_the_margin_to_the_limit(self):
        log = FakeLog(oldest=0, head=105)

        read_new_commits(log, 100, margin=10)

        assert log.calls == [1, 15]


class TestConcurrentCommits:
    def test_new_writes_after_a_saturated_window(self):
        log = FakeLog(oldest=0, head=105, before_read=commits_before_read(call=2, count=3))

        read = read_new_commits(log, 100, margin=0, initial_limit=4)

        assert versions(read) == list(range(101, 109))
        assert read.gaps == ()
        assert log.calls == [4, 5, 10]

    def test_commit_between_the_reads_is_not_a_gap(self):
        # head is 105. Version 106 arrives before the second read, so LIMIT 5
        # returns 102..106, while version 101 is still in the log.
        log = FakeLog(oldest=0, head=105, before_read=commits_before_read(call=2, count=1))

        read = read_new_commits(log, 100, margin=0)

        assert read.gaps == ()
        assert versions(read) == list(range(101, 107))
        assert read.last_version == 106
        assert log.calls == [1, 5, 10]

    def test_margin_absorbs_concurrent_commits(self):
        log = FakeLog(oldest=0, head=105, before_read=commits_before_read(call=2, count=3))

        read = read_new_commits(log, 100, margin=10)

        assert versions(read) == list(range(101, 109))
        assert log.calls == [1, 15]

    def test_keeps_reading_while_commits_arrive(self):
        log = FakeLog(
            oldest=0,
            head=105,
            before_read={2: lambda log: log.commit(100), 3: lambda log: log.commit(100)},
        )

        read = read_new_commits(log, 100, margin=0)

        assert read.gaps == ()
        assert versions(read) == list(range(101, 306))
        assert log.calls == [1, 5, 10, 20, 40, 80, 160, 320]

    def test_gives_up_when_commits_outpace_the_reads(self):
        def fetch(limit: int | None) -> list[FakeCommit]:
            # Always as many rows as the limit, always newer than version 101.
            assert limit is not None
            newest = 102 + 2 * limit
            return [FakeCommit(v) for v in range(newest, newest - limit, -1)]

        with pytest.raises(TooManyReadsError):
            read_new_commits(fetch, 100, max_reads=4)


class TestGaps:
    def test_short_window_proves_prefix_expired(self):
        log = FakeLog(oldest=107, head=109)
        read = read_new_commits(log, 100, initial_limit=4)

        assert log.calls == [4]
        assert read.gaps == (VersionRange(101, 106),)

    def test_expired_versions_are_a_gap(self):
        log = FakeLog(oldest=103, head=105)

        read = read_new_commits(log, 100)

        assert read.gaps == (VersionRange(101, 102),)
        assert versions(read) == [103, 104, 105]
        assert read.last_version == 105
        assert log.calls == [1, 15]

    def test_history_expired_since_the_last_run(self):
        log = FakeLog(oldest=200, head=210)

        read = read_new_commits(log, 100)

        assert read.gaps == (VersionRange(101, 199),)
        assert versions(read) == list(range(200, 211))

    def test_expired_versions_and_concurrent_commits(self):
        # Versions 101 and 102 expired, and 106 and 107 arrive between the reads.
        # LIMIT 5 returns exactly 5 rows (103..107), so the read cannot tell yet
        # whether 101 and 102 expired: it reads again with a higher limit.
        log = FakeLog(oldest=103, head=105, before_read=commits_before_read(call=2, count=2))

        read = read_new_commits(log, 100, margin=0)

        assert read.gaps == (VersionRange(101, 102),)
        assert versions(read) == [103, 104, 105, 106, 107]
        assert log.calls == [1, 5, 10]

    def test_missing_version_inside_the_log_is_a_gap(self):
        log = FakeLog(oldest=0, head=105, holes=frozenset({103}))

        read = read_new_commits(log, 100)

        assert read.gaps == (VersionRange(103, 103),)
        assert versions(read) == [101, 102, 104, 105]


class TestAnomalies:
    def test_newest_version_older_than_the_saved_one(self):
        log = FakeLog(oldest=0, head=90)

        read = read_new_commits(log, 100)

        assert read.status is Status.VERSION_REGRESSION
        assert read.commits == ()
        assert read.last_version == 100
        assert read.head == 90

    @pytest.mark.parametrize("last_version", [None, 100])
    def test_empty_history(self, last_version):
        with pytest.raises(EmptyHistoryError):
            read_new_commits(lambda limit: [], last_version)

    def test_duplicate_rows_are_collapsed(self):
        rows = [FakeCommit(v) for v in (105, 104, 104, 103, 102, 101, 100)]

        read = read_new_commits(lambda limit: rows[:limit], 100, margin=0)

        assert versions(read) == [101, 102, 103, 104, 105]
        assert read.gaps == ()


@pytest.mark.parametrize("arguments", [{"margin": -1}, {"max_reads": 1}, {"initial_limit": 0}])
def test_rejects_invalid_arguments(arguments):
    with pytest.raises(ValueError):
        read_new_commits(FakeLog(oldest=0, head=5), 3, **arguments)


@pytest.mark.parametrize(
    ("stored", "expected"),
    [
        ([], (VersionRange(101, 105),)),
        ([101, 102, 103, 104, 105], ()),
        ([101, 102], (VersionRange(103, 105),)),
        ([104, 105], (VersionRange(101, 103),)),
        ([101, 105], (VersionRange(102, 104),)),
        ([102, 102, 104], (VersionRange(101, 101), VersionRange(103, 103), VersionRange(105, 105))),
    ],
)
def test_missing_versions_after_an_interrupted_write(stored, expected):
    assert VersionRange(101, 105).missing_from(iter(stored)) == expected


def test_large_gap_stays_compact():
    gap = VersionRange(1, 10**12)

    assert gap.missing_from([1, 10**12]) == (VersionRange(2, 10**12 - 1),)


def test_version_range_cannot_be_empty():
    with pytest.raises(ValueError):
        VersionRange(5, 4)
