from __future__ import annotations

from market_stream.monitoring.lag import GroupLag, PartitionLag, partition_lag, summarize


def test_lag_is_end_minus_committed() -> None:
    [row] = partition_lag("g", "trades", {0: 90}, {0: 0}, {0: 100})
    assert row.lag == 10


def test_records_deleted_by_retention_are_not_lag() -> None:
    # Committed 40, but retention removed everything before 70: only 30 can be processed.
    [row] = partition_lag("g", "trades", {0: 40}, {0: 70}, {0: 100})
    assert row.lag == 30


def test_no_commit_means_no_lag_value() -> None:
    rows = partition_lag("g", "trades", {0: None}, {0: 0, 1: 0}, {0: 5, 1: 0})
    assert [r.lag for r in rows] == [None, None]  # partition 1 missing from committed too


def test_summary_per_group() -> None:
    rows = [
        PartitionLag("a", "t", 0, 95, 0, 100),
        PartitionLag("a", "t", 1, None, 0, 0),  # empty, never committed: fine
        PartitionLag("a", "t", 2, 10, 0, 12),
        PartitionLag("b", "t", 0, None, 0, 100),  # has records, never committed
    ]
    assert summarize(rows) == [
        GroupLag("a", total_lag=7, partitions=3, uncommitted_partitions=0),
        GroupLag("b", total_lag=None, partitions=1, uncommitted_partitions=1),
    ]
