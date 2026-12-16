from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq

from market_stream.consumers.raw_sink.writer import (
    PartitionBatch,
    RawRecord,
    list_files,
    prepare_partition,
    write_batch,
)
from market_stream.models import Trade

T0 = datetime(2026, 12, 16, 23, 59, 30, tzinfo=UTC)  # 30 s before midnight


def record(
    offset: int, seconds: float, product: str = "BTC-USD", price: str = "42994.53"
) -> RawRecord:
    t = T0 + timedelta(seconds=seconds)
    trade = Trade(
        trade_id=1000 + offset,
        product_id=product,
        price=Decimal(price),
        size=Decimal("0.00000003"),
        maker_side="sell",
        event_time=t,
        received_at=t + timedelta(milliseconds=40),
        feed_session=1797440000000,
    )
    return RawRecord(trade, partition=2, offset=offset)


def relative(root: Path, paths: list[Path]) -> list[str]:
    return sorted(str(p.relative_to(root)) for p in paths)


def test_paths_split_by_date_and_product(tmp_path: Path) -> None:
    records = [record(10, 0), record(11, 1, "SOL-USD"), record(12, 40)]  # 12 is after midnight
    paths = write_batch(tmp_path, 2, 10, 12, records)
    assert relative(tmp_path, paths) == [
        "date=2026-12-16/product=BTC-USD/p2-10-12.parquet",
        "date=2026-12-16/product=SOL-USD/p2-10-12.parquet",
        "date=2026-12-17/product=BTC-USD/p2-10-12.parquet",
    ]
    assert not list(tmp_path.rglob("*.tmp"))


def test_values_round_trip_exactly(tmp_path: Path) -> None:
    [path] = write_batch(tmp_path, 2, 10, 10, [record(10, 0, price="0.00000001")])
    row = pq.read_table(path).to_pylist()[0]
    assert row["price"] == Decimal("0.00000001")
    assert row["size"] == Decimal("0.00000003")
    assert row["event_time"] == T0
    assert (row["kafka_partition"], row["kafka_offset"], row["feed_session"]) == (
        2,
        10,
        1797440000000,
    )


def test_rewriting_same_offsets_gives_same_files_not_duplicates(tmp_path: Path) -> None:
    records = [record(i, i) for i in range(10, 20)]
    first = write_batch(tmp_path, 2, 10, 19, records)
    contents = {p: pq.read_table(p) for p in first}
    second = write_batch(tmp_path, 2, 10, 19, records)
    assert second == first
    assert {p: pq.read_table(p) for p in second} == contents
    assert len(list(tmp_path.rglob("*.parquet"))) == len(first)


def test_prepare_removes_uncommitted_batches(tmp_path: Path) -> None:
    write_batch(tmp_path, 2, 0, 9, [record(i, 0) for i in range(10)])
    write_batch(tmp_path, 2, 10, 19, [record(i, 0) for i in range(10, 20)])  # never committed
    write_batch(tmp_path, 1, 10, 19, [record(i, 0) for i in range(10, 20)])  # other partition
    assert prepare_partition(tmp_path, 2, resume_offset=10) == 10
    assert sorted((f.first, f.last) for f in list_files(tmp_path, 2)) == [(0, 9)]
    assert len(list_files(tmp_path, 1)) == 1


def test_prepare_rewinds_to_start_of_overlapping_file(tmp_path: Path) -> None:
    write_batch(tmp_path, 2, 0, 9, [record(i, 0) for i in range(10)])
    # Committed offset reset into the middle of the file: rewrite the whole file.
    assert prepare_partition(tmp_path, 2, resume_offset=5) == 0
    assert list_files(tmp_path, 2) == []


def test_prepare_never_deletes_records_it_will_not_rewrite(tmp_path: Path) -> None:
    write_batch(tmp_path, 2, 0, 9, [record(i, 0) for i in range(10)])
    write_batch(tmp_path, 2, 5, 14, [record(i, 0) for i in range(5, 15)])  # overlaps 5-9
    write_batch(tmp_path, 2, 12, 19, [record(i, 0) for i in range(12, 20)])
    assert prepare_partition(tmp_path, 2, resume_offset=15) == 0
    assert list_files(tmp_path, 2) == []


def test_batch_closes_on_size_and_record_time_boundary() -> None:
    batch = PartitionBatch(partition=0, max_records=3, flush_every=timedelta(seconds=60))
    t = datetime(2026, 12, 16, 12, 0, 10, tzinfo=UTC)
    batch.add(0, t, None)  # a dead-lettered record still counts in the offset range
    assert not batch.crosses_boundary(t + timedelta(seconds=49))
    assert batch.crosses_boundary(t + timedelta(seconds=50))  # 12:01:00: next block
    batch.add(1, t, record(1, 0).trade)
    batch.add(2, t, record(2, 0).trade)
    assert batch.full and batch.size == 3 and len(batch.records) == 2
    batch.reset()
    assert batch.size == 0 and batch.first_offset is None
