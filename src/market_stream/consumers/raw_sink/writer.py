"""Parquet archive of every trade (file I/O only, no Kafka imports).

Layout:  <root>/date=YYYY-MM-DD/product=<id>/p<partition>-<first_offset>-<last_offset>.parquet

One batch covers a contiguous offset range of one Kafka partition. It is written as one
file per (event date, product) present in it, each to a temp name and then renamed, so
a reader never sees a half-written file. Offsets are committed only after every file of
the batch is in place.

Re-running over the same offsets cannot create duplicates: on partition assignment,
`prepare_partition` deletes this partition's files that end at or after the resume
offset (leftovers of a batch whose commit never happened) and moves the resume offset
back to the start of any file it had to delete. Every offset is then in exactly one file.

Batches close at `max_records`, when record time crosses a `flush_every` boundary, or
(in the runner) after a wall-clock idle period. The first two depend only on the data,
so replaying the same offsets reproduces the same files.
"""

from __future__ import annotations

import logging
import os
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from market_stream.common.time_utils import floor_to
from market_stream.models import Trade

log = logging.getLogger(__name__)

MONEY = pa.decimal128(38, 18)
TIME = pa.timestamp("us", tz="UTC")
SCHEMA = pa.schema(
    [
        ("trade_id", pa.int64()),
        ("product_id", pa.string()),
        ("price", MONEY),
        ("size", MONEY),
        ("maker_side", pa.string()),
        ("event_time", TIME),
        ("received_at", TIME),
        ("feed_session", pa.int64()),
        ("kafka_partition", pa.int32()),
        ("kafka_offset", pa.int64()),
    ]
)
FILE_RE = re.compile(r"^p(?P<partition>\d+)-(?P<first>\d+)-(?P<last>\d+)\.parquet$")
TMP_SUFFIX = ".tmp"


@dataclass(frozen=True)
class RawRecord:
    trade: Trade
    partition: int
    offset: int


@dataclass(frozen=True)
class ArchivedFile:
    path: Path
    partition: int
    first: int
    last: int


def file_name(partition: int, first_offset: int, last_offset: int) -> str:
    return f"p{partition}-{first_offset}-{last_offset}.parquet"


def to_table(records: list[RawRecord]) -> pa.Table:
    return pa.table(
        {
            "trade_id": [r.trade.trade_id for r in records],
            "product_id": [r.trade.product_id for r in records],
            "price": [r.trade.price for r in records],
            "size": [r.trade.size for r in records],
            "maker_side": [r.trade.maker_side for r in records],
            "event_time": [r.trade.event_time for r in records],
            "received_at": [r.trade.received_at for r in records],
            "feed_session": [r.trade.feed_session for r in records],
            "kafka_partition": [r.partition for r in records],
            "kafka_offset": [r.offset for r in records],
        },
        schema=SCHEMA,
    )


def write_batch(
    root: Path, partition: int, first_offset: int, last_offset: int, records: list[RawRecord]
) -> list[Path]:
    """Write one batch atomically, one file per (event date, product). Returns the paths."""
    groups: dict[Path, list[RawRecord]] = defaultdict(list)
    name = file_name(partition, first_offset, last_offset)
    for r in sorted(records, key=lambda r: r.offset):
        date = r.trade.event_time.astimezone(UTC).date().isoformat()
        groups[root / f"date={date}" / f"product={r.trade.product_id}" / name].append(r)

    for path, group in groups.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + TMP_SUFFIX)
        pq.write_table(to_table(group), tmp)
        with tmp.open("rb") as fh:
            os.fsync(fh.fileno())
        os.replace(tmp, path)  # atomic within a filesystem
    return sorted(groups)


def list_files(root: Path, partition: int) -> list[ArchivedFile]:
    files: list[ArchivedFile] = []
    for path in root.glob(f"date=*/product=*/p{partition}-*.parquet"):
        m = FILE_RE.match(path.name)
        if m and int(m["partition"]) == partition:
            files.append(ArchivedFile(path, partition, int(m["first"]), int(m["last"])))
    return files


def prepare_partition(root: Path, partition: int, resume_offset: int) -> int:
    """Make the archive consistent with the resume offset; returns where to resume.

    Deletes files that end at or after the resume offset (not committed, or overlapping
    a manual offset reset) plus stray temp files, and moves the resume offset back to the
    first offset of anything deleted, so those records are rewritten exactly once.
    """
    files = list_files(root, partition)
    start = resume_offset
    while True:  # repeat in case files overlap (e.g. a hand-edited archive)
        earlier = min((f.first for f in files if f.last >= start), default=start)
        if earlier >= start:
            break
        start = earlier
    for f in files:
        if f.last >= start:
            log.info("p%d: removing uncommitted %s", partition, f.path)
            f.path.unlink()
    for tmp in root.glob(f"date=*/product=*/p{partition}-*.parquet{TMP_SUFFIX}"):
        tmp.unlink()
    return start


@dataclass
class PartitionBatch:
    """Accumulates one partition's records until a flush rule fires."""

    partition: int
    max_records: int
    flush_every: timedelta
    records: list[RawRecord] = field(default_factory=list)
    first_offset: int | None = None
    last_offset: int | None = None
    block: datetime | None = None  # record-time block of the first record

    def crosses_boundary(self, record_time: datetime) -> bool:
        return self.block is not None and floor_to(record_time, self.flush_every) != self.block

    def add(self, offset: int, record_time: datetime, trade: Trade | None) -> None:
        """Add one offset; `trade` is None for records that went to the dead-letter topic
        (they still belong to the offset range)."""
        if self.first_offset is None:
            self.first_offset = offset
            self.block = floor_to(record_time, self.flush_every)
        self.last_offset = offset
        if trade is not None:
            self.records.append(RawRecord(trade, self.partition, offset))

    @property
    def size(self) -> int:
        if self.first_offset is None or self.last_offset is None:
            return 0
        return self.last_offset - self.first_offset + 1

    @property
    def full(self) -> bool:
        return self.size >= self.max_records

    def reset(self) -> None:
        self.records = []
        self.first_offset = self.last_offset = None
        self.block = None
