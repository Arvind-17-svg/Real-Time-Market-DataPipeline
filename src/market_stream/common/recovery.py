"""Where a stateful, windowed consumer restarts (design rule 7, as amended in context.md).

State is rebuilt by replaying Kafka, never loaded from a checkpoint. The only thing
saved is a *resume hint*: with every offset commit the consumer stores, in the commit's
metadata, the start of the earliest window it still has open (R). Everything before R
was already emitted. On partition assignment:

1. Committed offset with a hint: replay from record time R - margin and emit only
   windows starting at or after R. Windows before R are tracked (so watermarks and late
   detection match the original run) but suppressed, because they may be missing
   trades from before the replay point. R is capped at `max_lookback` before the last
   processed event, so one long-idle product cannot force a huge replay.
2. Committed offset without a hint (committed by something else): fall back to the
   last processed record's event time t, R = floor(t - lateness), and warn.
3. No committed offset (new group), "latest": seek to now - (window + lateness + margin)
   and emit from the first complete window.
4. No committed offset, "earliest": start at the beginning and emit everything.

`extra_lookback` is history a consumer needs *before* R to decide correctly from R on
(the spike detector compares each price with the price 60 s earlier); the seek moves
back by that much more.

The seek offset is never past the committed offset, so unprocessed data is never
skipped however long the consumer was down. The margin absorbs the gap between exchange
event time and Kafka record time (clock skew, ingest latency, out-of-order delivery).
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from confluent_kafka import OFFSET_INVALID, Consumer, TopicPartition

from market_stream.common.kafka import to_epoch_ms
from market_stream.common.time_utils import ceil_to, floor_to

log = logging.getLogger(__name__)

EventTimeOf = Callable[[bytes], datetime]
HINT_VERSION = 1


def encode_resume_hint(resume_from: datetime | None) -> str:
    if resume_from is None:
        return ""
    return json.dumps({"v": HINT_VERSION, "resume_from": resume_from.isoformat()})


def decode_resume_hint(metadata: str | None) -> datetime | None:
    if not metadata:
        return None
    try:
        data = json.loads(metadata)
        if data.get("v") != HINT_VERSION:
            return None
        return datetime.fromisoformat(data["resume_from"])
    except (ValueError, KeyError, TypeError, AttributeError):
        return None


def resume_window(
    hint: datetime | None,
    last_event_time: datetime,
    *,
    window: timedelta,
    lateness: timedelta,
    max_lookback: timedelta,
) -> datetime:
    """R: start of the earliest window that may not have been emitted."""
    if hint is None:
        return floor_to(last_event_time - lateness, window)
    return max(hint, floor_to(last_event_time - max_lookback, window))


def fresh_seek_time(
    now: datetime, *, window: timedelta, lateness: timedelta, margin: timedelta
) -> datetime:
    return now - (window + lateness + margin)


def emit_from_for(seek_time: datetime, *, window: timedelta, margin: timedelta) -> datetime:
    """First window start guaranteed complete when replaying from seek_time."""
    return ceil_to(seek_time + margin, window)


@dataclass(frozen=True)
class PartitionPlan:
    partition: int
    seek_offset: int
    emit_from: datetime | None  # None: emit every window
    committed: int | None
    end_offset: int  # high watermark when planned
    reason: str


class RecoveryPlanner:
    """Computes a PartitionPlan for each newly assigned partition.

    Peeks at the last processed record with a separate, group-less consumer, so the main
    consumer's group membership is untouched.
    """

    def __init__(
        self,
        consumer: Consumer,
        *,
        bootstrap_servers: str,
        topic: str,
        window: timedelta,
        lateness: timedelta,
        margin: timedelta,
        max_lookback: timedelta,
        start: str,
        event_time_of: EventTimeOf,
        extra_lookback: timedelta = timedelta(0),
        timeout_s: float = 10.0,
    ) -> None:
        self._consumer = consumer
        self._bootstrap = bootstrap_servers
        self._topic = topic
        self._window = window
        self._lateness = lateness
        self._margin = margin
        self._max_lookback = max_lookback
        self._extra = extra_lookback
        self._start = start
        self._event_time_of = event_time_of
        self._timeout_s = timeout_s

    def plan(self, partitions: list[int], now: datetime | None = None) -> list[PartitionPlan]:
        now = now or datetime.now(UTC)
        committed = self._consumer.committed(
            [TopicPartition(self._topic, p) for p in partitions], timeout=self._timeout_s
        )
        return [
            self._plan_one(
                tp.partition,
                tp.offset if tp.offset != OFFSET_INVALID else None,
                decode_resume_hint(tp.metadata),
                now,
            )
            for tp in committed
        ]

    def _plan_one(
        self, partition: int, committed: int | None, hint: datetime | None, now: datetime
    ) -> PartitionPlan:
        low, high = self._consumer.get_watermark_offsets(
            TopicPartition(self._topic, partition), timeout=self._timeout_s
        )
        if committed is None:
            if self._start == "earliest":
                return PartitionPlan(partition, low, None, None, high, "new group: from earliest")
            seek_time = (
                fresh_seek_time(
                    now, window=self._window, lateness=self._lateness, margin=self._margin
                )
                - self._extra
            )
            return PartitionPlan(
                partition,
                self._offset_for_time(partition, seek_time, high),
                emit_from_for(seek_time, window=self._window, margin=self._margin + self._extra),
                None,
                high,
                f"new group: from {seek_time.isoformat()}",
            )

        if committed <= low:
            # Nothing processed is still on disk (retention removed it, or the topic was
            # empty): there is no earlier state to rebuild.
            return PartitionPlan(
                partition, low, None, committed, high, "committed offset at or before log start"
            )

        last_event_time = self._read_event_time(partition, committed - 1)
        if last_event_time is None:
            log.warning(
                "p%d: could not read last processed record at offset %d; resuming at the "
                "committed offset without rebuilding",
                partition,
                committed - 1,
            )
            return PartitionPlan(
                partition, committed, None, committed, high, "last record unreadable"
            )
        if hint is None:
            log.warning(
                "p%d: no resume hint in committed metadata; rebuilding from the last "
                "record's event time (a quieter product's open window may be suppressed)",
                partition,
            )

        resume_from = resume_window(
            hint,
            last_event_time,
            window=self._window,
            lateness=self._lateness,
            max_lookback=self._max_lookback,
        )
        if hint is not None and resume_from > hint:
            log.warning(
                "p%d: open window from %s is older than the max lookback; replaying from %s",
                partition,
                hint.isoformat(),
                resume_from.isoformat(),
            )
        seek_time = resume_from - self._extra - self._margin
        seek_offset = min(self._offset_for_time(partition, seek_time, high), committed)
        return PartitionPlan(
            partition,
            max(seek_offset, low),
            resume_from,
            committed,
            high,
            f"rebuild from {seek_time.isoformat()} "
            f"(resume hint {hint.isoformat() if hint else 'none'})",
        )

    def _offset_for_time(self, partition: int, t: datetime, high: int) -> int:
        [result] = self._consumer.offsets_for_times(
            [TopicPartition(self._topic, partition, to_epoch_ms(t))], timeout=self._timeout_s
        )
        return result.offset if result.offset >= 0 else high  # -1: nothing that recent

    def _read_event_time(self, partition: int, offset: int) -> datetime | None:
        peek = Consumer(
            {
                "bootstrap.servers": self._bootstrap,
                "group.id": f"recovery-peek-{uuid.uuid4().hex}",
                "enable.auto.commit": False,
            }
        )
        try:
            peek.assign([TopicPartition(self._topic, partition, offset)])
            msg = peek.poll(self._timeout_s)
            if msg is None or msg.error() is not None or msg.offset() != offset:
                return None
            try:
                return self._event_time_of(msg.value())
            except ValueError:
                _ts_type, ts_ms = msg.timestamp()
                return datetime.fromtimestamp(ts_ms / 1000, UTC) if ts_ms > 0 else None
        finally:
            peek.close()
