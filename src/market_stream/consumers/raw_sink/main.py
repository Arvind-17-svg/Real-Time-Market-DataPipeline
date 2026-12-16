"""Raw sink entry point: every trade in `trades` -> Parquet files under RAW_SINK_DIR.

    python -m market_stream.consumers.raw_sink.main [--until-caught-up]

Stateless, so no replay is needed: each partition resumes at its committed offset,
after `prepare_partition` removes files from any batch whose commit never happened.
Offsets are committed per partition only after that partition's files are written.
"""

from __future__ import annotations

import logging
import sys
import time
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from confluent_kafka import OFFSET_INVALID, Consumer, Message, Producer, TopicPartition

from market_stream.common.consumer_runner import (
    CrashSwitch,
    OutputsNotDeliveredError,
    TradeDecoder,
    check_message,
    parse_args,
)
from market_stream.common.kafka import (
    DeliveryReporter,
    build_consumer,
    build_producer,
    flush_producer,
)
from market_stream.common.log_setup import setup_logging
from market_stream.common.shutdown import ShutdownSignal
from market_stream.config import Settings, get_settings
from market_stream.consumers.raw_sink.writer import PartitionBatch, prepare_partition, write_batch

log = logging.getLogger("market_stream.consumers.raw_sink")


@dataclass
class _Partition:
    batch: PartitionBatch
    next_offset: int
    end_offset: int
    last_activity: float  # monotonic time of the last record seen


class RawSink:
    def __init__(self, settings: Settings, consumer: Consumer, producer: Producer) -> None:
        self._settings = settings
        self._consumer = consumer
        self._producer = producer
        self._root = Path(settings.raw_sink_dir)
        self._topic = settings.topic_trades
        self._flush_every = timedelta(seconds=settings.raw_sink_flush_s)
        self._parts: dict[int, _Partition] = {}
        self.delivery = DeliveryReporter()
        self.stats: Counter[str] = Counter()
        self._decoder = TradeDecoder(
            producer,
            dlq_topic=settings.topic_trades_dlq,
            stage="raw_sink.deserialize",
            delivery=self.delivery,
            stats=self.stats,
            log=log,
        )
        self._crash = CrashSwitch(settings.debug_crash_after, log)

    def on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        committed = consumer.committed(
            [TopicPartition(self._topic, tp.partition) for tp in partitions], timeout=10
        )
        assignments: list[TopicPartition] = []
        for tp in committed:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(self._topic, tp.partition), timeout=10
            )
            if tp.offset != OFFSET_INVALID:
                resume = tp.offset
            else:
                resume = low if self._settings.raw_sink_start == "earliest" else high
            start = max(prepare_partition(self._root, tp.partition, resume), low)
            log.info("assigned p%d: resume=%d committed=%s", tp.partition, start, tp.offset)
            self._parts[tp.partition] = _Partition(
                PartitionBatch(tp.partition, self._settings.raw_sink_batch_size, self._flush_every),
                next_offset=start,
                end_offset=high,
                last_activity=time.monotonic(),
            )
            assignments.append(TopicPartition(self._topic, tp.partition, start))
        consumer.assign(assignments)

    def on_revoke(self, _consumer: Consumer, partitions: list[TopicPartition]) -> None:
        # Unflushed records were never committed: the next owner reads them again.
        for tp in partitions:
            self._parts.pop(tp.partition, None)

    def process_batch(self, messages: list[Message]) -> None:
        for msg in messages:
            if not check_message(msg, log):
                continue
            part = self._parts.get(msg.partition())
            if part is None:
                continue
            _ts_type, ts_ms = msg.timestamp()
            record_time = datetime.fromtimestamp(ts_ms / 1000, UTC)
            if part.batch.crosses_boundary(record_time):
                self.flush(msg.partition())
            part.batch.add(msg.offset(), record_time, self._decoder.decode(msg))
            part.next_offset = msg.offset() + 1
            part.last_activity = time.monotonic()
            if part.batch.full:
                self.flush(msg.partition())
            self._crash.tick()

    def flush_idle(self) -> None:
        now = time.monotonic()
        for p, part in list(self._parts.items()):
            if part.batch.size and now - part.last_activity >= self._settings.raw_sink_idle_flush_s:
                self.flush(p)

    def flush_all(self) -> None:
        for p in list(self._parts):
            self.flush(p)

    def flush(self, partition: int) -> None:
        part = self._parts[partition]
        batch = part.batch
        if batch.first_offset is None or batch.last_offset is None:
            return
        paths = write_batch(
            self._root, partition, batch.first_offset, batch.last_offset, batch.records
        )
        # Dead-lettered records in this range must be delivered before the commit too.
        failed_before = self.delivery.failed
        if flush_producer(self._producer, self._settings.producer_flush_timeout_s) or (
            self.delivery.failed > failed_before
        ):
            raise OutputsNotDeliveredError("dead-letter delivery failed; not committing")
        self._consumer.commit(
            offsets=[TopicPartition(self._topic, partition, batch.last_offset + 1)],
            asynchronous=False,
        )
        self.stats["files"] += len(paths)
        self.stats["trades_archived"] += len(batch.records)
        log.debug(
            "p%d: archived offsets %d-%d (%d trades, %d files)",
            partition,
            batch.first_offset,
            batch.last_offset,
            len(batch.records),
            len(paths),
        )
        batch.reset()

    def caught_up(self) -> bool:
        return bool(self._parts) and all(
            p.next_offset >= p.end_offset for p in self._parts.values()
        )

    def log_stats(self) -> None:
        log.info("stats: %s", " ".join(f"{k}={v}" for k, v in sorted(self.stats.items())))


def run(settings: Settings, *, until_caught_up: bool = False) -> None:
    shutdown = ShutdownSignal().install()
    consumer = build_consumer(settings, group_id=settings.raw_sink_group_id, client_id="raw-sink")
    producer = build_producer(settings, client_id="raw-sink")
    sink = RawSink(settings, consumer, producer)
    consumer.subscribe(
        [settings.topic_trades],
        on_assign=sink.on_assign,
        on_revoke=sink.on_revoke,
        on_lost=sink.on_revoke,
    )
    next_stats = time.monotonic() + settings.consumer_stats_interval_s
    try:
        while not shutdown.requested:
            messages = consumer.consume(
                settings.consumer_batch_size, timeout=settings.consumer_poll_timeout_s
            )
            if messages:
                sink.process_batch(messages)
            sink.flush_idle()
            if time.monotonic() >= next_stats:
                sink.log_stats()
                next_stats += settings.consumer_stats_interval_s
            if until_caught_up and sink.caught_up():
                log.info("caught up; exiting")
                break
        sink.flush_all()  # graceful stop: archive and commit what is buffered
    finally:
        sink.log_stats()
        consumer.close()
        flush_producer(producer, settings.producer_flush_timeout_s)


def main(argv: list[str] | None = None) -> None:
    args = parse_args("Archive every trade to Parquet.", argv)
    settings = get_settings()
    setup_logging(settings.log_level)
    log.info(
        "raw sink: group=%s topic=%s dir=%s",
        settings.raw_sink_group_id,
        settings.topic_trades,
        settings.raw_sink_dir,
    )
    try:
        run(settings, until_caught_up=args.until_caught_up)
    except OutputsNotDeliveredError as exc:
        log.error("%s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
