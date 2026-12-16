"""Candle builder entry point: `trades` -> 1-minute candles in `candles-1m` and SQLite.

    python -m market_stream.consumers.candles.main
    python -m market_stream.consumers.candles.main --until-caught-up   # tests, backfills

Each batch is handled in this order, and offsets are committed last:
  1. aggregate trades (pure CandleAggregator, one per partition)
  2. upsert candles and late_trade alerts into SQLite (one transaction)
  3. produce them to `candles-1m` / `alerts` and wait for delivery
  4. commit offsets
A crash anywhere before step 4 replays the batch; idempotent upserts and deterministic
alert ids make that harmless (design rule 5). On partition assignment, state is rebuilt
by replaying Kafka (common/recovery.py).
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from confluent_kafka import Consumer, KafkaException, Message, Producer, TopicPartition
from pydantic import ValidationError

from market_stream.common.dlq import send_to_dlq
from market_stream.common.kafka import (
    DeliveryReporter,
    build_consumer,
    build_producer,
    flush_producer,
    produce_with_retry,
    to_epoch_ms,
)
from market_stream.common.log_setup import setup_logging
from market_stream.common.recovery import RecoveryPlanner, encode_resume_hint
from market_stream.common.shutdown import ShutdownSignal
from market_stream.config import Settings, get_settings
from market_stream.consumers.candles.aggregator import WINDOW, CandleAggregator
from market_stream.models import Alert, Candle, Trade
from market_stream.storage.sqlite_store import SqliteStore

log = logging.getLogger("market_stream.consumers.candles")

DLQ_STAGE = "candles.deserialize"
CRASH_EXIT_CODE = 70


class OutputsNotDeliveredError(RuntimeError):
    """Outputs could not be confirmed, so offsets must not be committed."""


def _event_time_of(value: bytes) -> datetime:
    return Trade.model_validate_json(value).event_time


@dataclass
class _Partition:
    aggregator: CandleAggregator
    next_offset: int
    end_offset: int  # high watermark at assignment, for --until-caught-up


class CandleBuilder:
    def __init__(
        self, settings: Settings, consumer: Consumer, producer: Producer, store: SqliteStore
    ) -> None:
        self._settings = settings
        self._consumer = consumer
        self._producer = producer
        self._store = store
        self._topic = settings.topic_trades
        self._lateness = timedelta(seconds=settings.allowed_lateness_s)
        self._planner = RecoveryPlanner(
            consumer,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            topic=self._topic,
            window=WINDOW,
            lateness=self._lateness,
            margin=timedelta(seconds=settings.recovery_margin_s),
            max_lookback=timedelta(seconds=settings.recovery_max_lookback_s),
            start=settings.consumer_start,
            event_time_of=_event_time_of,
        )
        self._parts: dict[int, _Partition] = {}
        self.delivery = DeliveryReporter()
        self.stats: Counter[str] = Counter()
        self._trades_seen = 0

    # --- rebalance callbacks (run inside consumer.consume) ---------------------------

    def on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        plans = self._planner.plan([tp.partition for tp in partitions])
        for plan in plans:
            log.info(
                "assigned p%d: seek=%d committed=%s emit_from=%s (%s)",
                plan.partition,
                plan.seek_offset,
                plan.committed,
                plan.emit_from.isoformat() if plan.emit_from else "all",
                plan.reason,
            )
            self._parts[plan.partition] = _Partition(
                CandleAggregator(self._lateness, emit_from=plan.emit_from),
                next_offset=plan.seek_offset,
                end_offset=plan.end_offset,
            )
        consumer.assign([TopicPartition(self._topic, p.partition, p.seek_offset) for p in plans])

    def on_revoke(self, _consumer: Consumer, partitions: list[TopicPartition]) -> None:
        # Every batch is committed before the next consume(), so nothing is pending here.
        for tp in partitions:
            if self._parts.pop(tp.partition, None) is not None:
                log.info("revoked p%d; dropped its in-memory windows", tp.partition)

    # --- batch processing -------------------------------------------------------------

    def process_batch(self, messages: list[Message]) -> None:
        candles: list[Candle] = []
        alerts: list[Alert] = []
        last_offsets: dict[int, int] = {}

        for msg in messages:
            err = msg.error()
            if err is not None:
                if err.fatal():
                    raise KafkaException(err)
                log.warning("consumer error: %s", err)
                continue
            part = self._parts.get(msg.partition())
            if part is None:
                continue  # partition revoked mid-batch
            trade = self._deserialize(msg)
            if trade is not None:
                out = part.aggregator.add(trade)
                candles.extend(out.candles)
                alerts.extend(out.alerts)
            part.next_offset = msg.offset() + 1
            last_offsets[msg.partition()] = msg.offset()
            self._maybe_crash()

        self._publish(candles, alerts)
        self._commit(last_offsets)

    def _deserialize(self, msg: Message) -> Trade | None:
        value = msg.value()
        try:
            if value is None:
                raise ValueError("record has no value")
            return Trade.model_validate_json(value)
        except (ValidationError, ValueError) as exc:
            self.stats["dlq"] += 1
            log.warning("undecodable trade at p%d@%d -> DLQ", msg.partition(), msg.offset())
            send_to_dlq(
                self._producer,
                self._settings.topic_trades_dlq,
                raw=value or b"",
                key=msg.key(),
                error=str(exc),
                stage=DLQ_STAGE,
                received_at=datetime.now(UTC),
                on_delivery=self.delivery,
            )
            return None

    def _maybe_crash(self) -> None:
        self._trades_seen += 1
        crash_after = self._settings.candles_debug_crash_after
        if crash_after and self._trades_seen >= crash_after:
            log.critical("CANDLES_DEBUG_CRASH_AFTER=%d reached: hard exit", crash_after)
            logging.shutdown()
            os._exit(CRASH_EXIT_CODE)  # no commit, no flush: a simulated crash

    def _publish(self, candles: list[Candle], alerts: list[Alert]) -> None:
        if not candles and not alerts and len(self._producer) == 0:
            return
        self._store.upsert(candles, alerts)
        for candle in candles:
            produce_with_retry(
                self._producer,
                self._settings.topic_candles,
                key=candle.product_id.encode(),
                value=candle.model_dump_json().encode(),
                timestamp_ms=to_epoch_ms(candle.window_end),
                on_delivery=self.delivery,
            )
        for alert in alerts:
            produce_with_retry(
                self._producer,
                self._settings.topic_alerts,
                key=alert.product_id.encode(),
                value=alert.model_dump_json().encode(),
                timestamp_ms=to_epoch_ms(alert.event_time),
                on_delivery=self.delivery,
            )
        failed_before = self.delivery.failed
        if flush_producer(self._producer, self._settings.producer_flush_timeout_s):
            raise OutputsNotDeliveredError("outputs still queued after flush; not committing")
        if self.delivery.failed > failed_before:
            raise OutputsNotDeliveredError("output delivery failed; not committing")
        self.stats["candles_emitted"] += len(candles)
        self.stats["alerts_emitted"] += len(alerts)

    def _commit(self, last_offsets: dict[int, int]) -> None:
        # The metadata carries the resume hint: where a restart must replay from.
        offsets = [
            TopicPartition(
                self._topic,
                p,
                offset + 1,
                metadata=encode_resume_hint(self._parts[p].aggregator.earliest_open_window()),
            )
            for p, offset in last_offsets.items()
            if p in self._parts
        ]
        if offsets:
            self._consumer.commit(offsets=offsets, asynchronous=False)

    # --- status -----------------------------------------------------------------------

    def caught_up(self) -> bool:
        return bool(self._parts) and all(
            p.next_offset >= p.end_offset for p in self._parts.values()
        )

    def log_stats(self) -> None:
        agg: Counter[str] = Counter()
        for part in self._parts.values():
            agg.update(part.aggregator.stats)
        log.info(
            "stats: trades_read=%d %s %s",
            self._trades_seen,
            " ".join(f"{k}={v}" for k, v in sorted(agg.items())),
            " ".join(f"{k}={v}" for k, v in sorted(self.stats.items())),
        )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build 1-minute candles from trades.")
    parser.add_argument(
        "--until-caught-up",
        action="store_true",
        help="exit once every assigned partition reaches its end offset at assignment",
    )
    return parser.parse_args(argv)


def run(settings: Settings, *, until_caught_up: bool = False) -> None:
    shutdown = ShutdownSignal().install()
    consumer = build_consumer(settings, group_id=settings.candles_group_id, client_id="candles")
    producer = build_producer(settings, client_id="candles")
    store = SqliteStore(settings.sqlite_path)
    builder = CandleBuilder(settings, consumer, producer, store)
    consumer.subscribe(
        [settings.topic_trades],
        on_assign=builder.on_assign,
        on_revoke=builder.on_revoke,
        on_lost=builder.on_revoke,
    )
    next_stats = time.monotonic() + settings.consumer_stats_interval_s
    try:
        while not shutdown.requested:
            messages = consumer.consume(
                settings.consumer_batch_size, timeout=settings.consumer_poll_timeout_s
            )
            if messages:
                builder.process_batch(messages)
            if time.monotonic() >= next_stats:
                builder.log_stats()
                next_stats += settings.consumer_stats_interval_s
            if until_caught_up and builder.caught_up():
                log.info("caught up; exiting")
                break
    finally:
        builder.log_stats()
        consumer.close()
        flush_producer(producer, settings.producer_flush_timeout_s)
        store.close()


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    settings = get_settings()
    setup_logging(settings.log_level)
    log.info(
        "candle builder: group=%s topic=%s lateness=%ss sqlite=%s",
        settings.candles_group_id,
        settings.topic_trades,
        settings.allowed_lateness_s,
        settings.sqlite_path,
    )
    try:
        run(settings, until_caught_up=args.until_caught_up)
    except OutputsNotDeliveredError as exc:
        log.error("%s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
