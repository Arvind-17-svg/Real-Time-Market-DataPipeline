"""Shared Kafka loop for the stateful consumers (candles, spikes, gaps).

Each consumer supplies only a pure `Processor` per partition (no Kafka imports, design
rule 8). This module does the rest, identically for all of them:

- On partition assignment, plan the replay (common/recovery.py), seek, and build a fresh
  processor that suppresses output from before `emit_from`.
- Each batch, in order: run trades through the processors, upsert outputs into SQLite,
  produce them to Kafka, wait for delivery, then commit offsets together with each
  partition's resume hint. A crash before the commit just replays the batch; idempotent
  upserts and deterministic ids make that harmless (design rule 5).
- Undecodable records go to the dead-letter topic; SIGINT/SIGTERM finish the current
  batch before exiting (design rule 9); DEBUG_CRASH_AFTER simulates a hard crash.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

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
from market_stream.consumers.outputs import Outputs
from market_stream.models import Trade
from market_stream.storage.sqlite_store import SqliteStore

CRASH_EXIT_CODE = 70


class OutputsNotDeliveredError(RuntimeError):
    """Outputs could not be confirmed, so offsets must not be committed."""


class Processor(Protocol):
    """Pure per-partition logic. Must be deterministic in its input order."""

    stats: Counter[str]

    def process(self, trade: Trade) -> Outputs: ...

    def resume_hint(self) -> datetime | None:
        """Earliest event time a replay must start from to rebuild this state."""
        ...


@dataclass(frozen=True)
class ConsumerSpec:
    name: str  # "candles", "spikes", "gaps": logger, client id, DLQ stage
    group_id: str
    window: timedelta  # output granularity (candle window, spike cooldown block, ...)
    lateness: timedelta
    make_processor: Callable[[datetime | None], Processor]  # argument: emit_from
    extra_lookback: timedelta = timedelta(0)


def event_time_of(value: bytes) -> datetime:
    return Trade.model_validate_json(value).event_time


class TradeDecoder:
    """Deserializes `trades` records; anything unreadable goes to the dead-letter topic."""

    def __init__(
        self,
        producer: Producer,
        *,
        dlq_topic: str,
        stage: str,
        delivery: DeliveryReporter,
        stats: Counter[str],
        log: logging.Logger,
    ) -> None:
        self._producer = producer
        self._dlq_topic = dlq_topic
        self._stage = stage
        self._delivery = delivery
        self._stats = stats
        self._log = log

    def decode(self, msg: Message) -> Trade | None:
        value = msg.value()
        try:
            if value is None:
                raise ValueError("record has no value")
            return Trade.model_validate_json(value)
        except (ValidationError, ValueError) as exc:
            self._stats["dlq"] += 1
            self._log.warning("undecodable trade at p%d@%d -> DLQ", msg.partition(), msg.offset())
            send_to_dlq(
                self._producer,
                self._dlq_topic,
                raw=value or b"",
                key=msg.key(),
                error=str(exc),
                stage=self._stage,
                received_at=datetime.now(UTC),
                on_delivery=self._delivery,
            )
            return None


class CrashSwitch:
    """DEBUG_CRASH_AFTER: hard-exit after N records, with no commit and no flush."""

    def __init__(self, after: int, log: logging.Logger) -> None:
        self._after = after
        self._seen = 0
        self._log = log

    def tick(self) -> None:
        self._seen += 1
        if self._after and self._seen >= self._after:
            self._log.critical("DEBUG_CRASH_AFTER=%d reached: hard exit", self._after)
            logging.shutdown()
            os._exit(CRASH_EXIT_CODE)


def check_message(msg: Message, log: logging.Logger) -> bool:
    """True if the message carries data; raises on fatal consumer errors."""
    err = msg.error()
    if err is None:
        return True
    if err.fatal():
        raise KafkaException(err)
    log.warning("consumer error: %s", err)
    return False


@dataclass
class _Partition:
    processor: Processor
    next_offset: int
    end_offset: int  # high watermark at assignment, for --until-caught-up


class StatefulConsumer:
    def __init__(
        self,
        settings: Settings,
        spec: ConsumerSpec,
        consumer: Consumer,
        producer: Producer,
        store: SqliteStore,
    ) -> None:
        self._settings = settings
        self._spec = spec
        self._consumer = consumer
        self._producer = producer
        self._store = store
        self._topic = settings.topic_trades
        self.log = logging.getLogger(f"market_stream.consumers.{spec.name}")
        self._planner = RecoveryPlanner(
            consumer,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            topic=self._topic,
            window=spec.window,
            lateness=spec.lateness,
            margin=timedelta(seconds=settings.recovery_margin_s),
            max_lookback=timedelta(seconds=settings.recovery_max_lookback_s),
            start=settings.consumer_start,
            event_time_of=event_time_of,
            extra_lookback=spec.extra_lookback,
        )
        self._parts: dict[int, _Partition] = {}
        self.delivery = DeliveryReporter()
        self.stats: Counter[str] = Counter()
        self._decoder = TradeDecoder(
            producer,
            dlq_topic=settings.topic_trades_dlq,
            stage=f"{spec.name}.deserialize",
            delivery=self.delivery,
            stats=self.stats,
            log=self.log,
        )
        self._crash = CrashSwitch(settings.debug_crash_after, self.log)
        self._records_seen = 0

    # --- rebalance callbacks (run inside consumer.consume) ---------------------------

    def on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        plans = self._planner.plan([tp.partition for tp in partitions])
        for plan in plans:
            self.log.info(
                "assigned p%d: seek=%d committed=%s emit_from=%s (%s)",
                plan.partition,
                plan.seek_offset,
                plan.committed,
                plan.emit_from.isoformat() if plan.emit_from else "all",
                plan.reason,
            )
            self._parts[plan.partition] = _Partition(
                self._spec.make_processor(plan.emit_from),
                next_offset=plan.seek_offset,
                end_offset=plan.end_offset,
            )
        consumer.assign([TopicPartition(self._topic, p.partition, p.seek_offset) for p in plans])

    def on_revoke(self, _consumer: Consumer, partitions: list[TopicPartition]) -> None:
        # Every batch is committed before the next consume(), so nothing is pending here.
        for tp in partitions:
            if self._parts.pop(tp.partition, None) is not None:
                self.log.info("revoked p%d; dropped its in-memory state", tp.partition)

    # --- batch processing -------------------------------------------------------------

    def process_batch(self, messages: list[Message]) -> None:
        outputs = Outputs()
        closed_by: dict[tuple[str, datetime], datetime] = {}
        last_offsets: dict[int, int] = {}
        for msg in messages:
            if not check_message(msg, self.log):
                continue
            part = self._parts.get(msg.partition())
            if part is None:
                continue  # partition revoked mid-batch
            trade = self._decoder.decode(msg)
            if trade is not None:
                out = part.processor.process(trade)
                for candle in out.candles:  # for the emission-latency columns
                    closed_by.setdefault(
                        (candle.product_id, candle.window_start), trade.received_at
                    )
                outputs.extend(out)
            part.next_offset = msg.offset() + 1
            last_offsets[msg.partition()] = msg.offset()
            self._records_seen += 1
            self._crash.tick()
        self._publish(outputs, closed_by)
        self._commit(last_offsets)

    def _publish(self, out: Outputs, closed_by: dict[tuple[str, datetime], datetime]) -> None:
        if not out and len(self._producer) == 0:
            return
        self._store.upsert(out.candles, out.alerts, out.gaps, closed_by=closed_by)
        for candle in out.candles:
            produce_with_retry(
                self._producer,
                self._settings.topic_candles,
                key=candle.product_id.encode(),
                value=candle.model_dump_json().encode(),
                timestamp_ms=to_epoch_ms(candle.window_end),
                on_delivery=self.delivery,
            )
        for alert in out.alerts:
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
        self.stats["candles_emitted"] += len(out.candles)
        self.stats["alerts_emitted"] += len(out.alerts)
        self.stats["gaps_emitted"] += len(out.gaps)

    def _commit(self, last_offsets: dict[int, int]) -> None:
        # The metadata carries the resume hint: where a restart must replay from.
        offsets = [
            TopicPartition(
                self._topic,
                p,
                offset + 1,
                metadata=encode_resume_hint(self._parts[p].processor.resume_hint()),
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
            agg.update(part.processor.stats)
        self.log.info(
            "stats: records_read=%d %s %s",
            self._records_seen,
            " ".join(f"{k}={v}" for k, v in sorted(agg.items())),
            " ".join(f"{k}={v}" for k, v in sorted(self.stats.items())),
        )


def run_stateful(settings: Settings, spec: ConsumerSpec, *, until_caught_up: bool = False) -> None:
    shutdown = ShutdownSignal().install()
    consumer = build_consumer(settings, group_id=spec.group_id, client_id=spec.name)
    producer = build_producer(settings, client_id=spec.name)
    store = SqliteStore(settings.sqlite_path)
    runner = StatefulConsumer(settings, spec, consumer, producer, store)
    consumer.subscribe(
        [settings.topic_trades],
        on_assign=runner.on_assign,
        on_revoke=runner.on_revoke,
        on_lost=runner.on_revoke,
    )
    next_stats = time.monotonic() + settings.consumer_stats_interval_s
    try:
        while not shutdown.requested:
            messages = consumer.consume(
                settings.consumer_batch_size, timeout=settings.consumer_poll_timeout_s
            )
            if messages:
                runner.process_batch(messages)
            if time.monotonic() >= next_stats:
                runner.log_stats()
                next_stats += settings.consumer_stats_interval_s
            if until_caught_up and runner.caught_up():
                runner.log.info("caught up; exiting")
                break
    finally:
        runner.log_stats()
        consumer.close()
        flush_producer(producer, settings.producer_flush_timeout_s)
        store.close()


def parse_args(description: str, argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--until-caught-up",
        action="store_true",
        help="exit once every assigned partition reaches its end offset at assignment",
    )
    return parser.parse_args(argv)


def consumer_main(
    description: str,
    make_spec: Callable[[Settings], ConsumerSpec],
    argv: list[str] | None = None,
) -> None:
    """Entry point shared by the stateful consumers' main.py modules."""
    args = parse_args(description, argv)
    settings = get_settings()
    setup_logging(settings.log_level)
    spec = make_spec(settings)
    logging.getLogger(f"market_stream.consumers.{spec.name}").info(
        "%s: group=%s topic=%s sqlite=%s",
        spec.name,
        spec.group_id,
        settings.topic_trades,
        settings.sqlite_path,
    )
    try:
        run_stateful(settings, spec, until_caught_up=args.until_caught_up)
    except OutputsNotDeliveredError as exc:
        logging.getLogger(__name__).error("%s", exc)
        sys.exit(1)
