"""Routes each raw feed message: valid trades to `trades`, anything invalid to
`trades.dlq` (design rule 2). Kept apart from main.py so it can be tested with a fake
producer, without Kafka.
"""

from __future__ import annotations

import logging
from collections import Counter
from datetime import datetime

from confluent_kafka import Producer

from market_stream.common.dlq import send_to_dlq
from market_stream.common.kafka import DeliveryReporter, produce_with_retry, to_epoch_ms
from market_stream.models import Trade
from market_stream.producers.feed.adapter import (
    FeedError,
    FeedMessage,
    Heartbeat,
    Ignored,
    InvalidMessageError,
    SubscriptionsAck,
    parse_message,
)

log = logging.getLogger("market_stream.producers.feed")

DLQ_STAGE = "feed.adapter"


class FeedHandler:
    def __init__(self, producer: Producer, *, trades_topic: str, dlq_topic: str) -> None:
        self._producer = producer
        self._trades_topic = trades_topic
        self._dlq_topic = dlq_topic
        self.delivery = DeliveryReporter()
        self.trades: Counter[str] = Counter()
        self.counts: Counter[str] = Counter()
        self._last_trade_id: dict[str, int] = {}

    def handle(
        self, raw: str | bytes, received_at: datetime, session: int = 0
    ) -> FeedMessage | None:
        """Process one message. Returns the parsed message, or None if it was dead-lettered."""
        try:
            msg = parse_message(raw, received_at)
        except InvalidMessageError as exc:
            self._dead_letter(exc, received_at)
            return None
        if isinstance(msg, Trade) and session:
            msg = msg.model_copy(update={"feed_session": session})

        match msg:
            case Trade():
                self._produce_trade(msg)
            case Heartbeat():
                self._check_heartbeat(msg)
            case SubscriptionsAck():
                log.info("subscribed: %s", msg.channels)
            case FeedError():
                self.counts["feed_errors"] += 1
                log.error("exchange error: %s (reason=%s)", msg.message, msg.reason)
            case Ignored():
                self.counts["ignored"] += 1
        return msg

    def _produce_trade(self, trade: Trade) -> None:
        produce_with_retry(
            self._producer,
            self._trades_topic,
            key=trade.product_id.encode(),
            value=trade.model_dump_json().encode(),
            # Record time = received_at, so time-based recovery seeks behave the same
            # for live data and for replayed recordings.
            timestamp_ms=to_epoch_ms(trade.received_at),
            on_delivery=self.delivery,
        )
        self.trades[trade.product_id] += 1
        prev = self._last_trade_id.get(trade.product_id, -1)
        self._last_trade_id[trade.product_id] = max(prev, trade.trade_id)

    def _check_heartbeat(self, hb: Heartbeat) -> None:
        self.counts["heartbeats"] += 1
        seen = self._last_trade_id.get(hb.product_id)
        if seen is not None and hb.last_trade_id > seen:
            # The exchange says a newer trade exists than any we received.
            self.counts["heartbeat_ahead"] += 1
            log.debug(
                "%s heartbeat last_trade_id=%d ahead of last received %d",
                hb.product_id,
                hb.last_trade_id,
                seen,
            )

    def _dead_letter(self, exc: InvalidMessageError, received_at: datetime) -> None:
        self.counts["dlq"] += 1
        log.warning("invalid message -> %s: %s", self._dlq_topic, exc.reason)
        send_to_dlq(
            self._producer,
            self._dlq_topic,
            raw=exc.raw,
            key=exc.product_id.encode() if exc.product_id else None,
            error=exc.reason,
            stage=DLQ_STAGE,
            received_at=received_at,
            on_delivery=self.delivery,
        )

    def log_stats(self, **extra: int) -> None:
        log.info(
            "stats: trades=%s total=%d delivered=%d delivery_failed=%d %s",
            dict(sorted(self.trades.items())),
            sum(self.trades.values()),
            self.delivery.delivered,
            self.delivery.failed,
            " ".join(f"{k}={v}" for k, v in {**self.counts, **extra}.items()),
        )
