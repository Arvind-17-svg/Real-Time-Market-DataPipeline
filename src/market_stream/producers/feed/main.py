"""Feed producer entry point: live Coinbase feed (or a recording) -> Kafka `trades`.

    python -m market_stream.producers.feed.main                        # live
    python -m market_stream.producers.feed.main --record data/x.jsonl   # live + record
    python -m market_stream.producers.feed.main --replay data/x.jsonl --speed 10
    python -m market_stream.producers.feed.main --record f.jsonl.gz --duration-s 600

Trades are keyed by product_id. Invalid messages are logged and skipped for now;
M2 routes them to `trades.dlq` instead.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import time
from collections import Counter
from collections.abc import AsyncIterator
from contextlib import aclosing
from datetime import datetime

from confluent_kafka import Producer

from market_stream.common.kafka import (
    DeliveryReporter,
    build_producer,
    flush_producer,
    produce_with_retry,
)
from market_stream.common.log_setup import setup_logging
from market_stream.common.shutdown import cancel_on_signals
from market_stream.config import Settings, get_settings
from market_stream.models import Trade
from market_stream.producers.feed.adapter import (
    FeedError,
    Heartbeat,
    Ignored,
    InvalidMessageError,
    SubscriptionsAck,
    build_subscribe_message,
    parse_message,
)
from market_stream.producers.feed.replay import Recorder, Replayer
from market_stream.producers.feed.websocket import FeedClient

log = logging.getLogger("market_stream.producers.feed")

RawStream = AsyncIterator[tuple[str | bytes, datetime]]


class FeedProducer:
    """Maps raw feed messages through the adapter and produces trades to Kafka."""

    def __init__(self, producer: Producer, topic: str) -> None:
        self._producer = producer
        self._topic = topic
        self.delivery = DeliveryReporter()
        self.trades: Counter[str] = Counter()
        self.counts: Counter[str] = Counter()
        self._last_trade_id: dict[str, int] = {}

    def handle(self, raw: str | bytes, received_at: datetime) -> None:
        try:
            msg = parse_message(raw, received_at)
        except InvalidMessageError as exc:
            self.counts["invalid"] += 1
            log.warning("invalid message skipped: %s", exc.reason)
            return

        match msg:
            case Trade():
                produce_with_retry(
                    self._producer,
                    self._topic,
                    key=msg.product_id.encode(),
                    value=msg.model_dump_json().encode(),
                    on_delivery=self.delivery,
                )
                self.trades[msg.product_id] += 1
                prev = self._last_trade_id.get(msg.product_id, -1)
                self._last_trade_id[msg.product_id] = max(prev, msg.trade_id)
            case Heartbeat():
                self.counts["heartbeats"] += 1
                seen = self._last_trade_id.get(msg.product_id)
                if seen is not None and msg.last_trade_id > seen:
                    # The exchange says a newer trade exists than any we received.
                    self.counts["heartbeat_ahead"] += 1
                    log.debug(
                        "%s heartbeat last_trade_id=%d ahead of last received %d",
                        msg.product_id,
                        msg.last_trade_id,
                        seen,
                    )
            case SubscriptionsAck():
                log.info("subscribed: %s", msg.channels)
            case FeedError():
                self.counts["feed_errors"] += 1
                log.error("exchange error: %s (reason=%s)", msg.message, msg.reason)
            case Ignored():
                self.counts["ignored"] += 1

    def log_stats(self, **extra: int) -> None:
        log.info(
            "stats: trades=%s total=%d delivered=%d delivery_failed=%d %s",
            dict(sorted(self.trades.items())),
            sum(self.trades.values()),
            self.delivery.delivered,
            self.delivery.failed,
            " ".join(f"{k}={v}" for k, v in {**self.counts, **extra}.items()),
        )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Produce exchange trades to Kafka.")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--record", metavar="PATH", help="also write raw messages to PATH")
    source.add_argument("--replay", metavar="PATH", help="produce from a recording instead")
    parser.add_argument(
        "--speed",
        type=float,
        default=1.0,
        help="replay speed multiplier; 0 = as fast as possible (default 1)",
    )
    parser.add_argument(
        "--duration-s", type=float, default=None, help="stop cleanly after N seconds"
    )
    args = parser.parse_args(argv)
    if args.speed < 0:
        parser.error("--speed must be >= 0")
    if args.speed != 1.0 and not args.replay:
        parser.error("--speed only applies with --replay")
    return args


async def run(args: argparse.Namespace, settings: Settings) -> None:
    task = asyncio.current_task()
    assert task is not None
    cancel_on_signals(task)
    if args.duration_s:
        asyncio.get_running_loop().call_later(args.duration_s, task.cancel)

    client: FeedClient | None = None
    stream: RawStream
    if args.replay:
        stream = Replayer(args.replay, speed=args.speed).messages()
    else:
        client = FeedClient(
            settings.feed_ws_url,
            build_subscribe_message(settings.products),
            open_timeout_s=settings.feed_open_timeout_s,
            backoff_initial_s=settings.feed_backoff_initial_s,
            backoff_max_s=settings.feed_backoff_max_s,
            debug_disconnect_s=settings.feed_debug_disconnect_s,
        )
        stream = client.messages()

    recorder = Recorder(args.record) if args.record else None
    producer = build_producer(settings, client_id="feed-producer")
    feed = FeedProducer(producer, settings.topic_trades)

    def connection_stats() -> dict[str, int]:
        if client is None:
            return {}
        return {"disconnects": client.disconnects, "reconnects": client.reconnects}

    next_stats = time.monotonic() + settings.feed_stats_interval_s
    try:
        async with aclosing(stream) as messages:
            async for raw, received_at in messages:
                if recorder:
                    recorder.write(raw, received_at)
                feed.handle(raw, received_at)
                if time.monotonic() >= next_stats:
                    feed.log_stats(**connection_stats())
                    next_stats += settings.feed_stats_interval_s
    except asyncio.CancelledError:
        log.info("stopping")
    finally:
        if recorder:
            recorder.close()
        flush_producer(producer, settings.producer_flush_timeout_s)
        feed.log_stats(**connection_stats())


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    settings = get_settings()
    setup_logging(settings.log_level)
    log.info("products=%s topic=%s", settings.products, settings.topic_trades)
    asyncio.run(run(args, settings))


if __name__ == "__main__":
    main()
