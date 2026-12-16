"""Feed producer entry point: live Coinbase feed (or a recording) -> Kafka `trades`.

    python -m market_stream.producers.feed.main                        # live
    python -m market_stream.producers.feed.main --record data/x.jsonl   # live + record
    python -m market_stream.producers.feed.main --replay data/x.jsonl --speed 10
    python -m market_stream.producers.feed.main --record f.jsonl.gz --duration-s 600

Trades are keyed by product_id. Messages that fail validation go to `trades.dlq`
with `error`, `stage` and `received_at` headers; see handler.py.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import time
from collections.abc import AsyncIterator
from contextlib import aclosing

from market_stream.common.kafka import build_producer, flush_producer
from market_stream.common.log_setup import setup_logging
from market_stream.common.shutdown import cancel_on_signals
from market_stream.config import Settings, get_settings
from market_stream.producers.feed.adapter import build_subscribe_message
from market_stream.producers.feed.frames import Frame
from market_stream.producers.feed.handler import FeedHandler
from market_stream.producers.feed.replay import Recorder, Replayer
from market_stream.producers.feed.websocket import FeedClient

log = logging.getLogger("market_stream.producers.feed")

RawStream = AsyncIterator[Frame]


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
    feed = FeedHandler(
        producer, trades_topic=settings.topic_trades, dlq_topic=settings.topic_trades_dlq
    )

    def connection_stats() -> dict[str, int]:
        if client is None:
            return {}
        return {"disconnects": client.disconnects, "reconnects": client.reconnects}

    next_stats = time.monotonic() + settings.feed_stats_interval_s
    try:
        async with aclosing(stream) as messages:
            async for frame in messages:
                if recorder:
                    recorder.write(frame)
                feed.handle(frame.raw, frame.received_at, frame.session)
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
    log.info(
        "products=%s topic=%s dlq=%s",
        settings.products,
        settings.topic_trades,
        settings.topic_trades_dlq,
    )
    asyncio.run(run(args, settings))


if __name__ == "__main__":
    main()
