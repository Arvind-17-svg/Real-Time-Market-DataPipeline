"""Candle builder entry point: `trades` -> 1-minute candles in `candles-1m` and SQLite.

    python -m market_stream.consumers.candles.main
    python -m market_stream.consumers.candles.main --until-caught-up   # tests, backfills

The Kafka loop, recovery and commit order live in common/consumer_runner.py; the
candle logic is the pure CandleAggregator.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from market_stream.common.consumer_runner import ConsumerSpec, Processor, consumer_main
from market_stream.config import Settings
from market_stream.consumers.candles.aggregator import WINDOW, CandleAggregator


def make_spec(settings: Settings) -> ConsumerSpec:
    lateness = timedelta(seconds=settings.allowed_lateness_s)

    def make_processor(emit_from: datetime | None) -> Processor:
        return CandleAggregator(lateness, emit_from=emit_from)

    return ConsumerSpec(
        name="candles",
        group_id=settings.candles_group_id,
        window=WINDOW,
        lateness=lateness,
        make_processor=make_processor,
    )


def main(argv: list[str] | None = None) -> None:
    consumer_main("Build 1-minute candles from trades.", make_spec, argv)


if __name__ == "__main__":
    main()
