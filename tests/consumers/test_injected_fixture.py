"""The M4 recordings through the real producer path and the pure detectors (no Kafka):
the untouched capture raises no alerts, the injected one exactly the injected alerts.
tests/integration/test_detectors.py checks the same end to end through Kafka."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from market_stream.config import Settings
from market_stream.consumers.gaps.main import make_spec as gaps_spec
from market_stream.consumers.outputs import Outputs
from market_stream.consumers.spikes.main import make_spec as spikes_spec
from market_stream.models import Trade
from market_stream.producers.feed.handler import FeedHandler
from market_stream.producers.feed.replay import Replayer

SETTINGS = Settings(_env_file=None)


def produced_trades(path: Path, producer: Any) -> list[Trade]:
    handler = FeedHandler(producer, trades_topic="trades", dlq_topic="trades.dlq")

    async def run() -> None:
        async for frame in Replayer(path, speed=0).messages():
            handler.handle(frame.raw, frame.received_at, frame.session)

    asyncio.run(run())
    assert not producer.on("trades.dlq")
    return [Trade.model_validate_json(r.value) for r in producer.on("trades")]


def detect(trades: list[Trade]) -> Outputs:
    out = Outputs()
    for spec in (spikes_spec(SETTINGS), gaps_spec(SETTINGS)):
        processor = spec.make_processor(None)
        for trade in trades:
            out.extend(processor.process(trade))
    return out


def test_untouched_capture_raises_no_alerts(injected: Any, fake_producer: Any) -> None:
    trades = produced_trades(injected.baseline, fake_producer)
    assert len(trades) == injected.expected["trades"] + 9
    out = detect(trades)
    assert out.alerts == [] and out.gaps == []


def test_injected_recording_raises_exactly_the_injected_alerts(
    injected: Any, fake_producer: Any
) -> None:
    trades = produced_trades(injected.path, fake_producer)
    assert len(trades) == injected.expected["trades"]
    assert {t.feed_session for t in trades} == set(injected.expected["sessions"])
    out = detect(trades)
    assert sorted(out.gaps, key=lambda g: g.after_time) == injected.expected_gaps()
    injected.check_alerts(out.alerts, SETTINGS.spike_threshold_pct)
