"""Spike detector entry point: `trades` -> `price_spike` alerts (topic + SQLite).

    python -m market_stream.consumers.spikes.main [--until-caught-up]

The Kafka loop, recovery and commit order live in common/consumer_runner.py; the logic
is the pure SpikeDetector.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from market_stream.common.consumer_runner import ConsumerSpec, Processor, consumer_main
from market_stream.config import Settings
from market_stream.consumers.spikes.detector import SpikeDetector


def make_spec(settings: Settings) -> ConsumerSpec:
    window = timedelta(seconds=settings.spike_window_s)
    cooldown = timedelta(seconds=settings.spike_cooldown_s)
    lateness = timedelta(seconds=settings.allowed_lateness_s)

    def make_processor(emit_from: datetime | None) -> Processor:
        return SpikeDetector(
            threshold_pct=settings.spike_threshold_pct,
            window=window,
            cooldown=cooldown,
            lateness=lateness,
            emit_from=emit_from,
        )

    return ConsumerSpec(
        name="spikes",
        group_id=settings.spikes_group_id,
        window=cooldown,  # restarts resume at a cooldown-block boundary
        lateness=lateness,
        make_processor=make_processor,
        extra_lookback=window,  # reference prices from one window before
    )


def main(argv: list[str] | None = None) -> None:
    consumer_main("Detect price spikes in trades.", make_spec, argv)


if __name__ == "__main__":
    main()
