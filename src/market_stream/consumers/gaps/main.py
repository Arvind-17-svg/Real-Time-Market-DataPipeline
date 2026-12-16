"""Gap detector entry point: `trades` -> `trade_gap` alerts (topic + SQLite) and the
SQLite `gaps` table.

    python -m market_stream.consumers.gaps.main [--until-caught-up]

The Kafka loop, recovery and commit order live in common/consumer_runner.py; the logic
is the pure GapDetector.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from market_stream.common.consumer_runner import ConsumerSpec, Processor, consumer_main
from market_stream.config import Settings
from market_stream.consumers.gaps.detector import GapDetector


def make_spec(settings: Settings) -> ConsumerSpec:
    def make_processor(emit_from: datetime | None) -> Processor:
        return GapDetector(emit_from=emit_from)

    return ConsumerSpec(
        name="gaps",
        group_id=settings.gaps_group_id,
        window=timedelta(seconds=1),  # no windows: resume right at the hint
        lateness=timedelta(0),
        make_processor=make_processor,
    )


def main(argv: list[str] | None = None) -> None:
    consumer_main("Detect missing trades (trade_id gaps).", make_spec, argv)


if __name__ == "__main__":
    main()
