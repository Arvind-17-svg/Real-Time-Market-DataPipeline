"""What a pure consumer processor returns for each trade (no Kafka imports)."""

from __future__ import annotations

from dataclasses import dataclass, field

from market_stream.models import Alert, Candle, Gap


@dataclass
class Outputs:
    candles: list[Candle] = field(default_factory=list)
    alerts: list[Alert] = field(default_factory=list)
    gaps: list[Gap] = field(default_factory=list)

    def extend(self, other: Outputs) -> None:
        self.candles.extend(other.candles)
        self.alerts.extend(other.alerts)
        self.gaps.extend(other.gaps)

    def __bool__(self) -> bool:
        return bool(self.candles or self.alerts or self.gaps)
