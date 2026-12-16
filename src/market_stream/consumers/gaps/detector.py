"""Pure trade-gap detection (no Kafka imports).

Coinbase trade ids are contiguous per product (verified on the live feed; see
"Verified facts" in context.md), so a missing trade shows up as a jump when the next
trade arrives. Per product:

- id == last + 1: normal.
- id >  last + 1: a gap of (id - last - 1) trades, reported once as a `Gap` row and a
  `trade_gap` alert. It is tagged `during_reconnect` when the trades on its two sides
  arrived on different WebSocket connections (`feed_session`), both known.
- id <= last: a duplicate (e.g. re-sent after a reconnect) or out of order; counted only.

Gap ids and alert ids are deterministic, so a replay after a restart re-emits the same
rows and alerts, which upserts make harmless.
"""

from __future__ import annotations

import hashlib
from collections import Counter
from dataclasses import dataclass
from datetime import datetime

from market_stream.consumers.outputs import Outputs
from market_stream.models import Alert, Gap, Trade


def gap_alert_id(product_id: str, first_missing: int, last_missing: int) -> str:
    key = f"trade_gap|{product_id}|{first_missing}|{last_missing}"
    return hashlib.sha256(key.encode()).hexdigest()[:32]


@dataclass(frozen=True)
class _Last:
    trade_id: int
    event_time: datetime
    feed_session: int


class GapDetector:
    def __init__(self, *, emit_from: datetime | None = None) -> None:
        # emit_from is accepted for the Processor interface; gaps need no suppression:
        # a replay starts every product from a known trade, so it never invents a gap.
        del emit_from
        self._last: dict[str, _Last] = {}
        self.stats: Counter[str] = Counter()

    def process(self, trade: Trade) -> Outputs:
        out = Outputs()
        last = self._last.get(trade.product_id)
        if last is not None and trade.trade_id <= last.trade_id:
            self.stats["duplicates"] += 1
            return out
        if last is not None and trade.trade_id > last.trade_id + 1:
            self._report(trade, last, out)
        self.stats["accepted"] += 1
        self._last[trade.product_id] = _Last(trade.trade_id, trade.event_time, trade.feed_session)
        return out

    def resume_hint(self) -> datetime | None:
        """A replay must include every product's last trade to keep detecting gaps."""
        return min((last.event_time for last in self._last.values()), default=None)

    def _report(self, trade: Trade, last: _Last, out: Outputs) -> None:
        first_missing, last_missing = last.trade_id + 1, trade.trade_id - 1
        during_reconnect = bool(
            last.feed_session and trade.feed_session and last.feed_session != trade.feed_session
        )
        gap = Gap(
            product_id=trade.product_id,
            first_missing_trade_id=first_missing,
            last_missing_trade_id=last_missing,
            missing=last_missing - first_missing + 1,
            during_reconnect=during_reconnect,
            before_time=last.event_time,
            after_time=trade.event_time,
        )
        self.stats["gaps"] += 1
        self.stats["missing_trades"] += gap.missing
        out.gaps.append(gap)
        out.alerts.append(
            Alert(
                alert_id=gap_alert_id(trade.product_id, first_missing, last_missing),
                type="trade_gap",
                product_id=trade.product_id,
                event_time=trade.event_time,
                details={
                    "first_missing_trade_id": first_missing,
                    "last_missing_trade_id": last_missing,
                    "missing": gap.missing,
                    "during_reconnect": during_reconnect,
                    "before_time": last.event_time.isoformat(),
                    "after_time": trade.event_time.isoformat(),
                },
            )
        )
