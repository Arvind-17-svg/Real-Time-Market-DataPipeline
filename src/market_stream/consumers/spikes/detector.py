"""Pure price-spike detection by event time (no Kafka imports).

For each trade, per product: compare its price with the reference price `window` earlier,
i.e. the price of the most recent trade at or before `event_time - window`. Alert when

    abs(price - reference) / reference * 100 >= threshold_pct

Rate limiting uses fixed event-time blocks of `cooldown` length (aligned to the epoch):
at most one alert per product per block, with alert_id = hash(type, product, block).
Unlike a cooldown that starts at each alert, this depends on no earlier alert, so a
replay after a restart reproduces exactly the same alerts.

Trades more than `lateness` older than the newest trade seen for the product are
ignored (counted as late), and duplicate trade ids are ignored, as in the candle builder.
Alerts in blocks before `emit_from` are suppressed after a restart (see
common/recovery.py); the block still counts as used.
"""

from __future__ import annotations

import bisect
import hashlib
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import ROUND_HALF_EVEN, Context, Decimal

from market_stream.common.time_utils import floor_to
from market_stream.consumers.outputs import Outputs
from market_stream.models import Alert, Trade

PCT_CONTEXT = Context(prec=28, rounding=ROUND_HALF_EVEN)
PCT_DISPLAY = Decimal("0.0001")
BLOCK_MEMORY = timedelta(hours=1)


def spike_alert_id(product_id: str, block_start: datetime) -> str:
    key = f"price_spike|{product_id}|{block_start.isoformat()}"
    return hashlib.sha256(key.encode()).hexdigest()[:32]


@dataclass(frozen=True, order=True)
class _Point:
    event_time: datetime
    trade_id: int
    price: Decimal = field(compare=False)


@dataclass
class _ProductState:
    points: list[_Point] = field(default_factory=list)  # sorted by (event_time, trade_id)
    ids: set[int] = field(default_factory=set)
    max_event_time: datetime | None = None
    used_blocks: set[datetime] = field(default_factory=set)


class SpikeDetector:
    def __init__(
        self,
        *,
        threshold_pct: Decimal,
        window: timedelta,
        cooldown: timedelta,
        lateness: timedelta,
        emit_from: datetime | None = None,
    ) -> None:
        self._threshold = threshold_pct
        self._window = window
        self._cooldown = cooldown
        self._lateness = lateness
        self._emit_from = emit_from
        self._products: dict[str, _ProductState] = {}
        self.stats: Counter[str] = Counter()

    def process(self, trade: Trade) -> Outputs:
        st = self._products.setdefault(trade.product_id, _ProductState())
        out = Outputs()
        if st.max_event_time is not None and trade.event_time < st.max_event_time - self._lateness:
            self.stats["late"] += 1
            return out
        if trade.trade_id in st.ids:
            self.stats["duplicates"] += 1
            return out

        point = _Point(trade.event_time, trade.trade_id, trade.price)
        bisect.insort(st.points, point)
        st.ids.add(trade.trade_id)
        if st.max_event_time is None or trade.event_time > st.max_event_time:
            st.max_event_time = trade.event_time
        self.stats["accepted"] += 1

        reference = self._reference(st, trade.event_time - self._window)
        if reference is None:
            self.stats["no_reference"] += 1
        else:
            self._check(trade, reference, st, out)
        self._prune(st)
        return out

    def resume_hint(self) -> datetime | None:
        """Earliest block any product may still alert in (a replay must start at it,
        minus the window, to reproduce every decision from there on)."""
        blocks = [
            floor_to(st.max_event_time - self._lateness, self._cooldown)
            for st in self._products.values()
            if st.max_event_time is not None
        ]
        return min(blocks, default=None)

    @staticmethod
    def _reference(st: _ProductState, at_or_before: datetime) -> _Point | None:
        i = bisect.bisect_right(st.points, _Point(at_or_before, 2**63, Decimal(0)))
        return st.points[i - 1] if i > 0 else None

    def _check(self, trade: Trade, ref: _Point, st: _ProductState, out: Outputs) -> None:
        change = PCT_CONTEXT.subtract(trade.price, ref.price)
        pct = PCT_CONTEXT.multiply(PCT_CONTEXT.divide(abs(change), ref.price), Decimal(100))
        if pct < self._threshold:
            return
        block = floor_to(trade.event_time, self._cooldown)
        if block in st.used_blocks:
            self.stats["cooldown_suppressed"] += 1
            return
        st.used_blocks.add(block)
        if self._emit_from is not None and block < self._emit_from:
            self.stats["replay_suppressed"] += 1
            return
        self.stats["alerts"] += 1
        out.alerts.append(
            Alert(
                alert_id=spike_alert_id(trade.product_id, block),
                type="price_spike",
                product_id=trade.product_id,
                event_time=trade.event_time,
                details={
                    "pct_change": str(pct.quantize(PCT_DISPLAY, rounding=ROUND_HALF_EVEN)),
                    "direction": "up" if change > 0 else "down",
                    "window_s": int(self._window.total_seconds()),
                    "price": format(trade.price, "f"),
                    "ref_price": format(ref.price, "f"),
                    "ref_time": ref.event_time.isoformat(),
                    "trade_id": trade.trade_id,
                    "block_start": block.isoformat(),
                },
            )
        )

    def _prune(self, st: _ProductState) -> None:
        assert st.max_event_time is not None
        # Any future accepted trade is at or after max - lateness, so its reference is at
        # or after max - lateness - window: keep the last point before that boundary.
        boundary = st.max_event_time - self._lateness - self._window
        keep_from = bisect.bisect_right(st.points, _Point(boundary, 2**63, Decimal(0))) - 1
        if keep_from > 0:
            for p in st.points[:keep_from]:
                st.ids.discard(p.trade_id)
            del st.points[:keep_from]
        horizon = st.max_event_time - BLOCK_MEMORY
        st.used_blocks = {b for b in st.used_blocks if b >= horizon}
