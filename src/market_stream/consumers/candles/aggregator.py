"""Pure 1-minute OHLCV + VWAP aggregation by event time (no Kafka imports).

Rules, all decided by event time so that a replay gives identical results:

- A trade belongs to the window `[minute, minute + 60 s)` containing its `event_time`.
- Per product, watermark = max event_time seen - allowed lateness. A window closes when
  `window_end <= watermark`; its candle is returned once, then the window is forgotten.
- A trade whose window has already closed is late: it is dropped, counted, and reported
  by at most one `late_trade` alert per (product, window). Closed windows never reopen.
- `late_trades_dropped` on a candle = late trades that arrived while the product's
  watermark was inside that candle's minute.
- Duplicates (same trade_id) are ignored, both in open windows and in recently closed
  ones, so a trade re-sent after a reconnect is not mistaken for a late trade.
- open/close are the trades with the smallest/largest (event_time, trade_id), not the
  first/last to arrive, so out-of-order arrival within the lateness allowance does not
  change the candle.
- Windows starting before `emit_from` are tracked but never emitted: after a restart they
  may be missing trades from before the replay point (see common/recovery.py).
"""

from __future__ import annotations

import hashlib
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import ROUND_HALF_EVEN, Context, Decimal

from market_stream.consumers.outputs import Outputs
from market_stream.models import Alert, Candle, Trade

WINDOW = timedelta(minutes=1)
# Sums are exact at this precision for any realistic volume; VWAP is then rounded once.
SUM_CONTEXT = Context(prec=60, rounding=ROUND_HALF_EVEN)
VWAP_CONTEXT = Context(prec=28, rounding=ROUND_HALF_EVEN)
# Keep trade ids of closed windows this long (by watermark) to recognise re-sent trades.
CLOSED_ID_RETENTION = timedelta(minutes=2)
# Forget which windows already raised a late_trade alert after this long.
ALERT_MEMORY = timedelta(hours=1)


def window_start_of(t: datetime) -> datetime:
    return t.replace(second=0, microsecond=0)


def late_alert_id(product_id: str, window_start: datetime) -> str:
    key = f"late_trade|{product_id}|{window_start.isoformat()}"
    return hashlib.sha256(key.encode()).hexdigest()[:32]


@dataclass
class _Window:
    start: datetime
    first: Trade
    last: Trade
    high: Decimal
    low: Decimal
    volume: Decimal
    notional: Decimal
    trade_ids: set[int]

    @classmethod
    def from_trade(cls, start: datetime, trade: Trade) -> _Window:
        return cls(
            start=start,
            first=trade,
            last=trade,
            high=trade.price,
            low=trade.price,
            volume=trade.size,
            notional=SUM_CONTEXT.multiply(trade.price, trade.size),
            trade_ids={trade.trade_id},
        )

    def add(self, trade: Trade) -> None:
        order = (trade.event_time, trade.trade_id)
        if order < (self.first.event_time, self.first.trade_id):
            self.first = trade
        if order > (self.last.event_time, self.last.trade_id):
            self.last = trade
        self.high = max(self.high, trade.price)
        self.low = min(self.low, trade.price)
        self.volume = SUM_CONTEXT.add(self.volume, trade.size)
        self.notional = SUM_CONTEXT.add(
            self.notional, SUM_CONTEXT.multiply(trade.price, trade.size)
        )
        self.trade_ids.add(trade.trade_id)

    def to_candle(self, product_id: str, late_trades_dropped: int) -> Candle:
        return Candle(
            product_id=product_id,
            window_start=self.start,
            window_end=self.start + WINDOW,
            open=self.first.price,
            high=self.high,
            low=self.low,
            close=self.last.price,
            volume=self.volume,
            vwap=VWAP_CONTEXT.divide(self.notional, self.volume),
            trade_count=len(self.trade_ids),
            late_trades_dropped=late_trades_dropped,
        )


@dataclass
class _ProductState:
    max_event_time: datetime | None = None
    open_windows: dict[datetime, _Window] = field(default_factory=dict)
    closed_ids: dict[datetime, set[int]] = field(default_factory=dict)  # window start -> ids
    late_by_minute: Counter[datetime] = field(default_factory=Counter)  # watermark minute
    alerted_windows: set[datetime] = field(default_factory=set)

    def watermark(self, lateness: timedelta) -> datetime | None:
        return None if self.max_event_time is None else self.max_event_time - lateness


class CandleAggregator:
    def __init__(self, allowed_lateness: timedelta, *, emit_from: datetime | None = None) -> None:
        if allowed_lateness < timedelta(0):
            raise ValueError("allowed_lateness must be >= 0")
        self._lateness = allowed_lateness
        self._emit_from = emit_from
        self._products: dict[str, _ProductState] = {}
        self.stats: Counter[str] = Counter()

    @property
    def emit_from(self) -> datetime | None:
        return self._emit_from

    def earliest_open_window(self) -> datetime | None:
        """Start of the earliest window not yet emitted, across all products.

        Every product that has traded has its latest window open, so this is where a
        replay must start to rebuild every product's state. Committed with the offsets
        as the restart hint (see common/recovery.py).
        """
        starts = [min(st.open_windows) for st in self._products.values() if st.open_windows]
        return min(starts, default=None)

    # Processor interface (common/consumer_runner.py)
    def process(self, trade: Trade) -> Outputs:
        return self.add(trade)

    def resume_hint(self) -> datetime | None:
        return self.earliest_open_window()

    def add(self, trade: Trade) -> Outputs:
        state = self._products.setdefault(trade.product_id, _ProductState())
        out = Outputs()
        start = window_start_of(trade.event_time)
        watermark = state.watermark(self._lateness)

        window = state.open_windows.get(start)
        if window is not None and trade.trade_id in window.trade_ids:
            self.stats["duplicates"] += 1
            return out
        if trade.trade_id in state.closed_ids.get(start, ()):
            self.stats["duplicates"] += 1
            return out
        if watermark is not None and start + WINDOW <= watermark:
            self._drop_late(trade, start, watermark, state, out)
            return out

        if window is None:
            state.open_windows[start] = _Window.from_trade(start, trade)
        else:
            window.add(trade)
        self.stats["accepted"] += 1

        if state.max_event_time is None or trade.event_time > state.max_event_time:
            state.max_event_time = trade.event_time
            self._close_ready(trade.product_id, state, out)
        return out

    def _drop_late(
        self,
        trade: Trade,
        start: datetime,
        watermark: datetime,
        state: _ProductState,
        out: Outputs,
    ) -> None:
        self.stats["late"] += 1
        state.late_by_minute[window_start_of(watermark)] += 1
        if start in state.alerted_windows:
            return
        state.alerted_windows.add(start)
        out.alerts.append(
            Alert(
                alert_id=late_alert_id(trade.product_id, start),
                type="late_trade",
                product_id=trade.product_id,
                event_time=trade.event_time,
                details={
                    "window_start": start.isoformat(),
                    "trade_id": trade.trade_id,
                    "watermark": watermark.isoformat(),
                    "late_by_s": str((watermark - (start + WINDOW)).total_seconds()),
                },
            )
        )

    def _close_ready(self, product_id: str, state: _ProductState, out: Outputs) -> None:
        watermark = state.watermark(self._lateness)
        assert watermark is not None
        for start in sorted(s for s in state.open_windows if s + WINDOW <= watermark):
            window = state.open_windows.pop(start)
            late = state.late_by_minute.pop(start, 0)
            state.closed_ids[start] = window.trade_ids
            if self._emit_from is not None and start < self._emit_from:
                self.stats["suppressed"] += 1  # partial after a restart: never emit
                continue
            out.candles.append(window.to_candle(product_id, late))
            self.stats["candles"] += 1
        self._prune(state, watermark)

    @staticmethod
    def _prune(state: _ProductState, watermark: datetime) -> None:
        for start in [s for s in state.closed_ids if s + WINDOW < watermark - CLOSED_ID_RETENTION]:
            del state.closed_ids[start]
        for minute in [m for m in state.late_by_minute if m + WINDOW <= watermark - ALERT_MEMORY]:
            del state.late_by_minute[minute]
        state.alerted_windows = {s for s in state.alerted_windows if s >= watermark - ALERT_MEMORY}
