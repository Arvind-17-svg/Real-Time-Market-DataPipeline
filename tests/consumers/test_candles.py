from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta
from decimal import Context, Decimal

import pytest

from market_stream.common.recovery import resume_window
from market_stream.consumers.candles.aggregator import (
    WINDOW,
    CandleAggregator,
    late_alert_id,
    window_start_of,
)
from market_stream.models import Candle, Trade

T0 = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)  # a minute boundary
LATENESS = timedelta(seconds=5)


def trade(
    trade_id: int,
    seconds: float,
    price: str = "100",
    size: str = "1",
    product: str = "BTC-USD",
) -> Trade:
    t = T0 + timedelta(seconds=seconds)
    return Trade(
        trade_id=trade_id,
        product_id=product,
        price=Decimal(price),
        size=Decimal(size),
        maker_side="buy",
        event_time=t,
        received_at=t + timedelta(milliseconds=50),
    )


def feed(agg: CandleAggregator, trades: list[Trade]) -> list[Candle]:
    candles: list[Candle] = []
    for t in trades:
        candles.extend(agg.add(t).candles)
    return candles


# --- window boundaries ------------------------------------------------------------------


def test_boundary_trades_fall_in_the_right_window() -> None:
    assert window_start_of(T0 + timedelta(seconds=59, microseconds=999_999)) == T0
    assert window_start_of(T0 + timedelta(seconds=60)) == T0 + WINDOW

    agg = CandleAggregator(LATENESS)
    candles = feed(
        agg,
        [
            trade(1, 0.0),  # first instant of window 12:00
            trade(2, 59.999999, price="101"),  # last instant of window 12:00
            trade(3, 60.0, price="102"),  # first instant of window 12:01
            trade(4, 125.0),  # watermark 12:02:00 closes 12:00 and 12:01
        ],
    )
    assert [(c.window_start, c.trade_count) for c in candles] == [(T0, 2), (T0 + WINDOW, 1)]
    assert candles[0].close == Decimal("101")
    assert candles[0].window_end == T0 + WINDOW


def test_window_closes_exactly_when_watermark_reaches_its_end() -> None:
    agg = CandleAggregator(LATENESS)
    assert feed(agg, [trade(1, 10), trade(2, 64.999)]) == []  # watermark 12:00:59.999
    [candle] = feed(agg, [trade(3, 65)])  # watermark 12:01:00.000 == window_end
    assert candle.window_start == T0


# --- OHLC and VWAP ----------------------------------------------------------------------


def test_ohlc_volume_vwap_exact() -> None:
    agg = CandleAggregator(LATENESS)
    trades = [
        trade(1, 1, price="42994.53", size="0.00023532"),
        trade(2, 2, price="42995.10", size="0.5"),
        trade(3, 3, price="42990.01", size="1.25"),
        trade(4, 4, price="42993.99", size="0.00000003"),
    ]
    [candle] = feed(agg, [*trades, trade(5, 70)])

    assert candle.open == Decimal("42994.53")
    assert candle.high == Decimal("42995.10")
    assert candle.low == Decimal("42990.01")
    assert candle.close == Decimal("42993.99")
    assert candle.volume == Decimal("1.75023535")
    notional = sum((t.price * t.size for t in trades), Decimal(0))
    assert candle.vwap == Context(prec=28).divide(notional, Decimal("1.75023535"))
    assert candle.trade_count == 4
    assert candle.late_trades_dropped == 0


def test_open_close_follow_event_time_not_arrival_order() -> None:
    agg = CandleAggregator(LATENESS)
    arrivals = [
        trade(2, 20, price="102"),
        trade(1, 10, price="101"),  # earlier event, arrives later (within lateness)
        trade(4, 40, price="104"),
        trade(3, 30, price="103"),
    ]
    [candle] = feed(agg, [*arrivals, trade(5, 70)])
    assert (candle.open, candle.close) == (Decimal("101"), Decimal("104"))


def test_same_timestamp_ordered_by_trade_id() -> None:
    agg = CandleAggregator(LATENESS)
    [candle] = feed(agg, [trade(8, 5, price="2"), trade(7, 5, price="1"), trade(9, 70)])
    assert (candle.open, candle.close) == (Decimal("1"), Decimal("2"))


# --- late trades ------------------------------------------------------------------------


def test_late_trades_dropped_counted_and_alerted_once_per_window() -> None:
    agg = CandleAggregator(LATENESS)
    [closed] = feed(agg, [trade(1, 10), trade(2, 66)])  # 12:00 closes
    assert closed.trade_count == 1

    out1 = agg.add(trade(3, 30))  # belongs to the closed 12:00 window
    out2 = agg.add(trade(4, 45))
    assert out1.candles == out2.candles == []
    assert [a.type for a in out1.alerts] == ["late_trade"]
    assert out1.alerts[0].alert_id == late_alert_id("BTC-USD", T0)
    assert out1.alerts[0].details["window_start"] == T0.isoformat()
    assert out2.alerts == []  # rate limited: one alert per closed window
    assert agg.stats["late"] == 2

    # Both arrived while the watermark (12:01:01) was in minute 12:01, so they are
    # reported on the 12:01 candle. The closed 12:00 candle is never reopened.
    [next_candle] = feed(agg, [trade(5, 130)])
    assert next_candle.window_start == T0 + WINDOW
    assert next_candle.late_trades_dropped == 2
    assert next_candle.trade_count == 1


def test_trade_within_lateness_is_not_late() -> None:
    agg = CandleAggregator(LATENESS)
    feed(agg, [trade(1, 10), trade(2, 63)])  # watermark 12:00:58, 12:00 still open
    out = agg.add(trade(3, 59))
    assert out.alerts == [] and agg.stats["late"] == 0
    [candle] = feed(agg, [trade(4, 70)])
    assert candle.trade_count == 2


# --- duplicates -------------------------------------------------------------------------


def test_duplicates_in_open_window_ignored() -> None:
    agg = CandleAggregator(LATENESS)
    t = trade(1, 10, price="100", size="2")
    [candle] = feed(agg, [t, t, trade(1, 10, price="100", size="2"), trade(2, 70)])
    assert candle.trade_count == 1
    assert candle.volume == Decimal("2")
    assert agg.stats["duplicates"] == 2


def test_duplicate_of_closed_window_is_not_late() -> None:
    """A trade re-sent after a reconnect (last_match) must not count as late."""
    agg = CandleAggregator(LATENESS)
    feed(agg, [trade(1, 58), trade(2, 66)])  # 12:00 closes
    out = agg.add(trade(1, 58))
    assert out.alerts == []
    assert agg.stats["late"] == 0 and agg.stats["duplicates"] == 1


# --- multiple products ------------------------------------------------------------------


def test_products_interleaved_have_independent_windows_and_watermarks() -> None:
    agg = CandleAggregator(LATENESS)
    btc = "BTC-USD"
    eth = "ETH-USD"
    candles = feed(
        agg,
        [
            trade(1, 5, price="100", product=btc),
            trade(1, 6, price="10", product=eth),  # same trade_id, other product
            trade(2, 20, price="101", product=btc),
            trade(2, 30, price="11", product=eth),
            trade(3, 70, price="102", product=btc),  # closes BTC 12:00 only
        ],
    )
    assert [(c.product_id, c.close) for c in candles] == [(btc, Decimal("101"))]

    # BTC's watermark does not affect ETH: this ETH trade is still on time.
    assert agg.add(trade(3, 50, price="12", product=eth)).alerts == []
    [eth_candle] = feed(agg, [trade(4, 66, product=eth)])
    assert (eth_candle.product_id, eth_candle.trade_count) == (eth, 3)
    assert eth_candle.close == Decimal("12")


# --- emit_from suppression --------------------------------------------------------------


def test_windows_before_emit_from_are_tracked_but_not_emitted() -> None:
    agg = CandleAggregator(LATENESS, emit_from=T0 + WINDOW)
    candles = feed(agg, [trade(1, 10), trade(2, 70), trade(3, 130)])
    assert [c.window_start for c in candles] == [T0 + WINDOW]
    assert agg.stats["suppressed"] == 1
    # The suppressed window still counts as closed: a trade for it is late.
    assert agg.add(trade(4, 20)).alerts[0].type == "late_trade"


# --- restart equivalence (pure model of the M3 "done when") -----------------------------


def _synthetic_stream(seed: int, n: int = 3000) -> list[tuple[Trade, datetime]]:
    """Trades for 3 products with out-of-order delivery, duplicates and late arrivals.
    Each item is (trade, record_time); record_time stands in for the Kafka timestamp."""
    rng = random.Random(seed)
    stream: list[tuple[Trade, datetime]] = []
    ids = {"BTC-USD": 1000, "ETH-USD": 5000, "SOL-USD": 9000}
    clock = 0.0
    for _ in range(n):
        clock += rng.expovariate(1)  # ~1 trade/s overall: ~50 minutes of windows
        product = rng.choice(list(ids))
        ids[product] += 1
        lag = rng.uniform(0, 2) if rng.random() > 0.01 else rng.uniform(6, 20)  # 1% late
        t = trade(
            ids[product],
            clock,
            price=f"{100 + rng.randint(-500, 500) / 100:.2f}",
            size=f"{rng.randint(1, 10**6) / 10**6:.6f}",
            product=product,
        )
        stream.append((t, T0 + timedelta(seconds=clock + lag)))
        if rng.random() < 0.01:  # re-sent duplicate shortly after
            stream.append((t, T0 + timedelta(seconds=clock + lag + 0.5)))
    stream.sort(key=lambda item: item[1])  # Kafka order = record time order
    return stream


def _upsert(store: dict[tuple[str, datetime], Candle], candles: list[Candle]) -> None:
    for c in candles:
        store[(c.product_id, c.window_start)] = c


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_restart_at_any_point_gives_identical_candles(seed: int) -> None:
    stream = _synthetic_stream(seed)
    margin = timedelta(seconds=30)

    uninterrupted: dict[tuple[str, datetime], Candle] = {}
    agg = CandleAggregator(LATENESS)
    for t, _ in stream:
        _upsert(uninterrupted, agg.add(t).candles)
    assert len(uninterrupted) > 100

    rng = random.Random(seed)
    for cut in sorted(rng.sample(range(1, len(stream)), 25)):
        store: dict[tuple[str, datetime], Candle] = {}
        before = CandleAggregator(LATENESS)
        for t, _ in stream[:cut]:  # processed and committed before the crash
            _upsert(store, before.add(t).candles)

        # The runner commits before.earliest_open_window() as the resume hint.
        resume_from = resume_window(
            before.earliest_open_window(),
            stream[cut - 1][0].event_time,
            window=WINDOW,
            lateness=LATENESS,
            max_lookback=timedelta(hours=1),
        )
        seek_time = resume_from - margin
        seek = next((i for i, (_, rt) in enumerate(stream) if rt >= seek_time), len(stream))
        seek = min(seek, cut)
        after = CandleAggregator(LATENESS, emit_from=resume_from)
        for t, _ in stream[seek:]:
            _upsert(store, after.add(t).candles)

        assert store == uninterrupted, f"cut at {cut} diverged"
