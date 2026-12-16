from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from market_stream.common.recovery import resume_window
from market_stream.consumers.spikes.detector import SpikeDetector, spike_alert_id
from market_stream.models import Alert, Trade

T0 = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)  # a 2-minute block boundary
WINDOW = timedelta(seconds=60)
COOLDOWN = timedelta(seconds=120)
LATENESS = timedelta(seconds=5)


def trade(trade_id: int, seconds: float, price: str, product: str = "BTC-USD") -> Trade:
    t = T0 + timedelta(seconds=seconds)
    return Trade(
        trade_id=trade_id,
        product_id=product,
        price=Decimal(price),
        size=Decimal("1"),
        maker_side="buy",
        event_time=t,
        received_at=t,
    )


def detector(emit_from: datetime | None = None) -> SpikeDetector:
    return SpikeDetector(
        threshold_pct=Decimal("0.5"),
        window=WINDOW,
        cooldown=COOLDOWN,
        lateness=LATENESS,
        emit_from=emit_from,
    )


def run(det: SpikeDetector, trades: list[Trade]) -> list[Alert]:
    alerts: list[Alert] = []
    for t in trades:
        alerts.extend(det.process(t).alerts)
    return alerts


# --- threshold --------------------------------------------------------------------------


def test_exactly_threshold_alerts_just_below_does_not() -> None:
    # 100 -> 100.5 is exactly 0.5 %; 100 -> 100.49 is 0.49 %.
    assert run(detector(), [trade(1, 0, "100"), trade(2, 60, "100.49")]) == []
    [alert] = run(detector(), [trade(1, 0, "100"), trade(2, 60, "100.5")])
    assert alert.type == "price_spike"
    assert alert.details["pct_change"] == "0.5000"
    assert alert.details["direction"] == "up"
    assert alert.details["ref_price"] == "100"
    assert alert.alert_id == spike_alert_id("BTC-USD", T0)


def test_down_moves_alert_too() -> None:
    [alert] = run(detector(), [trade(1, 0, "200"), trade(2, 61, "198.9")])
    assert alert.details["direction"] == "down"
    assert alert.details["pct_change"] == "0.5500"


def test_reference_is_last_trade_at_or_before_window_start() -> None:
    det = detector()
    trades = [
        trade(1, 0, "100"),  # 70 s before the last trade: too old once trade 2 exists
        trade(2, 9, "101"),  # the reference: last trade at or before t - 60 s
        trade(3, 30, "105"),  # inside the window: not a reference
        trade(4, 69, "101.4"),  # vs 101 -> 0.396 %: no alert (vs 100 it would be 1.4 %)
    ]
    assert run(det, trades) == []
    [alert] = run(det, [trade(5, 69.5, "101.6")])  # vs 101 -> 0.594 %
    assert alert.details["ref_time"] == (T0 + timedelta(seconds=9)).isoformat()


def test_no_alert_without_a_reference_60s_back() -> None:
    det = detector()
    assert run(det, [trade(1, 0, "100"), trade(2, 30, "150")]) == []
    assert det.stats["no_reference"] == 2


# --- cooldown blocks --------------------------------------------------------------------


def test_one_alert_per_product_per_block() -> None:
    det = detector()
    trades = [trade(1, 0, "100"), trade(2, 60, "101"), trade(3, 61, "101.5"), trade(4, 110, "102")]
    alerts = run(det, trades)
    assert [a.details["trade_id"] for a in alerts] == [2]  # 3 and 4 fall in the same block
    assert det.stats["cooldown_suppressed"] == 2

    # The next 2-minute block may alert again (reference at 61 s: 101.5 -> 102.1 = 0.59 %).
    [next_alert] = run(det, [trade(5, 121, "102.1")])
    assert next_alert.details["block_start"] == (T0 + COOLDOWN).isoformat()


def test_products_have_independent_blocks() -> None:
    det = detector()
    alerts = run(
        det,
        [
            trade(1, 0, "100", "BTC-USD"),
            trade(1, 0, "10", "ETH-USD"),
            trade(2, 60, "101", "BTC-USD"),
            trade(2, 60, "10.1", "ETH-USD"),
        ],
    )
    assert sorted(a.product_id for a in alerts) == ["BTC-USD", "ETH-USD"]


# --- late trades, duplicates, emit_from -------------------------------------------------


def test_late_and_duplicate_trades_are_ignored() -> None:
    det = detector()
    run(det, [trade(1, 0, "100"), trade(2, 60, "100")])
    assert run(det, [trade(3, 54, "150")]) == []  # 6 s older than newest: late
    assert run(det, [trade(2, 60, "150")]) == []  # duplicate id
    assert det.stats["late"] == 1 and det.stats["duplicates"] == 1


def test_blocks_before_emit_from_are_suppressed_but_used() -> None:
    det = detector(emit_from=T0 + COOLDOWN)
    assert run(det, [trade(1, 0, "100"), trade(2, 60, "101"), trade(3, 61, "101.5")]) == []
    assert det.stats["replay_suppressed"] == 1 and det.stats["cooldown_suppressed"] == 1


# --- restart equivalence ----------------------------------------------------------------


def _random_walk(seed: int, n: int = 4000) -> list[tuple[Trade, datetime]]:
    rng = random.Random(seed)
    prices = {"BTC-USD": 100.0, "ETH-USD": 50.0, "SOL-USD": 20.0}
    ids = {p: 1000 * (i + 1) for i, p in enumerate(prices)}
    stream: list[tuple[Trade, datetime]] = []
    clock = 0.0
    for _ in range(n):
        clock += rng.expovariate(2)
        product = rng.choice(list(prices))
        prices[product] *= 1 + rng.gauss(0, 0.0015)  # volatile enough to spike often
        ids[product] += 1
        t = trade(ids[product], clock, f"{prices[product]:.4f}", product)
        stream.append((t, T0 + timedelta(seconds=clock + rng.uniform(0, 2))))
    stream.sort(key=lambda item: item[1])
    return stream


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_restart_at_any_point_gives_identical_alerts(seed: int) -> None:
    stream = _random_walk(seed)
    margin = timedelta(seconds=30)

    full = detector()
    expected = {a.alert_id: a for t, _ in stream for a in full.process(t).alerts}
    assert len(expected) > 20

    rng = random.Random(seed)
    for cut in sorted(rng.sample(range(1, len(stream)), 20)):
        before = detector()
        got = {a.alert_id: a for t, _ in stream[:cut] for a in before.process(t).alerts}
        resume_from = resume_window(
            before.resume_hint(),
            stream[cut - 1][0].event_time,
            window=COOLDOWN,
            lateness=LATENESS,
            max_lookback=timedelta(hours=1),
        )
        seek_time = resume_from - WINDOW - margin  # extra_lookback = window
        seek = min(
            next((i for i, (_, rt) in enumerate(stream) if rt >= seek_time), len(stream)), cut
        )
        after = detector(emit_from=resume_from)
        got.update({a.alert_id: a for t, _ in stream[seek:] for a in after.process(t).alerts})
        assert got == expected, f"cut at {cut} diverged"
