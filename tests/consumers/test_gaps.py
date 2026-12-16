from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from market_stream.common.recovery import resume_window
from market_stream.consumers.gaps.detector import GapDetector, gap_alert_id
from market_stream.models import Gap, Trade

T0 = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)
SESSION_A, SESSION_B = 1797440000000, 1797440099999


def trade(
    trade_id: int, seconds: float, product: str = "BTC-USD", session: int = SESSION_A
) -> Trade:
    t = T0 + timedelta(seconds=seconds)
    return Trade(
        trade_id=trade_id,
        product_id=product,
        price=Decimal("100"),
        size=Decimal("1"),
        maker_side="sell",
        event_time=t,
        received_at=t,
        feed_session=session,
    )


def run(det: GapDetector, trades: list[Trade]) -> list[Gap]:
    gaps: list[Gap] = []
    for t in trades:
        gaps.extend(det.process(t).gaps)
    return gaps


def test_contiguous_ids_have_no_gaps() -> None:
    det = GapDetector()
    assert run(det, [trade(i, i) for i in range(1, 50)]) == []
    assert det.stats["accepted"] == 49


def test_gap_reported_with_exact_range_and_alert() -> None:
    det = GapDetector()
    run(det, [trade(10, 1), trade(11, 2)])
    out = det.process(trade(15, 3))
    assert out.gaps == [
        Gap(
            product_id="BTC-USD",
            first_missing_trade_id=12,
            last_missing_trade_id=14,
            missing=3,
            during_reconnect=False,
            before_time=T0 + timedelta(seconds=2),
            after_time=T0 + timedelta(seconds=3),
        )
    ]
    [alert] = out.alerts
    assert alert.type == "trade_gap"
    assert alert.alert_id == gap_alert_id("BTC-USD", 12, 14)
    assert alert.details["missing"] == 3


def test_duplicates_and_lower_ids_are_counted_not_alerted() -> None:
    det = GapDetector()
    out = run(det, [trade(10, 1), trade(11, 2), trade(11, 2), trade(9, 3), trade(12, 4)])
    assert out == []
    assert det.stats["duplicates"] == 2


@pytest.mark.parametrize(
    ("before", "after", "expected"),
    [
        (SESSION_A, SESSION_B, True),  # different connections: spans a reconnect
        (SESSION_A, SESSION_A, False),
        (0, SESSION_B, False),  # unknown session: cannot claim a reconnect
    ],
)
def test_reconnect_tagging(before: int, after: int, expected: bool) -> None:
    det = GapDetector()
    det.process(trade(10, 1, session=before))
    [gap] = det.process(trade(13, 2, session=after)).gaps
    assert gap.during_reconnect is expected


def test_first_trade_after_reconnect_without_gap_is_fine() -> None:
    det = GapDetector()
    assert run(det, [trade(10, 1, session=SESSION_A), trade(11, 2, session=SESSION_B)]) == []


def test_products_tracked_independently() -> None:
    det = GapDetector()
    gaps = run(
        det,
        [
            trade(10, 1, "BTC-USD"),
            trade(500, 1, "ETH-USD"),
            trade(11, 2, "BTC-USD"),
            trade(502, 2, "ETH-USD"),
        ],
    )
    assert [(g.product_id, g.missing) for g in gaps] == [("ETH-USD", 1)]


def test_restart_at_any_point_gives_identical_gaps() -> None:
    rng = random.Random(7)
    ids = {"BTC-USD": 1000, "ETH-USD": 5000, "SOL-USD": 9000}
    stream: list[tuple[Trade, datetime]] = []
    clock = 0.0
    for _ in range(3000):
        clock += rng.expovariate(2)
        product = rng.choice(list(ids))
        ids[product] += 1 if rng.random() > 0.02 else rng.randint(2, 6)  # ~2% gaps
        stream.append((trade(ids[product], clock, product), T0 + timedelta(seconds=clock)))
        if rng.random() < 0.01:
            stream.append(stream[-1])  # duplicate
    full = GapDetector()
    expected = {
        (g.product_id, g.first_missing_trade_id): g for t, _ in stream for g in full.process(t).gaps
    }
    assert len(expected) > 30

    for cut in sorted(rng.sample(range(1, len(stream)), 25)):
        before = GapDetector()
        got = {
            (g.product_id, g.first_missing_trade_id): g
            for t, _ in stream[:cut]
            for g in before.process(t).gaps
        }
        resume_from = resume_window(
            before.resume_hint(),
            stream[cut - 1][0].event_time,
            window=timedelta(seconds=1),
            lateness=timedelta(0),
            max_lookback=timedelta(hours=1),
        )
        seek_time = resume_from - timedelta(seconds=30)
        seek = min(
            next((i for i, (_, rt) in enumerate(stream) if rt >= seek_time), len(stream)), cut
        )
        after = GapDetector(emit_from=resume_from)
        got.update(
            {
                (g.product_id, g.first_missing_trade_id): g
                for t, _ in stream[seek:]
                for g in after.process(t).gaps
            }
        )
        assert got == expected, f"cut at {cut} diverged"
