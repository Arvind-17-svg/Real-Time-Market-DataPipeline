from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from market_stream.consumers.raw_sink.writer import RawRecord, write_batch
from market_stream.models import Candle, Gap, Trade
from market_stream.monitoring.report import build_report, to_markdown
from market_stream.storage.sqlite_store import SqliteStore

T0 = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)


def trade(i: int, seconds: float, latency_ms: int, session: int, product: str = "BTC-USD") -> Trade:
    t = T0 + timedelta(seconds=seconds)
    return Trade(
        trade_id=i,
        product_id=product,
        price=Decimal("1"),
        size=Decimal("1"),
        maker_side="buy",
        event_time=t,
        received_at=t + timedelta(milliseconds=latency_ms),
        feed_session=session,
    )


def test_report_from_archive_and_sqlite(tmp_path: Path) -> None:
    raw, db = tmp_path / "raw", tmp_path / "m.db"
    # 2 minutes of BTC (120 trades) + 10 ETH; ETH trade 5 delivered twice; a reconnect
    # after BTC trade 59; latencies -10 ms .. 109 ms for BTC.
    trades = [trade(i, i, i - 10, 1 if i < 60 else 2) for i in range(120)]
    trades += [trade(1000 + i, i * 12, 50, 1, "ETH-USD") for i in range(10)]
    trades.append(trades[-5])
    records = [RawRecord(t, 0, offset) for offset, t in enumerate(trades)]
    write_batch(raw, 0, 0, len(records) - 1, records)

    with SqliteStore(db) as store:
        candle = Candle(
            product_id="BTC-USD",
            window_start=T0,
            window_end=T0 + timedelta(minutes=1),
            open=Decimal("1"),
            high=Decimal("1"),
            low=Decimal("1"),
            close=Decimal("1"),
            volume=Decimal("60"),
            vwap=Decimal("1"),
            trade_count=60,
            late_trades_dropped=2,
        )
        store.upsert(
            [candle],
            gaps=[
                Gap(
                    product_id="BTC-USD",
                    first_missing_trade_id=200,
                    last_missing_trade_id=203,
                    missing=4,
                    during_reconnect=True,
                    before_time=T0,
                    after_time=T0 + timedelta(seconds=5),
                )
            ],
            closed_by={("BTC-USD", T0): datetime.now(UTC) - timedelta(milliseconds=300)},
        )

    r = build_report(raw, db)
    assert [(p.product_id, p.trades, p.records) for p in r.products] == [
        ("BTC-USD", 120, 120),
        ("ETH-USD", 10, 11),
    ]
    assert r.trades == 130 and r.duplicates == 1
    assert r.reconnects == 1
    assert r.feed_latency_ms is not None
    assert r.feed_latency_ms["min"] == -10
    assert 0 < r.feed_latency_ms["negative_share"] < 0.1
    assert r.candle_latency_ms is not None and r.candle_latency_ms["p50"] >= 300
    assert (r.candles, r.late_trades) == (1, 2)
    assert r.late_pct == round(100 * 2 / 62, 4)
    assert (r.gaps, r.missing_trades, r.gaps_during_reconnect) == (1, 4, 1)

    text = to_markdown(r)
    assert "| Duplicate trade records removed | 1 |" in text
    assert "| Reconnects | 1 |" in text

    # Bounded to the first 30 s: only those trades count.
    early = build_report(raw, db, until=T0 + timedelta(seconds=30))
    assert early.trades == 30 + 3 and early.reconnects == 0


def test_report_with_nothing_yet(tmp_path: Path) -> None:
    r = build_report(tmp_path / "raw", tmp_path / "m.db")
    assert r.trades == 0 and r.feed_latency_ms is None and r.reconnects is None
    assert "n/a" in to_markdown(r)
