from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from market_stream.consumers.raw_sink.writer import RawRecord, write_batch
from market_stream.dashboard import queries
from market_stream.models import Alert, Candle, Gap, Trade
from market_stream.storage.sqlite_store import SqliteStore

T0 = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)


def candle(product: str, minute: int, count: int = 3) -> Candle:
    start = T0 + timedelta(minutes=minute)
    return Candle(
        product_id=product,
        window_start=start,
        window_end=start + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("102.5"),
        low=Decimal("99"),
        close=Decimal("101"),
        volume=Decimal("2"),
        vwap=Decimal("100.75"),
        trade_count=count,
        late_trades_dropped=0,
    )


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / "m.db"
    with SqliteStore(path) as store:
        store.upsert(
            [candle("BTC-USD", m, count=10 + m) for m in range(5)]
            + [candle("ETH-USD", m) for m in range(3)],
            [
                Alert(
                    alert_id="a1",
                    type="price_spike",
                    product_id="ETH-USD",
                    event_time=T0 + timedelta(minutes=2),
                    details={"pct_change": "1.05"},
                )
            ],
            [
                Gap(
                    product_id="SOL-USD",
                    first_missing_trade_id=11,
                    last_missing_trade_id=15,
                    missing=5,
                    during_reconnect=True,
                    before_time=T0,
                    after_time=T0 + timedelta(seconds=9),
                )
            ],
            closed_by={("BTC-USD", T0): datetime.now(UTC) - timedelta(milliseconds=250)},
        )
    return path


def test_missing_database_reads_as_none(tmp_path: Path) -> None:
    assert queries.connect_read_only(tmp_path / "nope.db") is None


def test_sqlite_panels(db: Path) -> None:
    conn = queries.connect_read_only(db)
    assert conn is not None
    newest = queries.latest_candle_end(conn)
    assert newest == T0 + timedelta(minutes=5)
    assert queries.products(conn) == ["BTC-USD", "ETH-USD"]

    btc = queries.candles(conn, "BTC-USD", newest - timedelta(minutes=2))
    assert list(btc["trade_count"]) == [13, 14]
    assert btc["high"].iloc[0] == 102.5

    tpm = queries.trades_per_minute(conn, T0)
    assert len(tpm) == 8 and tpm["trade_count"].sum() == sum(range(10, 15)) + 9

    alerts = queries.latest_alerts(conn)
    assert list(alerts["type"]) == ["price_spike"]
    gaps = queries.gaps_since(conn, T0)
    assert gaps["during_reconnect"].tolist() == [True]
    assert queries.gaps_since(conn, T0 + timedelta(minutes=1)).empty

    emission = queries.candle_emission_latency(conn, datetime.now(UTC) - timedelta(minutes=5))
    assert emission is not None and emission.count == 1
    assert 250 <= emission.p50_ms < 5000

    with pytest.raises(Exception, match="readonly"):
        conn.execute("DELETE FROM candles")


def test_feed_latency_from_recent_parquet(tmp_path: Path) -> None:
    records = []
    for i in range(100):
        t = T0 + timedelta(seconds=i)
        trade = Trade(
            trade_id=i,
            product_id="BTC-USD",
            price=Decimal("1"),
            size=Decimal("1"),
            maker_side="buy",
            event_time=t,
            received_at=t + timedelta(milliseconds=i),  # latency 0..99 ms
        )
        records.append(RawRecord(trade, partition=0, offset=i))
    write_batch(tmp_path, 0, 0, 99, records)

    files = queries.recent_parquet_files(tmp_path, timedelta(minutes=10))
    assert len(files) == 1
    whole = queries.feed_latency(files, window=timedelta(hours=1))
    assert whole is not None
    assert whole.count == 100 and whole.p50_ms == pytest.approx(49.5)
    # Only the last 10 s before the newest trade: latencies 89.x..99 ms.
    tail = queries.feed_latency(files, window=timedelta(seconds=10))
    assert tail is not None and tail.count == 10 and tail.p50_ms > 89
    assert queries.feed_latency([]) is None
    assert queries.recent_parquet_files(tmp_path / "none", timedelta(minutes=1)) == []
