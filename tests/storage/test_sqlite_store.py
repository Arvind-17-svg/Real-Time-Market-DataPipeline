from __future__ import annotations

import sqlite3
import threading
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from market_stream.models import Alert, Candle, Gap
from market_stream.storage.sqlite_store import SqliteStore

T0 = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)


def candle(start: datetime = T0, close: str = "101.5", count: int = 3) -> Candle:
    return Candle(
        product_id="BTC-USD",
        window_start=start,
        window_end=start + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("102"),
        low=Decimal("0.00000003"),
        close=Decimal(close),
        volume=Decimal("1.75023535"),
        vwap=Decimal("42993.12345678901234567890123"),
        trade_count=count,
        late_trades_dropped=0,
    )


def alert(details: dict[str, object]) -> Alert:
    return Alert(
        alert_id="abc",
        type="late_trade",
        product_id="BTC-USD",
        event_time=T0 + timedelta(seconds=30, microseconds=5),
        details=details,
    )


def test_round_trip_is_exact(tmp_path: Path) -> None:
    with SqliteStore(tmp_path / "m.db") as store:
        store.upsert([candle()])
        assert store.candles() == [candle()]


def test_candle_upsert_is_idempotent(tmp_path: Path) -> None:
    with SqliteStore(tmp_path / "m.db") as store:
        store.upsert([candle(close="1"), candle(T0 + timedelta(minutes=1))])
        store.upsert([candle(close="2", count=4)])  # re-emitted, corrected
        rows = store.candles()
    assert len(rows) == 2
    assert (rows[0].close, rows[0].trade_count) == (Decimal("2"), 4)


def test_alert_upsert_is_idempotent(tmp_path: Path) -> None:
    with SqliteStore(tmp_path / "m.db") as store:
        store.upsert(alerts=[alert({"n": 1})])
        store.upsert(alerts=[alert({"n": 2})])
        assert [a.details for a in store.alerts()] == [{"n": 2}]


def test_wal_mode_and_concurrent_reader(tmp_path: Path) -> None:
    path = tmp_path / "m.db"
    with SqliteStore(path) as writer, SqliteStore(path, read_only=True) as reader:
        mode = writer._conn.execute("PRAGMA journal_mode").fetchone()[0]
        assert mode == "wal"
        writer.upsert([candle()])
        assert reader.candles() == [candle()]


def test_gap_upsert_is_idempotent_and_round_trips(tmp_path: Path) -> None:
    gap = Gap(
        product_id="SOL-USD",
        first_missing_trade_id=101,
        last_missing_trade_id=105,
        missing=5,
        during_reconnect=True,
        before_time=T0,
        after_time=T0 + timedelta(seconds=2, microseconds=7),
    )
    with SqliteStore(tmp_path / "m.db") as store:
        store.upsert(gaps=[gap])
        store.upsert(gaps=[gap])
        assert store.gaps() == [gap]


def _latency_columns(path: Path) -> tuple[str | None, str | None]:
    conn = sqlite3.connect(path)
    try:
        return conn.execute(
            "SELECT closed_by_received_at, first_emitted_at FROM candles"
        ).fetchone()
    finally:
        conn.close()


def test_latency_columns_keep_the_first_emission(tmp_path: Path) -> None:
    closed_at = T0 + timedelta(minutes=1, seconds=5, microseconds=7)
    with SqliteStore(tmp_path / "s.db") as store:
        store.upsert([candle()], closed_by={("BTC-USD", T0): closed_at})
        first = _latency_columns(tmp_path / "s.db")
        # Re-emitted after a restart: much later, closed by a replayed trade.
        store.upsert([candle()], closed_by={("BTC-USD", T0): closed_at + timedelta(hours=1)})
    assert first[0] == "2026-12-16T12:01:05.000007Z"
    assert first[1] is not None
    assert _latency_columns(tmp_path / "s.db") == first


def _create_old_database(path: Path) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """CREATE TABLE candles (product_id TEXT NOT NULL, window_start TEXT NOT NULL,
               window_end TEXT NOT NULL, open TEXT NOT NULL, high TEXT NOT NULL,
               low TEXT NOT NULL, close TEXT NOT NULL, volume TEXT NOT NULL,
               vwap TEXT NOT NULL, trade_count INTEGER NOT NULL,
               late_trades_dropped INTEGER NOT NULL, updated_at TEXT NOT NULL,
               PRIMARY KEY (product_id, window_start)) WITHOUT ROWID;"""
    )
    conn.close()


def test_old_database_gains_latency_columns(tmp_path: Path) -> None:
    path = tmp_path / "old.db"
    _create_old_database(path)
    with SqliteStore(path) as store:
        store.upsert([candle()])
        assert store.candles() == [candle()]
    assert _latency_columns(path)[0] is None


def test_consumers_opening_an_old_database_at_once_all_succeed(tmp_path: Path) -> None:
    path = tmp_path / "old.db"
    _create_old_database(path)
    barrier = threading.Barrier(8)
    errors: list[BaseException] = []

    def open_store() -> None:
        barrier.wait()
        try:
            SqliteStore(path).close()
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=open_store) for _ in range(8)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    assert errors == []
    assert _latency_columns(path) is None  # columns exist; table is empty
