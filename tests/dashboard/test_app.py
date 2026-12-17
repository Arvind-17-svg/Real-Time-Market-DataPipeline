"""Smoke test: the dashboard script runs end to end on a small database without errors
(Streamlit's AppTest harness; Kafka panels work or degrade to a warning)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from market_stream.config import get_settings
from market_stream.models import Candle
from market_stream.storage.sqlite_store import SqliteStore

APP = Path(__file__).resolve().parents[2] / "src" / "market_stream" / "dashboard" / "app.py"


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    db = tmp_path / "m.db"
    monkeypatch.setenv("SQLITE_PATH", str(db))
    monkeypatch.setenv("RAW_SINK_DIR", str(tmp_path / "raw"))
    monkeypatch.setenv("MONITOR_TIMEOUT_S", "2")
    get_settings.cache_clear()
    yield db
    get_settings.cache_clear()


def test_dashboard_without_data(env: Path) -> None:
    at = AppTest.from_file(str(APP)).run(timeout=30)
    assert not at.exception
    assert "No data yet" in at.info[0].value


def test_dashboard_renders_candles(env: Path) -> None:
    t0 = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=10)
    with SqliteStore(env) as store:
        store.upsert(
            [
                Candle(
                    product_id="BTC-USD",
                    window_start=t0 + timedelta(minutes=m),
                    window_end=t0 + timedelta(minutes=m + 1),
                    open=Decimal("100"),
                    high=Decimal("101"),
                    low=Decimal("99"),
                    close=Decimal("100.5"),
                    volume=Decimal("1.5"),
                    vwap=Decimal("100.2"),
                    trade_count=7,
                    late_trades_dropped=0,
                )
                for m in range(5)
            ]
        )
    at = AppTest.from_file(str(APP)).run(timeout=30)
    assert not at.exception, at.exception
    labels = {m.label: m.value for m in at.metric}
    assert labels["Trades, last closed minute"] == "7"
    assert labels["Gaps, last 24 h"] == "0"
    assert at.selectbox[0].value == "BTC-USD"
