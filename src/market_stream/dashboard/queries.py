"""Read-only queries behind the dashboard (no Streamlit here, so they are unit-tested).

SQLite (candles, alerts, gaps) is opened read-only. Per-trade latency comes from the raw
Parquet archive through DuckDB; only files written recently are read, so a refresh does
not scan the whole archive.

Time windows ("last N hours") are measured back from the newest data, not the wall
clock, so a replayed recording displays too; `freshness` says how old that data is.

Prices become floats here, for charts only: pipeline logic never does this.
"""

from __future__ import annotations

import os
import sqlite3
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pandas as pd

from market_stream.storage.sqlite_store import iso_utc

PARQUET_GLOB = "date=*/product=*/*.parquet"

# received_at - event_time (ms) over the last $window before the newest received_at.
FEED_LATENCY_SQL = """
WITH t AS (
    SELECT epoch_us(received_at) - epoch_us(event_time) AS us, received_at
    FROM read_parquet($paths)
)
SELECT count(*), quantile_cont(us, 0.5) / 1000, quantile_cont(us, 0.95) / 1000
FROM t WHERE received_at >= (SELECT max(received_at) FROM t) - $window
"""


def connect_read_only(path: str | Path) -> sqlite3.Connection | None:
    """None if the database does not exist yet (no consumer has run)."""
    path = Path(path)
    if not path.exists():
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    conn.execute("PRAGMA busy_timeout=10000")
    return conn


def _utc(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True, format="ISO8601")


def latest_candle_end(conn: sqlite3.Connection) -> datetime | None:
    row = conn.execute("SELECT MAX(window_end) FROM candles").fetchone()
    return datetime.fromisoformat(row[0]) if row and row[0] else None


def products(conn: sqlite3.Connection) -> list[str]:
    return [r[0] for r in conn.execute("SELECT DISTINCT product_id FROM candles ORDER BY 1")]


def candles(conn: sqlite3.Connection, product_id: str, since: datetime) -> pd.DataFrame:
    df = pd.read_sql_query(
        "SELECT window_start, open, high, low, close, volume, vwap, trade_count, "
        "late_trades_dropped FROM candles WHERE product_id = ? AND window_start >= ? "
        "ORDER BY window_start",
        conn,
        params=(product_id, iso_utc(since)),
    )
    df["window_start"] = _utc(df["window_start"])
    for col in ("open", "high", "low", "close", "volume", "vwap"):
        df[col] = df[col].astype(float)
    return df


def trades_per_minute(conn: sqlite3.Connection, since: datetime) -> pd.DataFrame:
    """One row per (minute, product): trade_count from the closed candles."""
    df = pd.read_sql_query(
        "SELECT window_start, product_id, trade_count FROM candles WHERE window_start >= ? "
        "ORDER BY window_start, product_id",
        conn,
        params=(iso_utc(since),),
    )
    df["window_start"] = _utc(df["window_start"])
    return df


def latest_alerts(conn: sqlite3.Connection, limit: int = 20) -> pd.DataFrame:
    df = pd.read_sql_query(
        "SELECT event_time, type, product_id, details FROM alerts "
        "ORDER BY event_time DESC, alert_id LIMIT ?",
        conn,
        params=(limit,),
    )
    df["event_time"] = _utc(df["event_time"])
    return df


def gaps_since(conn: sqlite3.Connection, since: datetime) -> pd.DataFrame:
    df = pd.read_sql_query(
        "SELECT after_time, product_id, first_missing_trade_id, last_missing_trade_id, "
        "missing, during_reconnect FROM gaps WHERE after_time >= ? ORDER BY after_time DESC",
        conn,
        params=(iso_utc(since),),
    )
    df["after_time"] = _utc(df["after_time"])
    df["during_reconnect"] = df["during_reconnect"].astype(bool)
    return df


@dataclass(frozen=True)
class Percentiles:
    count: int
    p50_ms: float
    p95_ms: float


def candle_emission_latency(conn: sqlite3.Connection, since: datetime) -> Percentiles | None:
    """first_emitted_at - closed_by_received_at for candles first emitted since `since`
    (local clock on both sides: no exchange clock skew)."""
    df = pd.read_sql_query(
        "SELECT closed_by_received_at, first_emitted_at FROM candles "
        "WHERE closed_by_received_at IS NOT NULL AND first_emitted_at >= ?",
        conn,
        params=(iso_utc(since),),
    )
    if df.empty:
        return None
    ms = (_utc(df["first_emitted_at"]) - _utc(df["closed_by_received_at"])).dt.total_seconds()
    ms = ms * 1000
    return Percentiles(len(ms), float(ms.quantile(0.5)), float(ms.quantile(0.95)))


def recent_parquet_files(root: str | Path, written_within: timedelta) -> list[Path]:
    """Archive files modified within the given time (by file mtime)."""
    root = Path(root)
    if not root.exists():
        return []
    cutoff = time.time() - written_within.total_seconds()
    files = []
    for path in root.glob(PARQUET_GLOB):
        try:
            if os.stat(path).st_mtime >= cutoff:
                files.append(path)
        except FileNotFoundError:  # replaced by the sink mid-scan
            continue
    return sorted(files)


def feed_latency(files: list[Path], window: timedelta = timedelta(minutes=5)) -> Percentiles | None:
    """received_at - event_time over the last `window` of the given archive files
    (measured back from the newest received_at). Negative values mean our clock is
    behind the exchange's."""
    if not files:
        return None
    paths = [str(p) for p in files]
    try:
        with duckdb.connect() as con:
            row = con.execute(FEED_LATENCY_SQL, {"paths": paths, "window": window}).fetchone()
    except duckdb.IOException:  # a file was replaced while reading; next refresh retries
        return None
    if not row or not row[0]:
        return None
    return Percentiles(int(row[0]), float(row[1]), float(row[2]))


def freshness(newest: datetime | None, now: datetime | None = None) -> timedelta | None:
    if newest is None:
        return None
    return (now or datetime.now(UTC)) - newest
