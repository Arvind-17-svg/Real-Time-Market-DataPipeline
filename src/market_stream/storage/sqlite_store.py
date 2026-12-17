"""SQLite serving store (WAL mode): consumers upsert, the dashboard reads concurrently.

Every write is an idempotent upsert (design rule 5):
- candles on (product_id, window_start)
- alerts on alert_id
- gaps on (product_id, first_missing_trade_id)

Money is stored as TEXT (exact Decimal strings), times as fixed-width UTC ISO 8601
("2026-12-16T17:01:00.000000Z") so they sort correctly as text.

Candles also keep two latency columns (M5), written once and never overwritten by a
re-emission after a restart: `closed_by_received_at`, when our adapter received the trade
whose arrival closed the window, and `first_emitted_at`, when the candle was first
written. Both are local-clock times, so their difference is free of exchange clock skew.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Self

from market_stream.models import Alert, Candle, Gap

SCHEMA = """
CREATE TABLE IF NOT EXISTS candles (
    product_id          TEXT    NOT NULL,
    window_start        TEXT    NOT NULL,
    window_end          TEXT    NOT NULL,
    open                TEXT    NOT NULL,
    high                TEXT    NOT NULL,
    low                 TEXT    NOT NULL,
    close               TEXT    NOT NULL,
    volume              TEXT    NOT NULL,
    vwap                TEXT    NOT NULL,
    trade_count         INTEGER NOT NULL,
    late_trades_dropped INTEGER NOT NULL,
    updated_at          TEXT    NOT NULL,
    closed_by_received_at TEXT,
    first_emitted_at      TEXT,
    PRIMARY KEY (product_id, window_start)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS alerts (
    alert_id   TEXT PRIMARY KEY,
    type       TEXT NOT NULL,
    product_id TEXT NOT NULL,
    event_time TEXT NOT NULL,
    details    TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS alerts_by_time ON alerts (event_time);

CREATE TABLE IF NOT EXISTS gaps (
    product_id             TEXT    NOT NULL,
    first_missing_trade_id INTEGER NOT NULL,
    last_missing_trade_id  INTEGER NOT NULL,
    missing                INTEGER NOT NULL,
    during_reconnect       INTEGER NOT NULL,
    before_time            TEXT    NOT NULL,
    after_time             TEXT    NOT NULL,
    updated_at             TEXT    NOT NULL,
    PRIMARY KEY (product_id, first_missing_trade_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS gaps_by_time ON gaps (after_time);
CREATE INDEX IF NOT EXISTS candles_by_time ON candles (window_start);
"""

# Columns added after a table was first released: (table, column, type).
MIGRATIONS = [
    ("candles", "closed_by_received_at", "TEXT"),
    ("candles", "first_emitted_at", "TEXT"),
]

CandleKey = tuple[str, datetime]  # (product_id, window_start)

CANDLE_COLUMNS = (
    "product_id, window_start, window_end, open, high, low, close, volume, vwap, "
    "trade_count, late_trades_dropped"
)


def iso_utc(t: datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _money(d: Decimal) -> str:
    return format(d, "f")


class SqliteStore:
    def __init__(self, path: str | Path, *, read_only: bool = False) -> None:
        self.path = Path(path)
        if read_only:
            self._conn = sqlite3.connect(
                f"file:{self.path}?mode=ro", uri=True, timeout=30, isolation_level=None
            )
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._migrate()
            self._conn.executescript(SCHEMA)
        self._conn.execute("PRAGMA busy_timeout=30000")

    def _migrate(self) -> None:
        """Add columns missing from a database created by an earlier version. Several
        consumers open the database at once, so check and alter in one write transaction."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            for table, column, sql_type in MIGRATIONS:
                existing = {r[1] for r in self._conn.execute(f"PRAGMA table_info({table})")}
                if existing and column not in existing:
                    self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {sql_type}")
            self._conn.execute("COMMIT")
        except BaseException:
            self._conn.execute("ROLLBACK")
            raise

    def upsert(
        self,
        candles: Iterable[Candle] = (),
        alerts: Iterable[Alert] = (),
        gaps: Iterable[Gap] = (),
        *,
        closed_by: Mapping[CandleKey, datetime] | None = None,
    ) -> None:
        """Write candles, alerts and gaps in one transaction. `closed_by` maps a candle's
        (product_id, window_start) to the received_at of the trade that closed it."""
        now = iso_utc(datetime.now(UTC))
        closed_by = closed_by or {}

        def closed_by_of(c: Candle) -> str | None:
            t = closed_by.get((c.product_id, c.window_start))
            return iso_utc(t) if t is not None else None

        candle_rows = [
            (
                c.product_id,
                iso_utc(c.window_start),
                iso_utc(c.window_end),
                _money(c.open),
                _money(c.high),
                _money(c.low),
                _money(c.close),
                _money(c.volume),
                _money(c.vwap),
                c.trade_count,
                c.late_trades_dropped,
                now,
                closed_by_of(c),
                now,
            )
            for c in candles
        ]
        alert_rows = [
            (
                a.alert_id,
                a.type,
                a.product_id,
                iso_utc(a.event_time),
                json.dumps(a.details, sort_keys=True),
                now,
            )
            for a in alerts
        ]
        gap_rows = [
            (
                g.product_id,
                g.first_missing_trade_id,
                g.last_missing_trade_id,
                g.missing,
                int(g.during_reconnect),
                iso_utc(g.before_time),
                iso_utc(g.after_time),
                now,
            )
            for g in gaps
        ]
        if not candle_rows and not alert_rows and not gap_rows:
            return
        cur = self._conn.cursor()
        cur.execute("BEGIN IMMEDIATE")
        try:
            cur.executemany(
                f"""INSERT INTO candles ({CANDLE_COLUMNS}, updated_at,
                        closed_by_received_at, first_emitted_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (product_id, window_start) DO UPDATE SET
                        window_end = excluded.window_end, open = excluded.open,
                        high = excluded.high, low = excluded.low, close = excluded.close,
                        volume = excluded.volume, vwap = excluded.vwap,
                        trade_count = excluded.trade_count,
                        late_trades_dropped = excluded.late_trades_dropped,
                        updated_at = excluded.updated_at,
                        closed_by_received_at = COALESCE(
                            candles.closed_by_received_at, excluded.closed_by_received_at),
                        first_emitted_at = COALESCE(
                            candles.first_emitted_at, excluded.first_emitted_at)""",
                candle_rows,
            )
            cur.executemany(
                """INSERT INTO alerts (alert_id, type, product_id, event_time, details, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT (alert_id) DO UPDATE SET
                       type = excluded.type, product_id = excluded.product_id,
                       event_time = excluded.event_time, details = excluded.details,
                       updated_at = excluded.updated_at""",
                alert_rows,
            )
            cur.executemany(
                """INSERT INTO gaps (product_id, first_missing_trade_id, last_missing_trade_id,
                       missing, during_reconnect, before_time, after_time, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT (product_id, first_missing_trade_id) DO UPDATE SET
                       last_missing_trade_id = excluded.last_missing_trade_id,
                       missing = excluded.missing,
                       during_reconnect = excluded.during_reconnect,
                       before_time = excluded.before_time, after_time = excluded.after_time,
                       updated_at = excluded.updated_at""",
                gap_rows,
            )
            cur.execute("COMMIT")
        except BaseException:
            cur.execute("ROLLBACK")
            raise

    def candles(self, product_id: str | None = None) -> list[Candle]:
        sql = f"SELECT {CANDLE_COLUMNS} FROM candles"
        params: tuple[str, ...] = ()
        if product_id is not None:
            sql += " WHERE product_id = ?"
            params = (product_id,)
        sql += " ORDER BY product_id, window_start"
        return [
            Candle(
                product_id=row[0],
                window_start=datetime.fromisoformat(row[1]),
                window_end=datetime.fromisoformat(row[2]),
                open=Decimal(row[3]),
                high=Decimal(row[4]),
                low=Decimal(row[5]),
                close=Decimal(row[6]),
                volume=Decimal(row[7]),
                vwap=Decimal(row[8]),
                trade_count=row[9],
                late_trades_dropped=row[10],
            )
            for row in self._conn.execute(sql, params)
        ]

    def alerts(self) -> list[Alert]:
        rows = self._conn.execute(
            "SELECT alert_id, type, product_id, event_time, details FROM alerts "
            "ORDER BY event_time, alert_id"
        )
        return [
            Alert(
                alert_id=r[0],
                type=r[1],
                product_id=r[2],
                event_time=datetime.fromisoformat(r[3]),
                details=json.loads(r[4]),
            )
            for r in rows
        ]

    def gaps(self) -> list[Gap]:
        rows = self._conn.execute(
            "SELECT product_id, first_missing_trade_id, last_missing_trade_id, missing, "
            "during_reconnect, before_time, after_time FROM gaps "
            "ORDER BY product_id, first_missing_trade_id"
        )
        return [
            Gap(
                product_id=r[0],
                first_missing_trade_id=r[1],
                last_missing_trade_id=r[2],
                missing=r[3],
                during_reconnect=bool(r[4]),
                before_time=datetime.fromisoformat(r[5]),
                after_time=datetime.fromisoformat(r[6]),
            )
            for r in rows
        ]

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()
