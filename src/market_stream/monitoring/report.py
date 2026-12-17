"""Measured results for the README, computed from durable data only (no logs).

    python -m market_stream.monitoring.report [--since ISO] [--until ISO] [--json]

Sources: the raw Parquet archive (every trade record as it was in Kafka, duplicates
included, read with DuckDB) and SQLite (candles, gaps). `--since`/`--until` bound the run
being reported, by `received_at` for trades, `window_start` for candles and `after_time`
for gaps.

- Trades per minute: distinct (product, trade_id) / minutes between first and last trade.
- Exchange -> received_at: received_at - event_time. One-way, so it includes the offset
  between our clock and the exchange's; p95 - p50 (jitter) is offset-free.
- received_at -> candle: candles.first_emitted_at - closed_by_received_at (local clock).
- Reconnects: distinct non-zero feed_session values - 1.
- Duplicates: archived trade records - distinct (product, trade_id).
- Late trades: sum(late_trades_dropped) / (sum(trade_count) + sum(late_trades_dropped)).
"""

from __future__ import annotations

import argparse
import json
import logging
import sqlite3
import sys
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from market_stream.common.log_setup import setup_logging
from market_stream.config import get_settings
from market_stream.storage.sqlite_store import iso_utc

log = logging.getLogger("market_stream.monitoring.report")

FAR_PAST = datetime(1970, 1, 1, tzinfo=UTC)
FAR_FUTURE = datetime(9999, 1, 1, tzinfo=UTC)

TRADES_SQL = """
SELECT product_id, count(*) AS records,
       count(DISTINCT trade_id) AS trades,
       min(received_at) AS first, max(received_at) AS last
FROM read_parquet($glob, hive_partitioning = false)
WHERE received_at >= $since AND received_at < $until
GROUP BY product_id ORDER BY product_id
"""

FEED_LATENCY_SQL = """
SELECT count(*),
       quantile_cont(ms, 0.5), quantile_cont(ms, 0.95), min(ms),
       avg(CASE WHEN ms < 0 THEN 1 ELSE 0 END)
FROM (
    SELECT (epoch_us(received_at) - epoch_us(event_time)) / 1000.0 AS ms
    FROM read_parquet($glob, hive_partitioning = false)
    WHERE received_at >= $since AND received_at < $until
)
"""

SESSIONS_SQL = """
SELECT count(DISTINCT feed_session)
FROM read_parquet($glob, hive_partitioning = false)
WHERE received_at >= $since AND received_at < $until AND feed_session <> 0
"""


@dataclass
class ProductCounts:
    product_id: str
    trades: int
    records: int
    per_minute: float


@dataclass
class Report:
    since: str | None = None
    until: str | None = None
    first_trade: str | None = None
    last_trade: str | None = None
    duration_min: float = 0.0
    products: list[ProductCounts] = field(default_factory=list)
    trades: int = 0
    trades_per_minute: float = 0.0
    duplicates: int = 0
    feed_latency_ms: dict[str, float] | None = None
    candle_latency_ms: dict[str, float] | None = None
    candles: int = 0
    late_trades: int = 0
    late_pct: float | None = None
    reconnects: int | None = None
    gaps: int = 0
    missing_trades: int = 0
    gaps_during_reconnect: int = 0


def _quantiles(values: list[float]) -> dict[str, float] | None:
    if not values:
        return None
    values = sorted(values)

    def q(p: float) -> float:  # linear interpolation, like quantile_cont
        pos = p * (len(values) - 1)
        lo = int(pos)
        hi = min(lo + 1, len(values) - 1)
        return values[lo] + (values[hi] - values[lo]) * (pos - lo)

    return {"count": len(values), "p50": q(0.5), "p95": q(0.95), "max": values[-1]}


def archive_section(report: Report, raw_dir: Path, since: datetime, until: datetime) -> None:
    files = list(raw_dir.glob("date=*/product=*/*.parquet")) if raw_dir.exists() else []
    if not files:
        log.warning("no Parquet files under %s: trade counts and feed latency skipped", raw_dir)
        return
    params = {"glob": [str(f) for f in files], "since": since, "until": until}
    with duckdb.connect() as con:
        rows = con.execute(TRADES_SQL, params).fetchall()
        if not rows:
            return
        first = min(r[3] for r in rows).astimezone(UTC)
        last = max(r[4] for r in rows).astimezone(UTC)
        minutes = max((last - first).total_seconds() / 60, 1 / 60)
        report.first_trade, report.last_trade = first.isoformat(), last.isoformat()
        report.duration_min = round(minutes, 2)
        report.products = [ProductCounts(r[0], r[2], r[1], round(r[2] / minutes, 1)) for r in rows]
        report.trades = sum(p.trades for p in report.products)
        report.duplicates = sum(p.records - p.trades for p in report.products)
        report.trades_per_minute = round(report.trades / minutes, 1)

        n, p50, p95, low, negative = con.execute(FEED_LATENCY_SQL, params).fetchone()
        report.feed_latency_ms = {
            "count": n,
            "p50": round(p50, 1),
            "p95": round(p95, 1),
            "min": round(low, 1),
            "jitter_p95_minus_p50": round(p95 - p50, 1),
            "negative_share": round(negative, 4),
        }
        [(sessions,)] = con.execute(SESSIONS_SQL, params).fetchall()
        report.reconnects = max(sessions - 1, 0) if sessions else None


def sqlite_section(report: Report, db: Path, since: datetime, until: datetime) -> None:
    if not db.exists():
        log.warning("no database at %s: candle and gap figures skipped", db)
        return
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        bounds = (iso_utc(since), iso_utc(until))
        count, trades, late = conn.execute(
            "SELECT count(*), coalesce(sum(trade_count), 0), coalesce(sum(late_trades_dropped), 0)"
            " FROM candles WHERE window_start >= ? AND window_start < ?",
            bounds,
        ).fetchone()
        report.candles, report.late_trades = count, late
        report.late_pct = round(100 * late / (trades + late), 4) if trades + late else None

        latencies = [
            (datetime.fromisoformat(e) - datetime.fromisoformat(c)).total_seconds() * 1000
            for c, e in conn.execute(
                "SELECT closed_by_received_at, first_emitted_at FROM candles "
                "WHERE closed_by_received_at IS NOT NULL AND window_start >= ? "
                "AND window_start < ?",
                bounds,
            )
        ]
        q = _quantiles(latencies)
        report.candle_latency_ms = {k: round(v, 1) for k, v in q.items()} if q else None

        gaps, missing, reconnect = conn.execute(
            "SELECT count(*), coalesce(sum(missing), 0), coalesce(sum(during_reconnect), 0) "
            "FROM gaps WHERE after_time >= ? AND after_time < ?",
            bounds,
        ).fetchone()
        report.gaps, report.missing_trades, report.gaps_during_reconnect = gaps, missing, reconnect
    finally:
        conn.close()


def build_report(
    raw_dir: Path, db: Path, since: datetime | None = None, until: datetime | None = None
) -> Report:
    report = Report(
        since=since.isoformat() if since else None, until=until.isoformat() if until else None
    )
    lo, hi = since or FAR_PAST, until or FAR_FUTURE
    archive_section(report, raw_dir, lo, hi)
    sqlite_section(report, db, lo, hi)
    return report


def to_markdown(r: Report) -> str:
    def ms(d: dict[str, float] | None, key: str) -> str:
        return "n/a" if not d else f"{d[key]:,.0f} ms"

    lines = [
        f"Run: {r.first_trade or 'n/a'} to {r.last_trade or 'n/a'} ({r.duration_min:,.1f} min)",
        "",
        "| Measure | Value |",
        "|---|---|",
        f"| Trades processed | {r.trades:,} ({r.trades_per_minute:,.1f} per minute) |",
    ]
    lines += [
        f"| · {p.product_id} | {p.trades:,} ({p.per_minute:,.1f} per minute) |" for p in r.products
    ]
    f = r.feed_latency_ms
    lines += [
        f"| Exchange time → received_at, p50 / p95 | {ms(f, 'p50')} / {ms(f, 'p95')} |",
        f"| · jitter (p95 - p50), offset-free | {ms(f, 'jitter_p95_minus_p50')} |",
        "| · trades with received_at before event_time | "
        + ("n/a" if not f else f"{100 * f['negative_share']:.1f} %")
        + " |",
        f"| received_at → candle written, p50 / p95 | {ms(r.candle_latency_ms, 'p50')} / "
        f"{ms(r.candle_latency_ms, 'p95')} |",
        f"| Candles | {r.candles:,} |",
        f"| Late trades dropped | {r.late_trades:,}"
        + ("" if r.late_pct is None else f" ({r.late_pct:.3f} % of trades)")
        + " |",
        f"| Duplicate trade records removed | {r.duplicates:,} |",
        f"| Reconnects | {'n/a' if r.reconnects is None else r.reconnects} |",
        f"| Gaps detected | {r.gaps} ({r.missing_trades:,} trades missing; "
        f"{r.gaps_during_reconnect} during reconnects) |",
    ]
    return "\n".join(lines)


def _parse_time(value: str) -> datetime:
    t = datetime.fromisoformat(value)
    return t if t.tzinfo else t.replace(tzinfo=UTC)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Print measured results from a real run.")
    parser.add_argument("--since", type=_parse_time, help="start of the run (UTC ISO 8601)")
    parser.add_argument("--until", type=_parse_time, help="end of the run (UTC ISO 8601)")
    parser.add_argument("--json", action="store_true", help="print JSON instead of Markdown")
    args = parser.parse_args(argv)
    settings = get_settings()
    setup_logging(settings.log_level)
    report = build_report(
        Path(settings.raw_sink_dir), Path(settings.sqlite_path), args.since, args.until
    )
    output = json.dumps(asdict(report), indent=2) if args.json else to_markdown(report)
    sys.stdout.write(output + "\n")


if __name__ == "__main__":
    main()
