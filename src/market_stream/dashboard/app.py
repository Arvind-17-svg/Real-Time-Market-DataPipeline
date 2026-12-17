"""Streamlit dashboard: candles, trades per minute, alerts, gaps, DLQ, consumer lag, latency.

    streamlit run src/market_stream/dashboard/app.py

Read-only: SQLite is opened with mode=ro, Kafka is read through the admin API (no
consumer group is joined), and Parquet through DuckDB. The live panels refresh every
DASHBOARD_REFRESH_S seconds. All queries live in dashboard/queries.py.
"""

from __future__ import annotations

import json
from datetime import timedelta

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from confluent_kafka import KafkaException
from plotly.subplots import make_subplots

from market_stream.common.kafka import build_admin
from market_stream.config import Settings, get_settings
from market_stream.dashboard import queries
from market_stream.monitoring.lag import LagMonitor, consumer_groups, summarize

LATENCY_WINDOW = timedelta(minutes=5)


@st.cache_resource
def _monitor() -> LagMonitor:
    """One admin client for the dashboard's lifetime (settings are read once)."""
    settings = get_settings()
    return LagMonitor(build_admin(settings), timeout_s=settings.monitor_timeout_s)


def _fmt_age(age: timedelta | None) -> str:
    if age is None:
        return "no data yet"
    seconds = int(age.total_seconds())
    if seconds < 120:
        return f"{seconds} s ago"
    if seconds < 7200:
        return f"{seconds // 60} min ago"
    return f"{seconds // 3600} h ago"


def _fmt_ms(value: float | None) -> str:
    return "n/a" if value is None else f"{value:,.0f} ms"


def _candle_figure(df: pd.DataFrame, product: str) -> go.Figure:
    fig = make_subplots(
        rows=2, cols=1, shared_xaxes=True, row_heights=[0.75, 0.25], vertical_spacing=0.03
    )
    fig.add_trace(
        go.Candlestick(
            x=df["window_start"],
            open=df["open"],
            high=df["high"],
            low=df["low"],
            close=df["close"],
            name=product,
        ),
        row=1,
        col=1,
    )
    fig.add_trace(
        go.Scatter(x=df["window_start"], y=df["vwap"], name="VWAP", line={"width": 1}),
        row=1,
        col=1,
    )
    fig.add_trace(go.Bar(x=df["window_start"], y=df["volume"], name="Volume"), row=2, col=1)
    fig.update_layout(
        height=520,
        margin={"l": 10, "r": 10, "t": 10, "b": 10},
        xaxis_rangeslider_visible=False,
        legend={"orientation": "h", "y": 1.02, "x": 0},
    )
    fig.update_yaxes(title_text="Price", row=1, col=1)
    fig.update_yaxes(title_text="Volume", row=2, col=1)
    return fig


def _trades_figure(df: pd.DataFrame) -> go.Figure:
    fig = go.Figure()
    for product, rows in df.groupby("product_id"):
        fig.add_trace(go.Scatter(x=rows["window_start"], y=rows["trade_count"], name=product))
    total = df.groupby("window_start", as_index=False)["trade_count"].sum()
    fig.add_trace(
        go.Scatter(
            x=total["window_start"], y=total["trade_count"], name="Total", line={"dash": "dot"}
        )
    )
    fig.update_layout(
        height=260,
        margin={"l": 10, "r": 10, "t": 10, "b": 10},
        yaxis_title="Trades / min",
        legend={"orientation": "h", "y": 1.1, "x": 0},
    )
    return fig


def _kafka_panels(settings: Settings) -> None:
    monitor = _monitor()
    try:
        dlq = monitor.message_count(settings.topic_trades_dlq)
        rows = monitor.consumer_lag(consumer_groups(settings).values(), settings.topic_trades)
    except (KafkaException, RuntimeError) as exc:
        st.warning(f"Kafka unavailable: {exc}")
        return
    st.metric("Dead-letter messages", f"{dlq:,}", help=f"Records in {settings.topic_trades_dlq}")
    summary = pd.DataFrame(
        [
            {
                "group": g.group,
                "lag (records)": g.total_lag,
                "partitions": g.partitions,
                "not yet committed": g.uncommitted_partitions,
            }
            for g in summarize(rows)
        ]
    )
    st.dataframe(summary, hide_index=True, width="stretch")
    with st.expander("Lag per partition"):
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "group": r.group,
                        "partition": r.partition,
                        "committed": r.committed,
                        "end offset": r.high,
                        "lag": r.lag,
                    }
                    for r in rows
                ]
            ),
            hide_index=True,
            width="stretch",
        )


def main() -> None:
    settings = get_settings()
    st.set_page_config(page_title="Market data pipeline", layout="wide")
    st.title("Real-time market data pipeline")

    conn = queries.connect_read_only(settings.sqlite_path)
    if conn is None:
        st.info(f"No data yet: {settings.sqlite_path} does not exist. Start a consumer first.")
        return
    product_list = queries.products(conn) or settings.products
    conn.close()

    with st.sidebar:
        product = st.selectbox("Product", product_list)
        hours = st.slider("Hours of candles", 1, 48, settings.dashboard_default_hours)
        st.caption("Time windows count back from the newest data, so replayed recordings show too.")

    @st.fragment(run_every=timedelta(seconds=settings.dashboard_refresh_s))
    def live() -> None:
        conn = queries.connect_read_only(settings.sqlite_path)
        assert conn is not None
        try:
            newest = queries.latest_candle_end(conn)
            if newest is None:
                st.info("No closed candles yet.")
                return
            since = newest - timedelta(hours=hours)
            candles = queries.candles(conn, product, since)
            tpm = queries.trades_per_minute(conn, newest - timedelta(hours=min(hours, 3)))
            alerts = queries.latest_alerts(conn)
            gaps = queries.gaps_since(conn, newest - timedelta(hours=24))
            emission = queries.candle_emission_latency(conn, newest - timedelta(hours=1))
        finally:
            conn.close()
        files = queries.recent_parquet_files(
            settings.raw_sink_dir,
            LATENCY_WINDOW + timedelta(seconds=2 * settings.raw_sink_flush_s),
        )
        feed = queries.feed_latency(files, LATENCY_WINDOW)

        last_minute = tpm[tpm["window_start"] == tpm["window_start"].max()]
        cols = st.columns(5)
        cols[0].metric("Newest candle closed", _fmt_age(queries.freshness(newest)))
        cols[1].metric("Trades, last closed minute", f"{int(last_minute['trade_count'].sum()):,}")
        cols[2].metric(
            "Exchange → received p50 / p95",
            f"{_fmt_ms(feed.p50_ms if feed else None)} / {_fmt_ms(feed.p95_ms if feed else None)}",
            help="received_at - event_time over the last 5 min of archived trades. Includes "
            "the offset between our clock and the exchange's, so it can be negative.",
        )
        cols[3].metric(
            "Candle emission p50 / p95",
            f"{_fmt_ms(emission.p50_ms if emission else None)} / "
            f"{_fmt_ms(emission.p95_ms if emission else None)}",
            help="From receiving the trade that closed a window to the candle being written "
            "(local clock only), over the last hour.",
        )
        cols[4].metric("Gaps, last 24 h", f"{len(gaps)}")

        left, right = st.columns([3, 2])
        with left:
            st.subheader(f"{product} · 1-minute candles")
            if candles.empty:
                st.info("No candles for this product in the selected range.")
            else:
                st.plotly_chart(_candle_figure(candles, product), width="stretch")
            st.subheader("Trades per minute")
            st.plotly_chart(_trades_figure(tpm), width="stretch")
        with right:
            st.subheader("Consumer lag and dead letters")
            _kafka_panels(settings)
            st.subheader("Latest alerts")
            alerts["details"] = alerts["details"].map(
                lambda d: ", ".join(f"{k}={v}" for k, v in json.loads(d).items())
            )
            st.dataframe(alerts, hide_index=True, width="stretch")
            st.subheader("Gaps, last 24 h")
            st.dataframe(gaps, hide_index=True, width="stretch")

    live()


main()
