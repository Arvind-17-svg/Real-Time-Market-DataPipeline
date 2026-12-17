"""All runtime settings, read from environment variables (and an optional .env file).

This is the only module allowed to hold URLs, hostnames or tunables.
"""

from __future__ import annotations

from decimal import Decimal
from functools import lru_cache
from typing import Annotated, Literal

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # --- Kafka ---
    kafka_bootstrap_servers: str = "localhost:9092"
    topic_trades: str = "trades"
    topic_trades_dlq: str = "trades.dlq"
    topic_candles: str = "candles-1m"
    topic_alerts: str = "alerts"

    # --- Feed ---
    # NoDecode: read PRODUCTS as a plain comma-separated string, not JSON.
    products: Annotated[list[str], NoDecode] = ["BTC-USD", "ETH-USD", "SOL-USD"]
    feed_ws_url: str = "wss://ws-feed.exchange.coinbase.com"
    feed_open_timeout_s: float = Field(default=10.0, gt=0)
    feed_backoff_initial_s: float = Field(default=1.0, gt=0)
    feed_backoff_max_s: float = Field(default=30.0, gt=0)
    feed_debug_disconnect_s: float = Field(default=0.0, ge=0)  # 0 disables
    feed_stats_interval_s: float = Field(default=30.0, gt=0)

    # --- Producer ---
    producer_linger_ms: int = Field(default=20, ge=0)
    producer_flush_timeout_s: float = Field(default=30.0, gt=0)

    # --- Consumers (shared) ---
    # Where a brand-new consumer group starts: "latest" rebuilds from
    # now - (window + lateness + margin); "earliest" processes the whole topic.
    consumer_start: Literal["latest", "earliest"] = "latest"
    consumer_batch_size: int = Field(default=500, gt=0)
    consumer_poll_timeout_s: float = Field(default=1.0, gt=0)
    consumer_stats_interval_s: float = Field(default=30.0, gt=0)
    # How long the broker waits for a silent (e.g. crashed) member before reassigning its
    # partitions. Dominates recovery time after a hard kill. Broker minimum: 6000.
    consumer_session_timeout_ms: int = Field(default=45000, ge=6000)
    # Extra replay before the earliest unfinished window on restart, covering clock skew
    # between exchange event time and Kafka record time, and out-of-order delivery.
    recovery_margin_s: float = Field(default=30.0, ge=0)
    # Cap on how far back a restart replays, if one product has been idle for very long.
    recovery_max_lookback_s: float = Field(default=3600.0, gt=0)

    # Testing only: a consumer hard-exits (no commit, no flush) after N records. 0 disables.
    debug_crash_after: int = Field(default=0, ge=0)

    # --- Candle builder ---
    candles_group_id: str = "candle-builder"
    allowed_lateness_s: float = Field(default=5.0, ge=0)

    # --- Spike detector ---
    spikes_group_id: str = "spike-detector"
    spike_threshold_pct: Decimal = Field(default=Decimal("0.5"), gt=0)  # percent
    spike_window_s: float = Field(default=60.0, gt=0)
    # At most one spike alert per product per block of this many seconds (event time).
    spike_cooldown_s: float = Field(default=120.0, gt=0)

    # --- Gap detector ---
    gaps_group_id: str = "gap-detector"

    # --- Raw sink ---
    raw_sink_group_id: str = "raw-sink"
    raw_sink_dir: str = "data/raw"
    raw_sink_batch_size: int = Field(default=5000, gt=0)
    # A batch also closes when record time crosses a boundary of this many seconds,
    # or after this long with no new records (wall clock) on its partition.
    raw_sink_flush_s: float = Field(default=60.0, gt=0)
    raw_sink_idle_flush_s: float = Field(default=60.0, gt=0)
    # The sink is an archive: a new group starts from the beginning of the topic.
    raw_sink_start: Literal["latest", "earliest"] = "earliest"

    # --- Storage ---
    sqlite_path: str = "data/market.db"

    # --- Dashboard and monitoring ---
    dashboard_refresh_s: float = Field(default=5.0, ge=1)
    dashboard_default_hours: int = Field(default=6, ge=1, le=48)
    monitor_timeout_s: float = Field(default=5.0, gt=0)  # admin calls for lag and DLQ size

    # --- Logging ---
    log_level: str = "INFO"

    @field_validator("products", mode="before")
    @classmethod
    def _split_products(cls, value: object) -> object:
        if isinstance(value, str):
            value = [p.strip() for p in value.split(",")]
        if isinstance(value, list):
            value = [p for p in value if p]
            if not value:
                raise ValueError("PRODUCTS must list at least one product id")
        return value

    @model_validator(mode="after")
    def _check_backoff(self) -> Settings:
        if self.feed_backoff_initial_s > self.feed_backoff_max_s:
            raise ValueError("FEED_BACKOFF_INITIAL_S must not exceed FEED_BACKOFF_MAX_S")
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
