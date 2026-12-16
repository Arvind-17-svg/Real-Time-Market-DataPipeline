"""All runtime settings, read from environment variables (and an optional .env file).

This is the only module allowed to hold URLs, hostnames or tunables.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Annotated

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
