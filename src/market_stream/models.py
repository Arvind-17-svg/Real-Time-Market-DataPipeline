"""Exchange-independent data models shared by every producer and consumer.

Money is always `Decimal`. Floats are rejected on input, and Decimals are serialized to
JSON as plain (non-scientific) strings, e.g. "0.00000003" rather than "3E-8".
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PlainSerializer,
)


def _reject_float(value: Any) -> Any:
    if isinstance(value, float):
        raise ValueError("float is not allowed for money; send a string or Decimal")
    return value


def _decimal_to_plain_str(value: Decimal) -> str:
    return format(value, "f")


def _to_utc(value: datetime) -> datetime:
    return value.astimezone(UTC)


Money = Annotated[
    Decimal,
    BeforeValidator(_reject_float),
    PlainSerializer(_decimal_to_plain_str, return_type=str, when_used="json"),
]
PositiveMoney = Annotated[Money, Field(gt=0)]
UtcDatetime = Annotated[AwareDatetime, AfterValidator(_to_utc)]


class Trade(BaseModel):
    """One executed trade, as produced to the `trades` topic."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    trade_id: int = Field(ge=0, strict=True)
    product_id: str = Field(min_length=1)
    price: PositiveMoney
    size: PositiveMoney
    # Side of the resting (maker) order, exactly as the exchange reports it.
    # On Coinbase, maker_side == "sell" means the taker bought (an up-tick).
    maker_side: Literal["buy", "sell"]
    event_time: UtcDatetime  # exchange timestamp
    received_at: UtcDatetime  # when our adapter received the message
    # Which WebSocket connection delivered it (epoch ms when that connection opened).
    # A trade_id gap whose two sides have different sessions spans a reconnect.
    # 0 = unknown (records produced before this field existed).
    feed_session: int = Field(default=0, ge=0, strict=True)


class Candle(BaseModel):
    """A closed 1-minute OHLCV window (built in M3)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    product_id: str
    window_start: UtcDatetime  # inclusive, minute-aligned
    window_end: UtcDatetime  # exclusive
    open: Money
    high: Money
    low: Money
    close: Money
    volume: Money
    vwap: Money
    trade_count: int = Field(ge=0)
    late_trades_dropped: int = Field(ge=0)


class Gap(BaseModel):
    """Missing trade ids for one product: first..last missing, inclusive (M4)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    product_id: str
    first_missing_trade_id: int = Field(ge=0)
    last_missing_trade_id: int = Field(ge=0)
    missing: int = Field(gt=0)
    during_reconnect: bool
    before_time: UtcDatetime  # event time of the last trade before the gap
    after_time: UtcDatetime  # event time of the first trade after it


class Alert(BaseModel):
    """A spike, gap or late-data alert (built in M3/M4)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    alert_id: str  # deterministic, for idempotent upserts
    type: Literal["price_spike", "trade_gap", "late_trade"]
    product_id: str
    event_time: UtcDatetime
    details: dict[str, Any]
