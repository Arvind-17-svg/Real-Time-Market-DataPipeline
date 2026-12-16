"""The only module that knows the Coinbase Exchange message format (design rule 3).

Maps raw WebSocket messages to exchange-independent types. Verified against the live
feed on 2026-12-16 (see "Verified facts" in context.md):

- `match` and `last_match` carry: trade_id (int), product_id, price and size (strings),
  side (the *maker* side), time (ISO 8601, microseconds, "Z"), plus sequence and order ids.
- `last_match` is sent once per product right after subscribing: the most recent trade
  before we connected. It is treated as a normal trade; duplicates are removed downstream.
- `heartbeat` (once per second per product) carries last_trade_id.
- `sequence` is shared across all message types, so it is NOT contiguous on `matches`.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from market_stream.models import Trade, UtcDatetime

TRADE_TYPES = frozenset({"match", "last_match"})
TRADE_FIELDS = ("trade_id", "product_id", "price", "size", "side", "time")
HEARTBEAT_FIELDS = ("product_id", "last_trade_id", "time")


class Heartbeat(BaseModel):
    """Per-product liveness message; last_trade_id lets us detect dropped trades."""

    model_config = ConfigDict(frozen=True)

    product_id: str = Field(min_length=1)
    last_trade_id: int = Field(ge=0, strict=True)
    event_time: UtcDatetime


class SubscriptionsAck(BaseModel):
    """Exchange confirmation of what we are subscribed to: channel -> product ids."""

    model_config = ConfigDict(frozen=True)

    channels: dict[str, list[str]]


class FeedError(BaseModel):
    """An `error` message sent by the exchange (e.g. a rejected subscription)."""

    model_config = ConfigDict(frozen=True)

    message: str
    reason: str | None = None


class Ignored(BaseModel):
    """A well-formed message of a type we do not use."""

    model_config = ConfigDict(frozen=True)

    msg_type: str


FeedMessage = Trade | Heartbeat | SubscriptionsAck | FeedError | Ignored


class InvalidMessageError(Exception):
    """A message that could not be mapped. Carries what the dead-letter topic needs:
    the raw payload, the reason, and the product id when one could still be read."""

    def __init__(self, reason: str, raw: str | bytes, product_id: str | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.raw = raw
        self.product_id = product_id


def _product_id_of(msg: dict[str, Any]) -> str | None:
    value = msg.get("product_id")
    return value if isinstance(value, str) and value else None


def build_subscribe_message(products: list[str]) -> str:
    return json.dumps(
        {"type": "subscribe", "product_ids": products, "channels": ["matches", "heartbeat"]}
    )


def parse_message(raw: str | bytes, received_at: datetime) -> FeedMessage:
    """Map one raw feed message. Raises InvalidMessageError if it cannot be mapped."""
    try:
        msg = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise InvalidMessageError(f"invalid JSON: {exc}", raw) from exc
    if not isinstance(msg, dict):
        raise InvalidMessageError(f"expected a JSON object, got {type(msg).__name__}", raw)

    msg_type = msg.get("type")
    if not isinstance(msg_type, str):
        raise InvalidMessageError("missing or non-string 'type'", raw, _product_id_of(msg))

    if msg_type in TRADE_TYPES:
        return _parse_trade(msg, raw, received_at)
    if msg_type == "heartbeat":
        return _parse_heartbeat(msg, raw)
    if msg_type == "subscriptions":
        return _parse_subscriptions(msg, raw)
    if msg_type == "error":
        return FeedError(message=str(msg.get("message", "")), reason=msg.get("reason"))
    return Ignored(msg_type=msg_type)


def _require(msg: dict[str, Any], fields: tuple[str, ...], raw: str | bytes) -> None:
    missing = [f for f in fields if f not in msg]
    if missing:
        raise InvalidMessageError(
            f"{msg['type']}: missing field(s) {missing}", raw, _product_id_of(msg)
        )


def _validation_reason(msg_type: str, exc: ValidationError) -> str:
    errors = "; ".join(f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}" for e in exc.errors())
    return f"{msg_type}: {errors}"


def _parse_trade(msg: dict[str, Any], raw: str | bytes, received_at: datetime) -> Trade:
    _require(msg, TRADE_FIELDS, raw)
    try:
        return Trade(
            trade_id=msg["trade_id"],
            product_id=msg["product_id"],
            price=msg["price"],
            size=msg["size"],
            maker_side=msg["side"],
            event_time=msg["time"],
            received_at=received_at,
        )
    except ValidationError as exc:
        raise InvalidMessageError(
            _validation_reason(msg["type"], exc), raw, _product_id_of(msg)
        ) from exc


def _parse_heartbeat(msg: dict[str, Any], raw: str | bytes) -> Heartbeat:
    _require(msg, HEARTBEAT_FIELDS, raw)
    try:
        return Heartbeat(
            product_id=msg["product_id"],
            last_trade_id=msg["last_trade_id"],
            event_time=msg["time"],
        )
    except ValidationError as exc:
        raise InvalidMessageError(
            _validation_reason("heartbeat", exc), raw, _product_id_of(msg)
        ) from exc


def _parse_subscriptions(msg: dict[str, Any], raw: str | bytes) -> SubscriptionsAck:
    channels = msg.get("channels")
    if not isinstance(channels, list):
        raise InvalidMessageError("subscriptions: 'channels' is not a list", raw)
    try:
        return SubscriptionsAck(
            channels={c["name"]: list(c.get("product_ids") or []) for c in channels}
        )
    except (KeyError, TypeError, ValidationError) as exc:
        raise InvalidMessageError(f"subscriptions: malformed channels ({exc})", raw) from exc
