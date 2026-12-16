from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from market_stream.models import Trade
from market_stream.producers.feed.adapter import (
    FeedError,
    Heartbeat,
    Ignored,
    InvalidMessageError,
    SubscriptionsAck,
    build_subscribe_message,
    parse_message,
)


def test_subscribe_message_format() -> None:
    assert json.loads(build_subscribe_message(["BTC-USD", "ETH-USD"])) == {
        "type": "subscribe",
        "product_ids": ["BTC-USD", "ETH-USD"],
        "channels": ["matches", "heartbeat"],
    }


def test_match_maps_to_trade(coinbase_raw: dict[str, str], received_at: datetime) -> None:
    trade = parse_message(coinbase_raw["match"], received_at)

    assert trade == Trade(
        trade_id=1189477394,
        product_id="BTC-USD",
        price=Decimal("42994.53"),
        size=Decimal("0.00000003"),
        maker_side="buy",
        event_time=datetime(2026, 12, 16, 17, 1, 44, 470288, tzinfo=UTC),
        received_at=received_at,
    )


def test_last_match_is_a_trade(coinbase_raw: dict[str, str], received_at: datetime) -> None:
    trade = parse_message(coinbase_raw["last_match"], received_at)
    assert isinstance(trade, Trade)
    assert trade.trade_id == 1189477393


def test_bytes_payload_accepted(coinbase_raw: dict[str, str], received_at: datetime) -> None:
    assert isinstance(parse_message(coinbase_raw["match"].encode(), received_at), Trade)


def test_heartbeat(coinbase_raw: dict[str, str], received_at: datetime) -> None:
    assert parse_message(coinbase_raw["heartbeat"], received_at) == Heartbeat(
        product_id="ETH-USD",
        last_trade_id=863961418,
        event_time=datetime(2026, 12, 16, 17, 1, 45, tzinfo=UTC),
    )


def test_subscriptions_ack(coinbase_raw: dict[str, str], received_at: datetime) -> None:
    ack = parse_message(coinbase_raw["subscriptions"], received_at)
    assert isinstance(ack, SubscriptionsAck)
    assert ack.channels["matches"] == ["BTC-USD", "ETH-USD", "SOL-USD"]
    assert set(ack.channels) == {"matches", "heartbeat"}


def test_exchange_error(received_at: datetime) -> None:
    raw = json.dumps({"type": "error", "message": "Failed to subscribe", "reason": "bad id"})
    assert parse_message(raw, received_at) == FeedError(
        message="Failed to subscribe", reason="bad id"
    )


def test_unknown_type_is_ignored(received_at: datetime) -> None:
    assert parse_message('{"type": "ticker"}', received_at) == Ignored(msg_type="ticker")


def _mutated_match(coinbase_raw: dict[str, str], **changes: object) -> str:
    msg = json.loads(coinbase_raw["match"])
    for key, value in changes.items():
        if value is _DROP:
            del msg[key]
        else:
            msg[key] = value
    return json.dumps(msg)


_DROP = object()


@pytest.mark.parametrize(
    ("changes", "reason_fragment"),
    [
        ({"price": _DROP}, "missing field(s) ['price']"),
        ({"price": "abc"}, "price"),
        ({"price": 42994.53}, "float is not allowed"),
        ({"price": "-1"}, "price"),
        ({"size": "0"}, "size"),
        ({"side": "long"}, "maker_side"),
        ({"time": "not-a-time"}, "event_time"),
        ({"time": "2026-12-16T17:01:44"}, "event_time"),  # no timezone
        ({"trade_id": "1189477394"}, "trade_id"),  # must be an int
        ({"trade_id": True}, "trade_id"),  # bool is not an int here
        ({"price": None}, "price"),
        ({"price": "NaN"}, "price"),
        ({"price": "Infinity"}, "price"),
        ({"price": ""}, "price"),
        ({"product_id": ""}, "product_id"),
        ({"side": "BUY"}, "maker_side"),  # case matters
    ],
)
def test_malformed_trades_raise(
    coinbase_raw: dict[str, str],
    received_at: datetime,
    changes: dict[str, object],
    reason_fragment: str,
) -> None:
    raw = _mutated_match(coinbase_raw, **changes)
    with pytest.raises(InvalidMessageError) as info:
        parse_message(raw, received_at)
    assert reason_fragment in info.value.reason
    assert info.value.raw == raw


def test_invalid_trade_keeps_product_id_for_dlq_key(
    coinbase_raw: dict[str, str], received_at: datetime
) -> None:
    with pytest.raises(InvalidMessageError) as info:
        parse_message(_mutated_match(coinbase_raw, price="abc"), received_at)
    assert info.value.product_id == "BTC-USD"


@pytest.mark.parametrize("product_id", ["", 42, None])
def test_unusable_product_id_gives_no_key(
    coinbase_raw: dict[str, str], received_at: datetime, product_id: object
) -> None:
    with pytest.raises(InvalidMessageError) as info:
        parse_message(_mutated_match(coinbase_raw, product_id=product_id), received_at)
    assert info.value.product_id is None


@pytest.mark.parametrize(
    "raw", ["not json", "", "[1, 2]", "null", '{"no_type": 1}', '{"type": 5}', b"\xff\xfe"]
)
def test_unparseable_messages_raise(raw: str | bytes, received_at: datetime) -> None:
    with pytest.raises(InvalidMessageError):
        parse_message(raw, received_at)
