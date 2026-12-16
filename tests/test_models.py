from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

from market_stream.models import Trade


def _trade(**overrides: object) -> Trade:
    fields: dict[str, object] = {
        "trade_id": 1,
        "product_id": "BTC-USD",
        "price": "42994.53",
        "size": "0.00000003",
        "maker_side": "sell",
        "event_time": "2026-12-16T17:01:44.470288Z",
        "received_at": datetime(2026, 12, 16, 17, 1, 44, 600_000, tzinfo=UTC),
    }
    fields.update(overrides)
    return Trade.model_validate(fields)


def test_decimals_serialize_as_plain_strings() -> None:
    payload = json.loads(_trade().model_dump_json())
    assert payload["price"] == "42994.53"
    assert payload["size"] == "0.00000003"  # not "3E-8"


def test_json_round_trip_is_exact() -> None:
    trade = _trade()
    assert Trade.model_validate_json(trade.model_dump_json()) == trade
    assert isinstance(trade.price, Decimal)


def test_timestamps_normalized_to_utc() -> None:
    plus_two = timezone(timedelta(hours=2))
    trade = _trade(event_time=datetime(2026, 12, 16, 19, 0, tzinfo=plus_two))
    assert trade.event_time == datetime(2026, 12, 16, 17, 0, tzinfo=UTC)
    assert trade.event_time.tzinfo == UTC
