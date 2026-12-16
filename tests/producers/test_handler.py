"""The feed handler routes every message correctly: valid trades to `trades` only,
everything invalid to `trades.dlq` only, with the right key and headers."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

from market_stream.models import Trade
from market_stream.producers.feed.handler import DLQ_STAGE, FeedHandler

TRADES, DLQ = "trades", "trades.dlq"


def _run(fake_producer: Any, lines: list[dict[str, Any]]) -> FeedHandler:
    handler = FeedHandler(fake_producer, trades_topic=TRADES, dlq_topic=DLQ)
    for line in lines:
        handler.handle(line["raw"], datetime.fromisoformat(line["received_at"]))
    return handler


def test_only_valid_trades_reach_trades(
    fake_producer: Any, malformed_lines: list[dict[str, Any]]
) -> None:
    _run(fake_producer, malformed_lines)

    produced = [Trade.model_validate_json(r.value) for r in fake_producer.on(TRADES)]
    expected = [json.loads(line["raw"]) for line in malformed_lines if line["expect"] == "trade"]
    assert [t.trade_id for t in produced] == [m["trade_id"] for m in expected]
    assert [r.key for r in fake_producer.on(TRADES)] == [m["product_id"].encode() for m in expected]
    assert all(r.headers is None for r in fake_producer.on(TRADES))
    # Kafka record time is the trade's received_at (used by time-based recovery seeks).
    assert [r.timestamp_ms for r in fake_producer.on(TRADES)] == [
        int(t.received_at.timestamp() * 1000) for t in produced
    ]


def test_every_invalid_message_is_dead_lettered(
    fake_producer: Any, malformed_lines: list[dict[str, Any]]
) -> None:
    handler = _run(fake_producer, malformed_lines)

    expected = [line for line in malformed_lines if line["expect"] == "dlq"]
    dead = fake_producer.on(DLQ)
    assert len(dead) == len(expected) == handler.counts["dlq"]

    for record, line in zip(dead, expected, strict=True):
        assert record.value == line["raw"].encode()  # byte-for-byte original
        assert record.key == (line["expect_key"].encode() if line["expect_key"] else None)
        assert [name for name, _ in record.headers] == ["error", "stage", "received_at"]
        assert line["expect_error"] in record.header("error")
        assert record.header("stage") == DLQ_STAGE
        assert datetime.fromisoformat(record.header("received_at")) == datetime.fromisoformat(
            line["received_at"]
        )


def test_nothing_else_is_produced(
    fake_producer: Any, malformed_lines: list[dict[str, Any]]
) -> None:
    _run(fake_producer, malformed_lines)
    assert {r.topic for r in fake_producer.records} == {TRADES, DLQ}
    expected_total = sum(line["expect"] in ("trade", "dlq") for line in malformed_lines)
    assert len(fake_producer.records) == expected_total


def test_handle_returns_none_for_dead_letters(fake_producer: Any, received_at: datetime) -> None:
    handler = FeedHandler(fake_producer, trades_topic=TRADES, dlq_topic=DLQ)
    assert handler.handle("not json", received_at) is None
    assert handler.counts["dlq"] == 1


def test_trades_are_stamped_with_the_feed_session(
    fake_producer: Any, coinbase_raw: dict[str, str], received_at: datetime
) -> None:
    handler = FeedHandler(fake_producer, trades_topic=TRADES, dlq_topic=DLQ)
    handler.handle(coinbase_raw["match"], received_at, session=1797440000123)
    handler.handle(coinbase_raw["last_match"], received_at)  # unknown session
    sessions = [Trade.model_validate_json(r.value).feed_session for r in fake_producer.on(TRADES)]
    assert sessions == [1797440000123, 0]
