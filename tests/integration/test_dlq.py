"""M2 "done when", against a real broker: replaying the malformed fixture through the
feed producer puts every invalid message in the dead-letter topic with correct headers,
and nothing invalid reaches the trades topic.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import pytest

from market_stream.models import Trade
from market_stream.producers.feed.handler import DLQ_STAGE

pytestmark = pytest.mark.integration


def test_malformed_messages_land_in_dlq_and_never_in_trades(
    make_topic: Any, kafka: Any, malformed_lines: list[dict[str, Any]]
) -> None:
    trades_topic, dlq_topic = make_topic("trades", 3), make_topic("trades.dlq", 1)
    kafka.replay_into(
        kafka.fixtures / "malformed_messages.jsonl", trades_topic=trades_topic, dlq_topic=dlq_topic
    )

    expected_dlq = [line for line in malformed_lines if line["expect"] == "dlq"]
    expected_trades = [
        json.loads(line["raw"]) for line in malformed_lines if line["expect"] == "trade"
    ]

    # --- trades: exactly the valid trades, nothing else ---
    trades = kafka.read_all(trades_topic)
    parsed = [Trade.model_validate_json(m.value()) for m in trades]
    assert sorted(t.trade_id for t in parsed) == sorted(m["trade_id"] for m in expected_trades)
    assert all(m.key() == Trade.model_validate_json(m.value()).product_id.encode() for m in trades)

    # --- DLQ: every invalid message, byte for byte, with the three headers ---
    dead = kafka.read_all(dlq_topic)  # one partition: order is preserved
    assert len(dead) == len(expected_dlq)
    for msg, line in zip(dead, expected_dlq, strict=True):
        assert msg.value() == line["raw"].encode()
        assert msg.key() == (line["expect_key"].encode() if line["expect_key"] else None)
        headers = msg.headers() or []
        assert [name for name, _ in headers] == ["error", "stage", "received_at"]
        values = {name: value.decode() for name, value in headers}
        assert line["expect_error"] in values["error"]
        assert values["stage"] == DLQ_STAGE
        assert datetime.fromisoformat(values["received_at"]) == datetime.fromisoformat(
            line["received_at"]
        )
