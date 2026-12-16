"""M2 "done when", against a real broker: replaying the malformed fixture through the
feed producer puts every invalid message in the dead-letter topic with correct headers,
and nothing invalid reaches the trades topic.

Uses throwaway topics (created and deleted here), so the real `trades` topic is untouched.
Skipped when no broker is reachable at KAFKA_BOOTSTRAP_SERVERS (default localhost:9092).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import uuid
from collections.abc import Iterator
from datetime import datetime
from typing import Any

import pytest
from confluent_kafka import Consumer, KafkaException, Message, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from market_stream.config import Settings
from market_stream.models import Trade
from market_stream.producers.feed.handler import DLQ_STAGE
from market_stream.producers.feed.main import run

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
MALFORMED_FIXTURE = os.path.join(
    os.path.dirname(__file__), "..", "fixtures", "malformed_messages.jsonl"
)


@pytest.fixture(scope="module")
def admin() -> AdminClient:
    client = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        client.list_topics(timeout=5)
    except KafkaException:
        pytest.skip(f"no Kafka broker reachable at {BOOTSTRAP}")
    return client


@pytest.fixture
def temp_topics(admin: AdminClient) -> Iterator[tuple[str, str]]:
    suffix = uuid.uuid4().hex[:8]
    trades, dlq = f"it-trades-{suffix}", f"it-trades.dlq-{suffix}"
    futures = admin.create_topics(
        [
            NewTopic(trades, num_partitions=3, replication_factor=1),
            NewTopic(dlq, num_partitions=1, replication_factor=1),
        ],
        operation_timeout=30,
    )
    for future in futures.values():
        future.result()
    try:
        yield trades, dlq
    finally:
        for future in admin.delete_topics([trades, dlq], operation_timeout=30).values():
            future.result()


def _read_all(topic: str, partitions: int) -> list[Message]:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"it-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
        }
    )
    try:
        ends = {
            p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
            for p in range(partitions)
        }
        consumer.assign([TopicPartition(topic, p, 0) for p in range(partitions) if ends[p] > 0])
        remaining = sum(ends.values())
        messages: list[Message] = []
        while remaining > 0:
            batch = consumer.consume(remaining, timeout=10)
            assert batch, f"timed out reading {topic}: {remaining} message(s) missing"
            for msg in batch:
                assert msg.error() is None, msg.error()
                messages.append(msg)
                remaining -= 1
        return messages
    finally:
        consumer.close()


def test_malformed_messages_land_in_dlq_and_never_in_trades(
    temp_topics: tuple[str, str], malformed_lines: list[dict[str, Any]]
) -> None:
    trades_topic, dlq_topic = temp_topics
    settings = Settings(
        _env_file=None,
        kafka_bootstrap_servers=BOOTSTRAP,
        topic_trades=trades_topic,
        topic_trades_dlq=dlq_topic,
    )
    args = argparse.Namespace(replay=MALFORMED_FIXTURE, speed=0.0, record=None, duration_s=None)
    asyncio.run(run(args, settings))  # flushes the producer before returning

    expected_dlq = [line for line in malformed_lines if line["expect"] == "dlq"]
    expected_trades = [
        json.loads(line["raw"]) for line in malformed_lines if line["expect"] == "trade"
    ]

    # --- trades: exactly the valid trades, nothing else ---
    trades = _read_all(trades_topic, partitions=3)
    parsed = [Trade.model_validate_json(m.value()) for m in trades]
    assert sorted(t.trade_id for t in parsed) == sorted(m["trade_id"] for m in expected_trades)
    assert all(m.key() == Trade.model_validate_json(m.value()).product_id.encode() for m in trades)

    # --- DLQ: every invalid message, byte for byte, with the three headers ---
    dead = _read_all(dlq_topic, partitions=1)  # one partition: order is preserved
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
