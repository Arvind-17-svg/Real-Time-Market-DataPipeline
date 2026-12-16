"""Shared helpers for tests that need a real Kafka broker.

Every test works in throwaway topics (created and deleted here), so the real topics are
never touched. Tests are skipped when no broker is reachable at KAFKA_BOOTSTRAP_SERVERS
(default localhost:9092).
"""

from __future__ import annotations

import argparse
import asyncio
import os
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from confluent_kafka import Consumer, KafkaException, Message, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from market_stream.config import Settings
from market_stream.producers.feed.main import run as run_feed

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
FIXTURES = Path(__file__).parent.parent / "fixtures"

TopicFactory = Callable[[str, int], str]


@pytest.fixture(scope="session")
def admin() -> AdminClient:
    client = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        client.list_topics(timeout=5)
    except KafkaException:
        pytest.skip(f"no Kafka broker reachable at {BOOTSTRAP}")
    return client


@pytest.fixture
def make_topic(admin: AdminClient) -> Iterator[TopicFactory]:
    """make_topic("trades", 3) -> a fresh, uniquely named topic, deleted after the test."""
    created: list[str] = []

    def factory(prefix: str, partitions: int) -> str:
        name = f"it-{prefix}-{uuid.uuid4().hex[:8]}"
        [future] = admin.create_topics(
            [NewTopic(name, num_partitions=partitions, replication_factor=1)],
            operation_timeout=30,
        ).values()
        future.result()
        created.append(name)
        return name

    yield factory
    if created:
        for future in admin.delete_topics(created, operation_timeout=30).values():
            future.result()


def read_all(topic: str) -> list[Message]:
    """Every record currently in the topic, across all partitions."""
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"it-read-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
        }
    )
    try:
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        ends = {
            p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
            for p in partitions
        }
        consumer.assign([TopicPartition(topic, p, 0) for p, end in ends.items() if end > 0])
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


def replay_into(fixture: Path, *, trades_topic: str, dlq_topic: str) -> None:
    """Produce a recording into the given topics, as fast as possible."""
    settings = Settings(
        _env_file=None,
        kafka_bootstrap_servers=BOOTSTRAP,
        topic_trades=trades_topic,
        topic_trades_dlq=dlq_topic,
    )
    args = argparse.Namespace(replay=str(fixture), speed=0.0, record=None, duration_s=None)
    asyncio.run(run_feed(args, settings))  # flushes the producer before returning


class KafkaHelpers:
    """Helpers handed to tests through the `kafka` fixture (test modules cannot import
    conftest under --import-mode=importlib)."""

    bootstrap = BOOTSTRAP
    fixtures = FIXTURES
    read_all = staticmethod(read_all)
    replay_into = staticmethod(replay_into)


@pytest.fixture
def kafka(admin: AdminClient) -> KafkaHelpers:
    return KafkaHelpers()
