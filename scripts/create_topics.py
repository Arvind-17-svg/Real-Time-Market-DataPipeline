"""Create the pipeline's Kafka topics. Safe to run repeatedly.

    python scripts/create_topics.py

An existing topic is not an error. If its partition count differs from the spec,
a warning is logged (Kafka cannot shrink partitions; fix it by hand).
"""

from __future__ import annotations

import logging
import sys
from dataclasses import dataclass

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from market_stream.common.kafka import build_admin
from market_stream.common.log_setup import setup_logging
from market_stream.config import Settings, get_settings

log = logging.getLogger("create_topics")

DAY_MS = 24 * 60 * 60 * 1000
REPLICATION_FACTOR = 1  # single local broker
TIMEOUT_S = 30.0


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    retention_days: int


def topic_specs(settings: Settings) -> list[TopicSpec]:
    """Topic layout from context.md's "Topics" table."""
    return [
        TopicSpec(settings.topic_trades, partitions=3, retention_days=7),
        TopicSpec(settings.topic_trades_dlq, partitions=1, retention_days=14),
        TopicSpec(settings.topic_candles, partitions=3, retention_days=7),
        TopicSpec(settings.topic_alerts, partitions=1, retention_days=7),
    ]


def ensure_topics(admin: AdminClient, specs: list[TopicSpec]) -> None:
    existing = admin.list_topics(timeout=TIMEOUT_S).topics
    to_create: list[NewTopic] = []
    for spec in specs:
        if spec.name not in existing:
            to_create.append(
                NewTopic(
                    spec.name,
                    num_partitions=spec.partitions,
                    replication_factor=REPLICATION_FACTOR,
                    config={"retention.ms": str(spec.retention_days * DAY_MS)},
                )
            )
            continue
        actual = len(existing[spec.name].partitions)
        if actual != spec.partitions:
            log.warning(
                "%s exists with %d partition(s), expected %d", spec.name, actual, spec.partitions
            )
        else:
            log.info("%s already exists", spec.name)

    if not to_create:
        return
    for name, future in admin.create_topics(to_create, operation_timeout=TIMEOUT_S).items():
        try:
            future.result()
            log.info("created %s", name)
        except KafkaException as exc:
            if exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                log.info("%s already exists (created concurrently)", name)
            else:
                raise


def main() -> int:
    settings = get_settings()
    setup_logging(settings.log_level)
    try:
        ensure_topics(build_admin(settings), topic_specs(settings))
    except KafkaException as exc:
        log.error("topic creation failed: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
