"""Kafka client factories and producer helpers.

Producer guarantees (design rule 1): idempotence on, acks=all, every delivery failure
logged, poll() after each produce, BufferError handled by polling and retrying, and an
explicit flush on shutdown.
"""

from __future__ import annotations

import logging
from collections.abc import Callable

from confluent_kafka import KafkaError, Message, Producer
from confluent_kafka.admin import AdminClient

from market_stream.config import Settings

log = logging.getLogger(__name__)

Headers = list[tuple[str, bytes]]


# librdkafka's internal log lines go through Python logging instead of raw stderr.
# They are emitted from poll()/flush(), which every client calls regularly.
librdkafka_log = logging.getLogger("librdkafka")


def _log_client_error(err: KafkaError) -> None:
    """librdkafka-level errors (e.g. broker unreachable). Non-fatal ones are retried by
    the client itself; undelivered records still surface through the delivery callback."""
    if err.fatal():
        log.critical("fatal kafka client error: %s", err)
    elif err.code() == KafkaError._TRANSPORT:
        # Connection failures are already reported by the librdkafka logger.
        log.debug("kafka transport error: %s", err)
    else:
        log.warning("kafka client error (client retries): %s", err)


def build_producer(settings: Settings, *, client_id: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "client.id": client_id,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": settings.producer_linger_ms,
            "compression.type": "lz4",
            "error_cb": _log_client_error,
            "logger": librdkafka_log,
        }
    )


def build_admin(settings: Settings) -> AdminClient:
    return AdminClient(
        {"bootstrap.servers": settings.kafka_bootstrap_servers, "logger": librdkafka_log}
    )


class DeliveryReporter:
    """Delivery callback that counts outcomes and logs every failure."""

    def __init__(self) -> None:
        self.delivered = 0
        self.failed = 0

    def __call__(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self.failed += 1
            log.error("delivery failed: topic=%s key=%r error=%s", msg.topic(), msg.key(), err)
        else:
            self.delivered += 1


def produce_with_retry(
    producer: Producer,
    topic: str,
    *,
    key: bytes | None,
    value: bytes,
    headers: Headers | None = None,
    on_delivery: Callable[[KafkaError | None, Message], None] | None = None,
    retry_poll_s: float = 0.5,
) -> None:
    """Enqueue one record; if the local queue is full, serve callbacks and retry."""
    while True:
        try:
            producer.produce(topic, key=key, value=value, headers=headers, on_delivery=on_delivery)
            break
        except BufferError:
            log.warning("producer queue full (%d pending); polling before retry", len(producer))
            producer.poll(retry_poll_s)
    producer.poll(0)


def flush_producer(producer: Producer, timeout_s: float) -> int:
    """Flush outstanding records; returns how many were still undelivered."""
    remaining = producer.flush(timeout_s)
    if remaining:
        log.error("%d record(s) not delivered after %.0fs flush", remaining, timeout_s)
    else:
        log.info("producer flushed")
    return remaining
