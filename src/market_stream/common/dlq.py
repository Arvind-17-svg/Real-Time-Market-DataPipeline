"""Dead-letter helper (design rule 2): anything that fails validation is published,
byte for byte, to a dead-letter topic with headers saying what failed, where and when.

Headers (all UTF-8):
- `error`: why it failed, truncated to MAX_ERROR_CHARS
- `stage`: where it failed, e.g. "feed.adapter"
- `received_at`: ISO 8601 UTC time the original message was received
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from confluent_kafka import KafkaError, Message, Producer

from market_stream.common.kafka import Headers, produce_with_retry, to_epoch_ms

HEADER_ERROR = "error"
HEADER_STAGE = "stage"
HEADER_RECEIVED_AT = "received_at"
MAX_ERROR_CHARS = 1000
TRUNCATION_MARK = "...[truncated]"


def truncate_error(error: str) -> str:
    if len(error) <= MAX_ERROR_CHARS:
        return error
    return error[: MAX_ERROR_CHARS - len(TRUNCATION_MARK)] + TRUNCATION_MARK


def dlq_headers(*, error: str, stage: str, received_at: datetime) -> Headers:
    return [
        (HEADER_ERROR, truncate_error(error).encode("utf-8")),
        (HEADER_STAGE, stage.encode("utf-8")),
        (HEADER_RECEIVED_AT, received_at.astimezone(UTC).isoformat().encode("utf-8")),
    ]


def raw_bytes(raw: str | bytes) -> bytes:
    """The payload exactly as received. Text frames are re-encoded as UTF-8, which
    round-trips any valid frame; unencodable characters are escaped, never dropped."""
    if isinstance(raw, bytes):
        return raw
    return raw.encode("utf-8", errors="backslashreplace")


def send_to_dlq(
    producer: Producer,
    topic: str,
    *,
    raw: str | bytes,
    key: bytes | None,
    error: str,
    stage: str,
    received_at: datetime,
    on_delivery: Callable[[KafkaError | None, Message], None] | None = None,
) -> None:
    produce_with_retry(
        producer,
        topic,
        key=key,
        value=raw_bytes(raw),
        headers=dlq_headers(error=error, stage=stage, received_at=received_at),
        timestamp_ms=to_epoch_ms(received_at),
        on_delivery=on_delivery,
    )
