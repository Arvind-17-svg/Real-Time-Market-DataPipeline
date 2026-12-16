from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from typing import Any

from market_stream.common.dlq import (
    MAX_ERROR_CHARS,
    TRUNCATION_MARK,
    dlq_headers,
    send_to_dlq,
    truncate_error,
)

RECEIVED = datetime(2026, 12, 16, 17, 1, 44, 600_000, tzinfo=UTC)


def test_headers_are_exactly_error_stage_received_at() -> None:
    headers = dlq_headers(error="price: bad", stage="feed.adapter", received_at=RECEIVED)
    assert headers == [
        ("error", b"price: bad"),
        ("stage", b"feed.adapter"),
        ("received_at", b"2026-12-16T17:01:44.600000+00:00"),
    ]


def test_received_at_normalized_to_utc() -> None:
    est = RECEIVED.astimezone(timezone(timedelta(hours=-5)))
    headers = dict(dlq_headers(error="e", stage="s", received_at=est))
    assert headers["received_at"] == b"2026-12-16T17:01:44.600000+00:00"


def test_long_errors_truncated() -> None:
    error = "x" * 5000
    truncated = truncate_error(error)
    assert len(truncated) == MAX_ERROR_CHARS
    assert truncated.endswith(TRUNCATION_MARK)
    assert truncate_error("short") == "short"


def test_send_preserves_raw_bytes_and_key(fake_producer: Any) -> None:
    raw = b'{"type": "match", "price": "\xff"}'  # not even valid UTF-8
    send_to_dlq(
        fake_producer,
        "trades.dlq",
        raw=raw,
        key=b"BTC-USD",
        error="invalid JSON",
        stage="feed.adapter",
        received_at=RECEIVED,
    )
    [record] = fake_producer.records
    assert record.topic == "trades.dlq"
    assert record.value == raw
    assert record.key == b"BTC-USD"
    assert record.header("error") == "invalid JSON"


def test_send_text_payload_and_no_key(fake_producer: Any) -> None:
    send_to_dlq(
        fake_producer,
        "trades.dlq",
        raw="not json ✓",
        key=None,
        error="invalid JSON",
        stage="feed.adapter",
        received_at=RECEIVED,
    )
    [record] = fake_producer.records
    assert record.value == "not json ✓".encode()
    assert record.key is None
