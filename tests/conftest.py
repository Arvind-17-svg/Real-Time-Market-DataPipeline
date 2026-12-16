from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def coinbase_raw() -> dict[str, str]:
    """Real messages captured from the live feed on 2026-12-16, keyed by `type`."""
    lines = (FIXTURES / "coinbase_messages.jsonl").read_text().splitlines()
    return {json.loads(line)["type"]: line for line in lines if line.strip()}


@pytest.fixture
def received_at() -> datetime:
    return datetime(2026, 12, 16, 17, 1, 44, 600_000, tzinfo=UTC)


@dataclass
class ProducedRecord:
    topic: str
    key: bytes | None
    value: bytes
    headers: list[tuple[str, bytes]] | None
    timestamp_ms: int | None = None

    def header(self, name: str) -> str:
        assert self.headers is not None
        values = [v for k, v in self.headers if k == name]
        assert len(values) == 1, f"expected exactly one {name!r} header"
        return values[0].decode()


class FakeProducer:
    """Stands in for confluent_kafka.Producer: records every produce() call."""

    def __init__(self) -> None:
        self.records: list[ProducedRecord] = []

    def produce(
        self,
        topic: str,
        key: bytes | None = None,
        value: bytes | None = None,
        headers: list[tuple[str, bytes]] | None = None,
        on_delivery: Any = None,
        timestamp: int | None = None,
    ) -> None:
        self.records.append(ProducedRecord(topic, key, value or b"", headers, timestamp))

    def poll(self, timeout: float = 0) -> int:
        return 0

    def flush(self, timeout: float = 0) -> int:
        return 0

    def __len__(self) -> int:
        return 0

    def on(self, topic: str) -> list[ProducedRecord]:
        return [r for r in self.records if r.topic == topic]


@pytest.fixture
def fake_producer() -> FakeProducer:
    return FakeProducer()


MALFORMED_FIXTURE = FIXTURES / "malformed_messages.jsonl"


@pytest.fixture(scope="session")
def malformed_lines() -> list[dict[str, Any]]:
    """Recording-format lines, each annotated with `expect` ("trade" | "dlq" | "other"),
    `expect_error` (a fragment of the DLQ error header) and `expect_key`."""
    return [json.loads(line) for line in MALFORMED_FIXTURE.read_text().splitlines()]
