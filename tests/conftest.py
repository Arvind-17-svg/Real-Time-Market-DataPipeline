from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from market_stream.models import Alert, Gap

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


@dataclass(frozen=True)
class InjectedRecording:
    """The M4 recording (scripts/fixtures/make_injected_fixture.py): the real capture
    with 3 gaps (one across a fake reconnect) and one +1 % ETH price step injected."""

    baseline: Path  # the untouched capture it was built from
    path: Path
    expected: dict[str, Any]

    def expected_gaps(self) -> list[Gap]:
        return sorted(
            (Gap.model_validate(g) for g in self.expected["gaps"]), key=lambda g: g.after_time
        )

    def check_alerts(self, alerts: list[Alert], threshold_pct: Decimal) -> None:
        """Exactly the injected alerts: one trade_gap per gap, one price_spike."""
        gaps = sorted(
            (a for a in alerts if a.type == "trade_gap"), key=lambda a: a.details["after_time"]
        )
        spikes = [a for a in alerts if a.type == "price_spike"]
        assert len(alerts) == len(gaps) + len(spikes), alerts
        assert [
            (
                a.product_id,
                a.details["first_missing_trade_id"],
                a.details["missing"],
                a.details["during_reconnect"],
            )
            for a in gaps
        ] == [
            (g["product_id"], g["first_missing_trade_id"], g["missing"], g["during_reconnect"])
            for g in self.expected["gaps"]
        ]
        assert len(spikes) == len(self.expected["spikes"]) == 1
        [alert], [want] = spikes, self.expected["spikes"]
        ref, price = Decimal(want["ref_price"]), Decimal(want["price"])
        pct = ((price - ref) / ref * 100).quantize(Decimal("0.0001"))
        assert pct >= threshold_pct
        assert alert.product_id == want["product_id"]
        assert alert.event_time == datetime.fromisoformat(want["event_time"])
        assert alert.details == {
            "pct_change": str(pct),
            "direction": want["direction"],
            "window_s": 60,
            "price": want["price"],
            "ref_price": want["ref_price"],
            "ref_time": datetime.fromisoformat(want["ref_time"]).isoformat(),
            "trade_id": want["trade_id"],
            "block_start": want["block_start"],
        }


@pytest.fixture(scope="session")
def injected() -> InjectedRecording:
    return InjectedRecording(
        baseline=FIXTURES / "trades_sample.jsonl.gz",
        path=FIXTURES / "injected_gaps_spike.jsonl.gz",
        expected=json.loads((FIXTURES / "injected_gaps_spike.expected.json").read_text()),
    )
