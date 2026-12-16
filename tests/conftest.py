from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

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
