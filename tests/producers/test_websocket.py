from __future__ import annotations

import random

import pytest

from market_stream.producers.feed.websocket import backoff_delay


@pytest.mark.parametrize("attempt", range(12))
def test_backoff_within_bounds(attempt: int) -> None:
    rng = random.Random(attempt)
    ceiling = min(30.0, 1.0 * 2**attempt)
    for _ in range(50):
        delay = backoff_delay(attempt, initial_s=1.0, cap_s=30.0, rng=rng)
        assert ceiling / 2 <= delay <= ceiling


def test_backoff_never_exceeds_cap_for_huge_attempts() -> None:
    assert backoff_delay(10_000, initial_s=1.0, cap_s=30.0) <= 30.0
