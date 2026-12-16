from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from market_stream.common.recovery import (
    decode_resume_hint,
    emit_from_for,
    encode_resume_hint,
    fresh_seek_time,
    resume_window,
)
from market_stream.common.time_utils import ceil_to, floor_to

MINUTE = timedelta(minutes=1)
LATENESS = timedelta(seconds=5)
MARGIN = timedelta(seconds=30)
HOUR = timedelta(hours=1)


def at(hh: int, mm: int, ss: float = 0) -> datetime:
    return datetime(2026, 12, 16, hh, mm, tzinfo=UTC) + timedelta(seconds=ss)


def test_floor_and_ceil() -> None:
    assert floor_to(at(12, 0, 59.9), MINUTE) == at(12, 0)
    assert ceil_to(at(12, 0, 0.1), MINUTE) == at(12, 1)
    assert ceil_to(at(12, 1), MINUTE) == at(12, 1)  # already aligned


def test_hint_round_trip() -> None:
    assert decode_resume_hint(encode_resume_hint(at(12, 3))) == at(12, 3)
    assert encode_resume_hint(None) == ""


@pytest.mark.parametrize("metadata", [None, "", "garbage", '{"v": 99, "resume_from": "x"}'])
def test_unusable_hints_decode_to_none(metadata: str | None) -> None:
    assert decode_resume_hint(metadata) is None


def test_resume_from_hint_even_if_last_event_is_later() -> None:
    # A quiet product still has 12:01 open while the last record (another product) is
    # at 12:05: the replay must cover 12:01.
    r = resume_window(at(12, 1), at(12, 5, 20), window=MINUTE, lateness=LATENESS, max_lookback=HOUR)
    assert r == at(12, 1)


def test_resume_hint_capped_by_max_lookback() -> None:
    r = resume_window(at(9, 0), at(12, 5, 20), window=MINUTE, lateness=LATENESS, max_lookback=HOUR)
    assert r == at(11, 5)


def test_without_hint_falls_back_to_last_event() -> None:
    # Event 12:03:20 -> watermark 12:03:15 -> 12:03 may be unfinished.
    r = resume_window(None, at(12, 3, 20), window=MINUTE, lateness=LATENESS, max_lookback=HOUR)
    assert r == at(12, 3)
    # Event 12:03:02 -> watermark 12:02:57 -> 12:02 was not yet closed.
    r = resume_window(None, at(12, 3, 2), window=MINUTE, lateness=LATENESS, max_lookback=HOUR)
    assert r == at(12, 2)


def test_fresh_group_starts_with_first_complete_window() -> None:
    seek = fresh_seek_time(at(12, 10, 20), window=MINUTE, lateness=LATENESS, margin=MARGIN)
    assert seek == at(12, 8, 45)
    assert emit_from_for(seek, window=MINUTE, margin=MARGIN) == at(12, 10)
