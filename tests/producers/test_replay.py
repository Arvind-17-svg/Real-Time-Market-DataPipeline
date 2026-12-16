from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from market_stream.producers.feed.frames import Frame
from market_stream.producers.feed.replay import Recorder, Replayer

T0 = datetime(2026, 12, 16, 17, 0, 0, tzinfo=UTC)
FRAMES = [
    Frame('{"type": "match", "trade_id": 1}', T0, 1797440000000),
    Frame("not json at all", T0 + timedelta(milliseconds=20), 1797440000000),  # malformed
    Frame('{"type": "heartbeat"}', T0 + timedelta(milliseconds=50), 1797440099999),  # reconnect
]


async def _collect(replayer: Replayer) -> list[Frame]:
    return [item async for item in replayer.messages()]


@pytest.mark.parametrize("name", ["rec.jsonl", "rec.jsonl.gz"])
def test_round_trip(tmp_path: Path, name: str) -> None:
    path = tmp_path / "sub" / name
    with Recorder(path) as recorder:
        for frame in FRAMES:
            recorder.write(frame)

    assert asyncio.run(_collect(Replayer(path, speed=0))) == FRAMES


def test_recording_without_session_replays_as_unknown(tmp_path: Path) -> None:
    path = tmp_path / "old.jsonl"
    path.write_text('{"received_at": "2026-12-16T17:00:00+00:00", "raw": "x"}\n')
    assert asyncio.run(_collect(Replayer(path, speed=0))) == [Frame("x", T0, 0)]


def test_recorder_refuses_to_overwrite(tmp_path: Path) -> None:
    path = tmp_path / "rec.jsonl"
    Recorder(path).close()
    with pytest.raises(FileExistsError):
        Recorder(path)


def test_replay_paces_by_recorded_gaps(tmp_path: Path) -> None:
    path = tmp_path / "rec.jsonl"
    with Recorder(path) as recorder:
        recorder.write(Frame("a", T0, 0))
        recorder.write(Frame("b", T0 + timedelta(seconds=1), 0))

    loop = asyncio.new_event_loop()
    try:
        start = loop.time()
        loop.run_until_complete(_collect(Replayer(path, speed=10)))  # 1 s / 10
        elapsed = loop.time() - start
    finally:
        loop.close()
    assert 0.08 <= elapsed < 0.5


def test_bad_line_reports_location(tmp_path: Path) -> None:
    path = tmp_path / "rec.jsonl"
    path.write_text('{"raw": "x"}\n')
    with pytest.raises(ValueError, match=r"rec\.jsonl:1"):
        asyncio.run(_collect(Replayer(path, speed=0)))
