"""M3 "done when", against a real broker: killing the candle builder mid-stream and
restarting it produces candles identical to an uninterrupted run over the same replay
fixture.

The builder runs as a separate process. The "kill" is CANDLES_DEBUG_CRASH_AFTER: a hard
os._exit mid-batch, with no commit and no flush, so the restart must rebuild its state
from Kafka. The interrupted run is killed twice, at different points, before finishing.
"""

from __future__ import annotations

import os
import subprocess
import sys
import uuid
from pathlib import Path
from typing import Any

import pytest

from market_stream.consumers.candles.main import CRASH_EXIT_CODE
from market_stream.models import Candle
from market_stream.storage.sqlite_store import SqliteStore

pytestmark = pytest.mark.integration

RECORDING = "trades_sample.jsonl.gz"
REPO_ROOT = Path(__file__).resolve().parents[2]


def _run_builder(env: dict[str, str], *, crash_after: int = 0) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "market_stream.consumers.candles.main", "--until-caught-up"],
        env={**env, "CANDLES_DEBUG_CRASH_AFTER": str(crash_after)},
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=300,
    )


def _builder_env(kafka: Any, topics: dict[str, str], sqlite: Path) -> dict[str, str]:
    return {
        **os.environ,
        "KAFKA_BOOTSTRAP_SERVERS": kafka.bootstrap,
        "TOPIC_TRADES": topics["trades"],
        "TOPIC_TRADES_DLQ": topics["dlq"],
        "TOPIC_CANDLES": topics["candles"],
        "TOPIC_ALERTS": topics["alerts"],
        "CANDLES_GROUP_ID": f"it-candles-{uuid.uuid4().hex[:8]}",
        "CONSUMER_START": "earliest",
        # After a hard kill the broker waits this long before reassigning partitions.
        "CONSUMER_SESSION_TIMEOUT_MS": "6000",
        "SQLITE_PATH": str(sqlite),
        "LOG_LEVEL": "INFO",
    }


def _latest_per_key(messages: list[Any]) -> dict[tuple[str, Any], Candle]:
    latest: dict[tuple[str, Any], Candle] = {}
    for msg in messages:
        c = Candle.model_validate_json(msg.value())
        latest[(c.product_id, c.window_start)] = c
    return latest


def test_killed_and_restarted_builder_matches_uninterrupted_run(
    make_topic: Any, kafka: Any, tmp_path: Path
) -> None:
    recording = kafka.fixtures / RECORDING
    if not recording.exists():
        pytest.skip(f"{RECORDING} not recorded yet (see README: record the fixture)")

    trades, dlq = make_topic("trades", 3), make_topic("trades.dlq", 1)
    kafka.replay_into(recording, trades_topic=trades, dlq_topic=dlq)
    total_trades = len(kafka.read_all(trades))
    assert total_trades > 1000

    def topics() -> dict[str, str]:
        return {
            "trades": trades,
            "dlq": dlq,
            "candles": make_topic("candles", 3),
            "alerts": make_topic("alerts", 1),
        }

    # --- A: uninterrupted ---
    topics_a = topics()
    env_a = _builder_env(kafka, topics_a, tmp_path / "a.db")
    done = _run_builder(env_a)
    assert done.returncode == 0, done.stderr[-3000:]

    # --- B: killed at ~40%, restarted and killed again, then restarted to the end ---
    topics_b = topics()
    env_b = _builder_env(kafka, topics_b, tmp_path / "b.db")
    first = _run_builder(env_b, crash_after=int(total_trades * 0.4))
    assert first.returncode == CRASH_EXIT_CODE, first.stderr[-3000:]
    second = _run_builder(env_b, crash_after=int(total_trades * 0.45))
    assert second.returncode == CRASH_EXIT_CODE, second.stderr[-3000:]
    assert "resume hint 20" in second.stderr  # it rebuilt from a committed hint
    last = _run_builder(env_b)
    assert last.returncode == 0, last.stderr[-3000:]

    with SqliteStore(tmp_path / "a.db") as a, SqliteStore(tmp_path / "b.db") as b:
        candles_a, candles_b = a.candles(), b.candles()
    assert len(candles_a) >= 20, "expected at least ~10 minutes x several products"
    assert candles_b == candles_a

    # The candles topic may hold re-emitted duplicates after a crash, but the latest
    # value per (product, window) matches the uninterrupted run.
    stream_a = _latest_per_key(kafka.read_all(topics_a["candles"]))
    stream_b = _latest_per_key(kafka.read_all(topics_b["candles"]))
    assert stream_b == stream_a
    assert sorted(stream_a.values(), key=lambda c: (c.product_id, c.window_start)) == candles_a
