"""M4 raw sink, against a real broker: every trade is archived exactly once, even when
the sink is hard-killed mid-batch and restarted, and re-running the sink over the same
offsets rewrites the same files instead of adding duplicates.

The sink runs as a separate process; DEBUG_CRASH_AFTER makes it os._exit mid-batch with
no flush and no commit.
"""

from __future__ import annotations

import os
import subprocess
import sys
import uuid
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from market_stream.common.consumer_runner import CRASH_EXIT_CODE

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]


def _run_sink(env: dict[str, str], *, crash_after: int = 0) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "market_stream.consumers.raw_sink.main", "--until-caught-up"],
        env={**env, "DEBUG_CRASH_AFTER": str(crash_after)},
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=300,
    )


def _sink_env(kafka: Any, trades: str, dlq: str, out_dir: Path) -> dict[str, str]:
    return {
        **os.environ,
        "KAFKA_BOOTSTRAP_SERVERS": kafka.bootstrap,
        "TOPIC_TRADES": trades,
        "TOPIC_TRADES_DLQ": dlq,
        "RAW_SINK_GROUP_ID": f"it-raw-{uuid.uuid4().hex[:8]}",
        "RAW_SINK_DIR": str(out_dir),
        "RAW_SINK_BATCH_SIZE": "1000",  # several count-closed batches per partition
        "RAW_SINK_START": "earliest",
        "CONSUMER_SESSION_TIMEOUT_MS": "6000",
        "LOG_LEVEL": "INFO",
    }


def _archive(root: Path) -> dict[str, pa.Table]:
    assert not list(root.rglob("*.tmp")), "temp files left behind"
    return {str(p.relative_to(root)): pq.read_table(p) for p in sorted(root.rglob("*.parquet"))}


def test_every_trade_archived_exactly_once_across_a_crash(
    make_topic: Any, kafka: Any, injected: Any, tmp_path: Path
) -> None:
    trades, dlq = make_topic("trades", 3), make_topic("trades.dlq", 1)
    kafka.replay_into(injected.baseline, trades_topic=trades, dlq_topic=dlq)
    in_topic = {(m.partition(), m.offset()) for m in kafka.read_all(trades)}
    assert len(in_topic) > 1000

    # A: uninterrupted.
    done = _run_sink(_sink_env(kafka, trades, dlq, tmp_path / "a"))
    assert done.returncode == 0, done.stderr[-3000:]
    archive_a = _archive(tmp_path / "a")

    # B: killed at ~40 %, then restarted to the end.
    env_b = _sink_env(kafka, trades, dlq, tmp_path / "b")
    crashed = _run_sink(env_b, crash_after=int(len(in_topic) * 0.4))
    assert crashed.returncode == CRASH_EXIT_CODE, crashed.stderr[-3000:]
    assert _archive(tmp_path / "b"), "expected some batches committed before the crash"
    resumed = _run_sink(env_b)
    assert resumed.returncode == 0, resumed.stderr[-3000:]
    archive_b = _archive(tmp_path / "b")

    rows = pa.concat_tables(archive_b.values())
    archived = list(
        zip(rows["kafka_partition"].to_pylist(), rows["kafka_offset"].to_pylist(), strict=True)
    )
    assert len(archived) == len(set(archived)), "a trade was archived twice"
    assert set(archived) == in_topic, "a trade is missing from the archive"
    assert archive_b.keys() == archive_a.keys()
    assert all(archive_b[k].equals(archive_a[k]) for k in archive_a)

    # C: a new group over the same offsets into A's directory rewrites the same files.
    again = _run_sink(_sink_env(kafka, trades, dlq, tmp_path / "a"))
    assert again.returncode == 0, again.stderr[-3000:]
    archive_c = _archive(tmp_path / "a")
    assert archive_c.keys() == archive_a.keys()
    assert all(archive_c[k].equals(archive_a[k]) for k in archive_a)
