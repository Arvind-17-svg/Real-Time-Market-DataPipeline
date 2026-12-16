"""M4 "done when", against a real broker: a replay fixture with injected gaps and a
synthetic price spike produces exactly the expected alerts, and the untouched capture
it was built from produces none.

Each recording is replayed through the real producer into throwaway topics; the spike
and gap detectors then run to the end of it, writing to SQLite and the alerts topic.
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

import pytest

from market_stream.common.consumer_runner import run_stateful
from market_stream.config import Settings
from market_stream.consumers.gaps.main import make_spec as gaps_spec
from market_stream.consumers.spikes.main import make_spec as spikes_spec
from market_stream.models import Alert, Gap
from market_stream.storage.sqlite_store import SqliteStore

pytestmark = pytest.mark.integration


def _detect(
    recording: Path, make_topic: Any, kafka: Any, sqlite: Path
) -> tuple[list[Alert], list[Gap], list[Alert], Settings]:
    trades, dlq = make_topic("trades", 3), make_topic("trades.dlq", 1)
    kafka.replay_into(recording, trades_topic=trades, dlq_topic=dlq)
    settings = Settings(
        _env_file=None,
        kafka_bootstrap_servers=kafka.bootstrap,
        topic_trades=trades,
        topic_trades_dlq=dlq,
        topic_candles=make_topic("candles", 3),
        topic_alerts=make_topic("alerts", 1),
        spikes_group_id=f"it-spikes-{uuid.uuid4().hex[:8]}",
        gaps_group_id=f"it-gaps-{uuid.uuid4().hex[:8]}",
        consumer_start="earliest",
        sqlite_path=str(sqlite),
    )
    for make_spec in (spikes_spec, gaps_spec):
        run_stateful(settings, make_spec(settings), until_caught_up=True)

    assert kafka.read_all(dlq) == []
    topic_alerts = [
        Alert.model_validate_json(m.value()) for m in kafka.read_all(settings.topic_alerts)
    ]
    with SqliteStore(sqlite) as store:
        return store.alerts(), store.gaps(), topic_alerts, settings


def test_untouched_capture_produces_no_alerts(
    make_topic: Any, kafka: Any, injected: Any, tmp_path: Path
) -> None:
    alerts, gaps, topic_alerts, _ = _detect(injected.baseline, make_topic, kafka, tmp_path / "a.db")
    assert (alerts, gaps, topic_alerts) == ([], [], [])


def test_injected_recording_produces_exactly_the_expected_alerts(
    make_topic: Any, kafka: Any, injected: Any, tmp_path: Path
) -> None:
    alerts, gaps, topic_alerts, settings = _detect(
        injected.path, make_topic, kafka, tmp_path / "b.db"
    )
    assert sorted(gaps, key=lambda g: g.after_time) == injected.expected_gaps()
    injected.check_alerts(alerts, settings.spike_threshold_pct)
    # No restarts here, so each alert was published exactly once.
    by_id = sorted(topic_alerts, key=lambda a: a.alert_id)
    assert by_id == sorted(alerts, key=lambda a: a.alert_id)
