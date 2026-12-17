from __future__ import annotations

from market_stream.monitoring.recovery import RecoveryRun, caught_up, summarize


def test_caught_up_needs_every_partition_with_data_past_its_target() -> None:
    targets = {0: 100, 1: 0, 2: 50}
    assert not caught_up({0: 100, 1: None, 2: 49}, targets)
    assert not caught_up({0: None, 1: None, 2: 60}, targets)
    assert caught_up({0: 100, 1: None, 2: 50}, targets)  # empty partition 1 never commits


def test_summary() -> None:
    runs = [
        RecoveryRun(1, 60, 500, 3.1, 5.0),
        RecoveryRun(2, 60, 520, 3.3, 9.0),
        RecoveryRun(3, 60, 480, 3.2, 6.0),
    ]
    assert summarize(runs) == {
        "runs": 3,
        "median_recovered_s": 6.0,
        "max_recovered_s": 9.0,
        "median_assigned_s": 3.2,
    }
