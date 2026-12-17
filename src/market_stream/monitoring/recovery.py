"""Measure how long the candle builder takes to recover after being killed, on live data.

    python -m market_stream.monitoring.recovery [--runs 3] [--downtime-s 60] [--warmup-s 60]

Needs the producer running on the live feed, and no other candle builder in the group
(checked). Each run:

1. the builder runs for `--warmup-s` (until caught up),
2. it is killed with SIGKILL: no commit, no flush, no shutdown handling,
3. it stays down for `--downtime-s` while trades keep arriving,
4. it is restarted, and the clock runs until it has assigned its partitions and then
   committed past every offset that existed at restart (the backlog is processed).

The default downtime is longer than the session timeout (45 s), so the broker has already
dropped the dead member; with a shorter downtime the restart also waits for that.
Results are printed and saved as JSON under data/measurements/.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import statistics
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

from market_stream.common.kafka import build_admin
from market_stream.common.log_setup import setup_logging
from market_stream.config import Settings, get_settings
from market_stream.monitoring.lag import LagMonitor

log = logging.getLogger("market_stream.monitoring.recovery")

POLL_S = 0.25
BUILDER = [sys.executable, "-m", "market_stream.consumers.candles.main"]
ASSIGNED_MARKER = "assigned p"


@dataclass
class RecoveryRun:
    run: int
    downtime_s: float
    backlog_records: int  # records produced but not committed when the builder restarted
    assigned_s: float  # restart -> partitions assigned (process start + group join)
    recovered_s: float  # restart -> committed past every offset that existed at restart


def caught_up(committed: dict[int, int | None], targets: dict[int, int]) -> bool:
    """True once every partition with data is committed at or past its target offset."""
    return all((committed.get(p) or 0) >= target for p, target in targets.items() if target > 0)


def summarize(runs: list[RecoveryRun]) -> dict[str, float]:
    recovered = [r.recovered_s for r in runs]
    return {
        "runs": len(runs),
        "median_recovered_s": round(statistics.median(recovered), 2),
        "max_recovered_s": round(max(recovered), 2),
        "median_assigned_s": round(statistics.median(r.assigned_s for r in runs), 2),
    }


class Builder:
    def __init__(self, log_path: Path) -> None:
        self._log_path = log_path
        self._proc: subprocess.Popen[bytes] | None = None
        self._log_offset = 0

    def start(self) -> None:
        with self._log_path.open("ab") as fh:
            self._log_offset = fh.tell()
            self._proc = subprocess.Popen(BUILDER, stdout=fh, stderr=subprocess.STDOUT)

    def assigned(self) -> bool:
        with self._log_path.open("rb") as fh:
            fh.seek(self._log_offset)
            return ASSIGNED_MARKER.encode() in fh.read()

    def check_alive(self) -> None:
        if self._proc is None or self._proc.poll() is not None:
            raise RuntimeError(f"candle builder exited; see {self._log_path}")

    def kill(self) -> None:
        assert self._proc is not None
        self._proc.send_signal(signal.SIGKILL)
        self._proc.wait()

    def stop(self) -> None:
        if self._proc is not None and self._proc.poll() is None:
            self._proc.send_signal(signal.SIGTERM)
            self._proc.wait(timeout=60)


class RecoveryBench:
    def __init__(self, settings: Settings, monitor: LagMonitor, builder: Builder) -> None:
        self._settings = settings
        self._monitor = monitor
        self._builder = builder
        self._group = settings.candles_group_id
        self._topic = settings.topic_trades

    def _committed(self, partitions: list[int]) -> dict[int, int | None]:
        return self._monitor.committed(self._group, self._topic, partitions)

    def _wait_caught_up(self, timeout_s: float) -> None:
        _low, high = self._monitor.watermarks(self._topic)
        deadline = time.monotonic() + timeout_s
        while not caught_up(self._committed(sorted(high)), high):
            self._builder.check_alive()
            if time.monotonic() > deadline:
                raise RuntimeError("builder did not catch up during warm-up")
            time.sleep(POLL_S)

    def run_once(self, n: int, warmup_s: float, downtime_s: float) -> RecoveryRun:
        time.sleep(warmup_s)
        self._wait_caught_up(timeout_s=300)
        log.info("run %d: killing the candle builder (SIGKILL)", n)
        self._builder.kill()
        time.sleep(downtime_s)

        _low, targets = self._monitor.watermarks(self._topic)
        before = self._committed(sorted(targets))
        backlog = sum(targets[p] - (before.get(p) or 0) for p in targets if targets[p] > 0)
        start = time.monotonic()
        self._builder.start()
        assigned_s: float | None = None
        while True:
            self._builder.check_alive()
            now = time.monotonic()
            if assigned_s is None and self._builder.assigned():
                assigned_s = now - start
            if assigned_s is not None and caught_up(self._committed(sorted(targets)), targets):
                recovered_s = now - start
                break
            if now - start > 600:
                raise RuntimeError("builder did not recover within 10 minutes")
            time.sleep(POLL_S)
        result = RecoveryRun(n, downtime_s, backlog, round(assigned_s, 2), round(recovered_s, 2))
        log.info("run %d: %s", n, result)
        return result


def _check_group_idle(settings: Settings) -> None:
    admin = build_admin(settings)
    [future] = admin.describe_consumer_groups(
        [settings.candles_group_id], request_timeout=settings.monitor_timeout_s
    ).values()
    members = future.result().members
    if members:
        raise SystemExit(
            f"group {settings.candles_group_id} has {len(members)} active member(s): "
            "stop the running candle builder first"
        )


def _check_feed_live(monitor: LagMonitor, topic: str) -> None:
    _l, before = monitor.watermarks(topic)
    time.sleep(5)
    _l, after = monitor.watermarks(topic)
    if sum(after.values()) <= sum(before.values()):
        raise SystemExit(f"no new records on {topic} in 5 s: start the producer on the live feed")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Measure candle-builder recovery time.")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--downtime-s", type=float, default=60.0)
    parser.add_argument("--warmup-s", type=float, default=60.0)
    parser.add_argument("--out-dir", type=Path, default=Path("data/measurements"))
    args = parser.parse_args(argv)
    settings = get_settings()
    setup_logging(settings.log_level)

    monitor = LagMonitor(build_admin(settings), timeout_s=settings.monitor_timeout_s)
    _check_group_idle(settings)
    _check_feed_live(monitor, settings.topic_trades)

    args.out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    builder = Builder(args.out_dir / f"recovery-{stamp}.builder.log")
    bench = RecoveryBench(settings, monitor, builder)
    runs: list[RecoveryRun] = []
    builder.start()
    try:
        for n in range(1, args.runs + 1):
            runs.append(bench.run_once(n, args.warmup_s, args.downtime_s))
    finally:
        builder.stop()

    summary = summarize(runs)
    out = args.out_dir / f"recovery-{stamp}.json"
    out.write_text(
        json.dumps(
            {
                "measured_at": stamp,
                "session_timeout_ms": settings.consumer_session_timeout_ms,
                "runs": [asdict(r) for r in runs],
                "summary": summary,
            },
            indent=2,
        )
        + "\n"
    )
    lines = [
        "| Run | Downtime | Backlog (records) | Partitions assigned | Recovered |",
        "|---|---|---|---|---|",
        *(
            f"| {r.run} | {r.downtime_s:.0f} s | {r.backlog_records:,} | {r.assigned_s:.1f} s "
            f"| {r.recovered_s:.1f} s |"
            for r in runs
        ),
        "",
        f"Median recovery {summary['median_recovered_s']} s, worst {summary['max_recovered_s']} s"
        f" (saved to {out})",
    ]
    sys.stdout.write("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
