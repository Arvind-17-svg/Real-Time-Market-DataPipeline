"""Build the M4 test recording: the real 10-minute capture with known faults injected.

    python scripts/fixtures/make_injected_fixture.py

Reads  tests/fixtures/trades_sample.jsonl.gz (a real, untouched capture) and writes
       tests/fixtures/injected_gaps_spike.jsonl.gz
       tests/fixtures/injected_gaps_spike.expected.json

Injected, relative to the first trade's event time T0:

- ~2 min: 3 consecutive BTC-USD trades removed            -> one gap of 3
- ~4 min: 1 ETH-USD trade removed                         -> one gap of 1
- ~6 min: 5 consecutive SOL-USD trades removed, and a fake reconnect at the first of them
          (every line gets a `session`; it changes from S1 to S2 there) -> one gap of 5,
          during_reconnect=true
- ~8 min: every ETH-USD price from T (a spike-cooldown block start + 10 s) onwards is
          raised by 1 % (rounded to the cent)                       -> exactly one spike

The expected alerts are derived from what was injected, not by running the detectors,
so the tests check the detectors against an independent answer. The output is
byte-for-byte deterministic (gzip mtime 0).
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from typing import Any

log = logging.getLogger("make_injected_fixture")

FIXTURES = Path(__file__).resolve().parents[2] / "tests" / "fixtures"
SOURCE = FIXTURES / "trades_sample.jsonl.gz"
OUTPUT = FIXTURES / "injected_gaps_spike.jsonl.gz"
EXPECTED = FIXTURES / "injected_gaps_spike.expected.json"

TRADE_TYPES = {"match", "last_match"}
REMOVALS = [  # (product, minutes after T0, how many consecutive trades)
    ("BTC-USD", 2, 3),
    ("ETH-USD", 4, 1),
    ("SOL-USD", 6, 5),
]
RECONNECT_PRODUCT = "SOL-USD"
SPIKE_PRODUCT = "ETH-USD"
SPIKE_MINUTE = 8
SPIKE_FACTOR = Decimal("1.01")
SPIKE_WINDOW = timedelta(seconds=60)  # SPIKE_WINDOW_S default
SPIKE_COOLDOWN = timedelta(seconds=120)  # SPIKE_COOLDOWN_S default
CENT = Decimal("0.01")
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def epoch_ms(t: datetime) -> int:
    return int(t.timestamp() * 1000)


def floor_to(t: datetime, step: timedelta) -> datetime:
    return EPOCH + ((t - EPOCH) // step) * step


def load(path: Path) -> list[dict[str, Any]]:
    with gzip.open(path, "rt", encoding="utf-8") as f:
        lines = [json.loads(line) for line in f if line.strip()]
    for line in lines:
        line["msg"] = json.loads(line["raw"])
    return lines


def is_trade(line: dict[str, Any], product: str | None = None) -> bool:
    msg = line["msg"]
    return msg.get("type") in TRADE_TYPES and (product is None or msg["product_id"] == product)


def inject(lines: list[dict[str, Any]]) -> dict[str, Any]:
    """Modify `lines` in place; return the expected gaps and spike."""
    trades = [line for line in lines if is_trade(line)]
    t0 = min(parse_time(line["msg"]["time"]) for line in trades)

    removed: set[int] = set()  # indexes into `lines`
    gaps: list[dict[str, Any]] = []
    reconnect_at: int | None = None
    for product, minute, count in REMOVALS:
        at = t0 + timedelta(minutes=minute)
        idx = [i for i, line in enumerate(lines) if is_trade(line, product)]
        start = next(k for k, i in enumerate(idx) if parse_time(lines[i]["msg"]["time"]) >= at)
        before, chosen, after = idx[start - 1], idx[start : start + count], idx[start + count]
        ids = [lines[i]["msg"]["trade_id"] for i in [before, *chosen, after]]
        assert ids == list(range(ids[0], ids[0] + count + 2)), f"{product}: not contiguous"
        removed.update(chosen)
        if product == RECONNECT_PRODUCT:
            reconnect_at = chosen[0]
        gaps.append(
            {
                "product_id": product,
                "first_missing_trade_id": ids[1],
                "last_missing_trade_id": ids[-2],
                "missing": count,
                "during_reconnect": product == RECONNECT_PRODUCT,
                "before_time": lines[before]["msg"]["time"],
                "after_time": lines[after]["msg"]["time"],
            }
        )
    assert reconnect_at is not None

    session_1 = epoch_ms(parse_time(lines[0]["received_at"]))
    session_2 = epoch_ms(parse_time(lines[reconnect_at]["received_at"]))
    for i, line in enumerate(lines):
        line["session"] = session_1 if i < reconnect_at else session_2

    # The spike: step the price up from T, 10 s into a cooldown block, so every trade that
    # still compares against an unstepped price (T .. T + window) falls in that one block.
    block = floor_to(t0 + timedelta(minutes=SPIKE_MINUTE), SPIKE_COOLDOWN)
    spike_from = block + timedelta(seconds=10)
    assert spike_from + SPIKE_WINDOW < block + SPIKE_COOLDOWN
    kept_eth = [
        line for i, line in enumerate(lines) if i not in removed and is_trade(line, SPIKE_PRODUCT)
    ]
    first_spiked: dict[str, Any] | None = None
    for line in kept_eth:
        msg = line["msg"]
        if parse_time(msg["time"]) >= spike_from:
            price = (Decimal(msg["price"]) * SPIKE_FACTOR).quantize(CENT, ROUND_HALF_EVEN)
            msg["price"] = format(price, "f")
            line["raw"] = json.dumps(msg, separators=(",", ":"))
            first_spiked = first_spiked or msg
    assert first_spiked is not None, "no ETH trades after the spike time"
    spike_time = parse_time(first_spiked["time"])
    reference = [
        m["msg"] for m in kept_eth if parse_time(m["msg"]["time"]) <= spike_time - SPIKE_WINDOW
    ][-1]

    lines[:] = [line for i, line in enumerate(lines) if i not in removed]
    return {
        "source": SOURCE.name,
        "trades": sum(1 for line in lines if is_trade(line)),
        "sessions": [session_1, session_2],
        "gaps": gaps,
        "spikes": [
            {
                "product_id": SPIKE_PRODUCT,
                "block_start": block.isoformat(),
                "direction": "up",
                "trade_id": first_spiked["trade_id"],
                "event_time": first_spiked["time"],
                "price": first_spiked["price"],
                "ref_price": reference["price"],
                "ref_time": reference["time"],
            }
        ],
    }


def write(lines: list[dict[str, Any]], path: Path) -> None:
    with (
        path.open("wb") as raw,
        gzip.GzipFile(fileobj=raw, mode="wb", mtime=0, filename="") as gz,
    ):
        for line in lines:
            record = {
                "received_at": line["received_at"],
                "session": line["session"],
                "raw": line["raw"],
            }
            gz.write((json.dumps(record) + "\n").encode())


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source", type=Path, default=SOURCE)
    parser.add_argument("--output", type=Path, default=OUTPUT)
    parser.add_argument("--expected", type=Path, default=EXPECTED)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    lines = load(args.source)
    expected = inject(lines)
    write(lines, args.output)
    args.expected.write_text(json.dumps(expected, indent=2) + "\n")
    log.info(
        "wrote %s (%d trades) and %s: %d gaps, %d spike(s)",
        args.output.name,
        expected["trades"],
        args.expected.name,
        len(expected["gaps"]),
        len(expected["spikes"]),
    )


if __name__ == "__main__":
    main()
