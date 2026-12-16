"""Record raw feed messages to JSON Lines, and replay them later.

File format: one JSON object per line,
`{"received_at": <ISO 8601 UTC>, "session": <int>, "raw": <text>}` ("session" is optional
and defaults to 0, so recordings made before it existed still replay).
`raw` is the exact message text as received, so malformed messages survive a round trip.
Paths ending in `.gz` are gzip-compressed transparently.

Replay keeps the *recorded* received_at, so replaying a file always produces identical
trades (deterministic tests), and latency figures reflect the original capture.
"""

from __future__ import annotations

import asyncio
import gzip
import json
import logging
from collections.abc import AsyncIterator
from datetime import datetime
from pathlib import Path
from typing import IO, Self

from market_stream.producers.feed.frames import Frame

log = logging.getLogger(__name__)

YIELD_EVERY = 1000  # at speed 0, hand control back to the event loop this often


def _open_text(path: Path, mode: str) -> IO[str]:
    if path.suffix == ".gz":
        return gzip.open(path, mode + "t", encoding="utf-8")  # type: ignore[return-value]
    return path.open(mode, encoding="utf-8")


class Recorder:
    """Writes raw messages to a new file; refuses to overwrite an existing recording."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        try:
            self._fh = _open_text(self.path, "x")
        except FileExistsError:
            raise FileExistsError(
                f"{self.path} already exists; delete it or choose another path"
            ) from None
        self.count = 0
        log.info("recording raw messages to %s", self.path)

    def write(self, frame: Frame) -> None:
        raw = frame.raw
        text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
        record = {"received_at": frame.received_at.isoformat(), "session": frame.session}
        self._fh.write(json.dumps({**record, "raw": text}))
        self._fh.write("\n")
        self.count += 1

    def close(self) -> None:
        if not self._fh.closed:
            self._fh.close()
            log.info("recorded %d message(s) to %s", self.count, self.path)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


class Replayer:
    """Yields recorded messages, paced by their recorded spacing divided by `speed`.

    speed=1 is real time, speed=10 is ten times faster, speed=0 is as fast as possible.
    """

    def __init__(self, path: str | Path, speed: float = 1.0) -> None:
        if speed < 0:
            raise ValueError("speed must be >= 0")
        self.path = Path(path)
        self.speed = speed

    async def messages(self) -> AsyncIterator[Frame]:
        previous: datetime | None = None
        count = 0
        with _open_text(self.path, "r") as fh:
            for line_no, line in enumerate(fh, start=1):
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                    raw = record["raw"]
                    received_at = datetime.fromisoformat(record["received_at"])
                    session = int(record.get("session", 0))
                except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                    raise ValueError(f"{self.path}:{line_no}: bad recording line ({exc})") from exc

                if self.speed > 0 and previous is not None:
                    gap_s = (received_at - previous).total_seconds() / self.speed
                    if gap_s > 0:
                        await asyncio.sleep(gap_s)
                elif count % YIELD_EVERY == 0:
                    await asyncio.sleep(0)
                previous = received_at
                count += 1
                yield Frame(raw, received_at, session)
        log.info("replay finished: %d message(s) from %s", count, self.path)
