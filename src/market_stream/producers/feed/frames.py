"""One raw message from the feed, as the live client and the replayer both yield it."""

from __future__ import annotations

from datetime import datetime
from typing import NamedTuple


class Frame(NamedTuple):
    raw: str | bytes
    received_at: datetime  # UTC, when our process received it
    session: int  # epoch ms when the delivering WebSocket connection opened; 0 = unknown
