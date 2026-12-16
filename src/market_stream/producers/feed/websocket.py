"""WebSocket transport: connect, subscribe, stream raw messages, reconnect forever.

Knows nothing about message contents; the subscribe payload comes from the adapter.
Coinbase disconnects clients that do not subscribe within 5 seconds, so the subscribe
message is sent immediately after the handshake.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime

from websockets.asyncio.client import connect
from websockets.exceptions import InvalidURI, WebSocketException

from market_stream.producers.feed.frames import Frame

log = logging.getLogger(__name__)

MAX_MESSAGE_BYTES = 4 * 1024 * 1024


def backoff_delay(
    attempt: int, initial_s: float, cap_s: float, rng: random.Random | None = None
) -> float:
    """Exponential backoff with "equal jitter": uniform in [ceiling/2, ceiling].

    ceiling = min(cap, initial * 2**attempt), so the delay never exceeds the cap and
    never collapses to zero (which would hammer the exchange after an outage).
    """
    ceiling = min(cap_s, initial_s * 2 ** min(attempt, 32))
    return (rng or random).uniform(ceiling / 2, ceiling)


class FeedClient:
    def __init__(
        self,
        url: str,
        subscribe_message: str,
        *,
        open_timeout_s: float,
        backoff_initial_s: float,
        backoff_max_s: float,
        debug_disconnect_s: float = 0.0,
    ) -> None:
        self._url = url
        self._subscribe_message = subscribe_message
        self._open_timeout_s = open_timeout_s
        self._backoff_initial_s = backoff_initial_s
        self._backoff_max_s = backoff_max_s
        self._debug_disconnect_s = debug_disconnect_s
        self.disconnects = 0
        self.reconnects = 0

    async def messages(self) -> AsyncIterator[Frame]:
        """Yield frames forever, reconnecting as needed. Each connection gets a new
        session id (its open time in epoch ms), so downstream can tell reconnects apart."""
        attempt = 0
        while True:
            reason = "closed by server"
            try:
                async with connect(
                    self._url,
                    open_timeout=self._open_timeout_s,
                    max_size=MAX_MESSAGE_BYTES,
                ) as ws:
                    await ws.send(self._subscribe_message)
                    if self.disconnects:
                        self.reconnects += 1
                        log.info("reconnected to %s (reconnect #%d)", self._url, self.reconnects)
                    else:
                        log.info("connected to %s", self._url)
                    connected_at = time.monotonic()
                    session = int(datetime.now(UTC).timestamp() * 1000)

                    async for raw in ws:
                        attempt = 0  # a message arrived: the connection is healthy
                        yield Frame(raw, datetime.now(UTC), session)
                        if (
                            self._debug_disconnect_s
                            and time.monotonic() - connected_at >= self._debug_disconnect_s
                        ):
                            reason = "forced by FEED_DEBUG_DISCONNECT_S"
                            await ws.close()
                            break
            except InvalidURI:
                raise  # configuration error: retrying will not help
            except (WebSocketException, OSError, TimeoutError) as exc:
                reason = f"{type(exc).__name__}: {exc}"

            self.disconnects += 1
            delay = backoff_delay(attempt, self._backoff_initial_s, self._backoff_max_s)
            attempt += 1
            log.warning(
                "disconnect #%d (%s); reconnecting in %.1fs", self.disconnects, reason, delay
            )
            await asyncio.sleep(delay)
