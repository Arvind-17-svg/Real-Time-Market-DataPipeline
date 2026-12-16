"""SIGINT/SIGTERM handling (design rule 9).

- `ShutdownSignal`: for synchronous poll loops (consumers). Check `.requested` each
  iteration, then finish the batch, commit and close.
- `cancel_on_signals`: for asyncio processes (the feed producer). Cancels the main task;
  its `finally` block flushes and closes.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import threading
from types import FrameType

log = logging.getLogger(__name__)

SIGNALS = (signal.SIGINT, signal.SIGTERM)


class ShutdownSignal:
    def __init__(self) -> None:
        self._event = threading.Event()

    def install(self) -> ShutdownSignal:
        for sig in SIGNALS:
            signal.signal(sig, self._handle)
        return self

    def _handle(self, signum: int, _frame: FrameType | None) -> None:
        if self._event.is_set():
            log.warning("%s received again; already shutting down", signal.Signals(signum).name)
            return
        log.info("%s received; shutting down after the current batch", signal.Signals(signum).name)
        self._event.set()

    @property
    def requested(self) -> bool:
        return self._event.is_set()

    def wait(self, timeout_s: float) -> bool:
        return self._event.wait(timeout_s)


def cancel_on_signals(task: asyncio.Task[object]) -> None:
    loop = asyncio.get_running_loop()

    def _on_signal(sig: signal.Signals) -> None:
        if task.cancelling():
            log.warning("%s received again; already shutting down", sig.name)
            return
        log.info("%s received; shutting down", sig.name)
        task.cancel()

    for sig in SIGNALS:
        loop.add_signal_handler(sig, _on_signal, sig)
