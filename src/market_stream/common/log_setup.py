"""Process-wide logging configuration (UTC timestamps)."""

from __future__ import annotations

import logging
import time


def setup_logging(level: str) -> None:
    formatter = logging.Formatter(
        fmt="%(asctime)s.%(msecs)03dZ %(levelname)-7s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    formatter.converter = time.gmtime
    handler = logging.StreamHandler()
    handler.setFormatter(formatter)

    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level.upper())
    # websockets logs every frame at DEBUG; keep it quiet unless something breaks.
    logging.getLogger("websockets").setLevel(logging.WARNING)
