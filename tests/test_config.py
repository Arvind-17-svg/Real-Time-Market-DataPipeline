from __future__ import annotations

import pytest
from pydantic import ValidationError

from market_stream.config import Settings


def test_products_from_comma_separated_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PRODUCTS", " BTC-USD, ETH-USD ,,")
    assert Settings(_env_file=None).products == ["BTC-USD", "ETH-USD"]


def test_empty_products_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PRODUCTS", " , ")
    with pytest.raises(ValidationError):
        Settings(_env_file=None)


def test_backoff_initial_must_not_exceed_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FEED_BACKOFF_INITIAL_S", "60")
    with pytest.raises(ValidationError):
        Settings(_env_file=None)
