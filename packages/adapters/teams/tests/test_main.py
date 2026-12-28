"""``__main__``: the adapter only boots when Teams settings exist, and stops cleanly."""

from __future__ import annotations

import asyncio
import signal
from unittest.mock import MagicMock, patch

import pytest
import uvicorn
from daimon.adapters.teams.__main__ import _Server, main  # pyright: ignore[reportPrivateUsage]
from fastapi import FastAPI


async def test_main_exits_cleanly_without_teams_settings() -> None:
    settings = MagicMock()
    settings.teams = None
    with (
        patch("daimon.adapters.teams.__main__.load_settings", return_value=settings),
        pytest.raises(SystemExit) as exc,
    ):
        await main()
    assert exc.value.code == 0


async def test_main_requires_crypto_keys_for_token_decryption() -> None:
    settings = MagicMock()
    settings.crypto.keys = ()
    with (
        patch("daimon.adapters.teams.__main__.load_settings", return_value=settings),
        pytest.raises(SystemExit) as exc,
    ):
        await main()
    assert exc.value.code == 1


@pytest.mark.timeout(30)
async def test_serve_returns_after_a_stop_signal() -> None:
    """The cleanup after `serve` runs only then: uvicorn raises its own signals again."""
    raised: list[int] = []
    before = signal.signal(signal.SIGTERM, lambda sig, _frame: raised.append(sig))
    try:
        server = _Server(uvicorn.Config(FastAPI(), port=0, log_config=None))
        serving = asyncio.create_task(server.serve())
        while not server.started:
            await asyncio.sleep(0)
        signal.raise_signal(signal.SIGTERM)
        await serving
    finally:
        signal.signal(signal.SIGTERM, before)
    assert raised == [], "the signal reached the process, which ends it before the runtime closes"
