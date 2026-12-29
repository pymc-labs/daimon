"""A secret DMed to a watch's owner names the watch as they know it and the server, never an id."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from types import SimpleNamespace as NS
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.adapters.mcp.tools import watches as tool
from daimon.core.config import DirectMessagePolicy


@asynccontextmanager
async def _cm(value: Any) -> AsyncIterator[Any]:
    yield value


@pytest.mark.parametrize(
    ("instructions", "phrase"),
    [
        ("Tell me when the  pricing page changes", 'watch "Tell me when the pricing page changes"'),
        ("", "your watch"),
    ],
)
async def test_the_signing_key_message_names_the_watch_and_the_server(
    monkeypatch: pytest.MonkeyPatch, instructions: str, phrase: str
) -> None:
    dm = NS(send=AsyncMock())
    member = MagicMock(bot=False, roles=[], create_dm=AsyncMock(return_value=dm))
    guild = MagicMock(fetch_member=AsyncMock(return_value=member))
    guild.name = "Acme"
    client = MagicMock(fetch_guild=AsyncMock(return_value=guild))
    monkeypatch.setattr(tool, "rest_client", MagicMock(return_value=_cm(client)))
    monkeypatch.setattr(tool, "_require_bot_token", MagicMock(return_value="token"))
    monkeypatch.setattr(tool, "require_dm_recipient_allowed", AsyncMock())
    monkeypatch.setattr(tool, "require_dm_grant", AsyncMock())
    tenant_id = uuid.uuid4()
    runtime = NS(
        settings=NS(direct_message_policies={tenant_id: DirectMessagePolicy(mode="members")})
    )
    auth = NS(external_id="7")
    watch = NS(
        id=uuid.uuid4(),
        tenant_id=tenant_id,
        owner_external_id="555",
        instructions=instructions,
        page_id="page-1",
    )

    await tool.private_key_delivery(runtime, auth, watch, key_id="k1", key="secret")  # type: ignore[arg-type]

    said = dm.send.await_args.args[0]
    assert said.startswith(f"Page signing key for {phrase}, page page-1 in Acme:\n"), said
    assert "key=secret" in said and str(watch.id) not in said, "no watch id"
