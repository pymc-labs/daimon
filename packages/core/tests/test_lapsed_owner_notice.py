"""The DM that says a routine paused for a lost role names the server on Discord."""

from __future__ import annotations

import uuid
from types import SimpleNamespace as NS
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
from daimon.core.fire.run import (
    FireDeps,
    _tell_lapsed_owner,  # pyright: ignore[reportPrivateUsage]  # the DM's one seam
)
from daimon.core.stores.domain import Platform
from daimon.testing.factories import make_tenant
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.parametrize(("platform", "named"), [("discord", "Acme"), ("slack", None)])
async def test_the_lapsed_role_card_is_asked_for_with_the_server(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    platform: Platform,
    named: str | None,
) -> None:
    tenant = await make_tenant(db_session, platform=platform, workspace_id="555")
    await db_session.commit()
    asked: list[tuple[SecretStr, str]] = []

    async def server_name(token: SecretStr, guild_id: str) -> str | None:
        asked.append((token, guild_id))
        return "Acme"

    deps = cast(
        FireDeps,
        NS(
            sm=db_session_factory,
            reads=NS(dm_open=AsyncMock(return_value=True), settings=None),
            send_dm=AsyncMock(),
            settings=NS(discord=NS(bot_token=SecretStr("token"))),
            server_name=server_name,
        ),
    )
    subject = cast(Any, NS(created_by_user_id="1", tenant_id=tenant.id, id=uuid.uuid4()))
    store = NS(lapsed_role_card=AsyncMock(return_value=("Paused", "Ask an admin.")))

    await _tell_lapsed_owner(deps, subject, cast(Any, store), platform)

    store.lapsed_role_card.assert_awaited_once_with(named)
    assert [guild for _, guild in asked] == (["555"] if named else []), "only Discord is asked"
    cast(AsyncMock, deps.send_dm).assert_awaited_once_with("1", "Paused", "Ask an admin.")
