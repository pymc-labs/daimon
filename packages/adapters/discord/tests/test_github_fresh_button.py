"""The "Start fresh without repos" button, driven through its real `callback` and real Postgres.

The card is not a reply, so the button carries the refused message's place and id, and the
press runs that message again. In a shared conversation (whose owner is no person) the person
who wrote the refused message may press; someone else may not.
"""

from __future__ import annotations

import re
import uuid
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.github_fresh_button import (
    CUSTOM_ID_TEMPLATE,
    GithubFreshButton,
    fresh_without_repos_view,
)
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    make_thread_session,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_GUILD = "700000011"
_PARENT = 111111111111111111
_THREAD = 222222222222222222
_REFUSED = 333333333333333333
_AUTHOR = 42
_OTHER = 43


def _interaction(
    sessionmaker: async_sessionmaker[AsyncSession], *, presser: int
) -> tuple[MagicMock, list[Any]]:
    refused = SimpleNamespace(author=SimpleNamespace(id=_AUTHOR), content="what changed?")
    parent = MagicMock(spec=discord.TextChannel)
    parent.fetch_message = AsyncMock(return_value=refused)
    thread = MagicMock(spec=discord.Thread)
    thread.id = _THREAD
    thread.parent_id = _PARENT
    spawned: list[Any] = []
    bot = SimpleNamespace(
        runtime=SimpleNamespace(sessionmaker=sessionmaker),
        get_channel=lambda channel_id: parent if channel_id == _PARENT else None,
        fetch_channel=AsyncMock(side_effect=discord.NotFound(MagicMock(status=404), "gone")),
        _spawn=spawned.append,
        dispatch_continuations_in_thread=MagicMock(return_value="dispatch"),
    )
    interaction = MagicMock()
    interaction.client = bot
    interaction.guild = SimpleNamespace(id=int(_GUILD))
    interaction.channel = thread
    interaction.user = SimpleNamespace(id=presser)
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()
    interaction.message.edit = AsyncMock()
    return interaction, spawned


def _button(mapping_id: uuid.UUID) -> GithubFreshButton:
    view = fresh_without_repos_view(mapping_id, channel_id=_PARENT, message_id=_REFUSED)
    item = view.children[0]
    assert isinstance(item, GithubFreshButton)
    custom_id = item.item.custom_id
    assert custom_id is not None and len(custom_id) <= 100
    match = re.fullmatch(CUSTOM_ID_TEMPLATE, custom_id)
    assert match is not None, "the posted id is the one the dispatcher matches"
    return GithubFreshButton(
        mapping_id=match["mapping_id"],
        channel_id=match["channel_id"],
        message_id=match["message_id"],
    )


@pytest.mark.parametrize("presser", [_AUTHOR, _OTHER], ids=["wrote-it", "someone-else"])
async def test_a_press_in_a_shared_conversation_runs_the_refused_message_again(
    presser: int,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id=_GUILD)
    shared_owner = await make_account(db_session, tenant=tenant)
    for external_id in (_AUTHOR, _OTHER):
        await make_platform_principal(
            db_session, platform="discord", external_id=str(external_id), tenant=tenant
        )
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=shared_owner,
        thread_id=str(_THREAD),
        ma_agent_id="agent_1",
    )
    await db_session.commit()
    interaction, spawned = _interaction(db_session_factory, presser=presser)

    await _button(row.id).callback(interaction)

    async with db_session_factory() as session:
        queued = await get_continuation(
            session, idempotency_key=uuid.uuid5(row.id, "start-fresh-without-repos")
        )
    if presser == _AUTHOR:
        assert queued is not None and queued.requested_work == "what changed?"
        assert spawned == ["dispatch"]
        interaction.message.edit.assert_awaited_once_with(view=None)
    else:
        assert queued is None and spawned == []
        sent = interaction.followup.send.await_args
        assert sent is not None and "moved on" in sent.kwargs["embed"].description
