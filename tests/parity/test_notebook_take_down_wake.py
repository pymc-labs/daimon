"""The wake that tells a chat an Undo's result, delivered by each chat adapter's own dispatch
(`discord.continuation_dispatch`, `slack.continuation_dispatch`, and the shared ladder Teams
uses).

Real here: Postgres, the one teller (`take_down.chat_teller`) and the wake queue, the shared
ladder and the real decision for a `job_finished` wake. Faked: the provider lookup of the
target agent, the chat's thread and the agent turn itself (`run_follow_up` records the message
the agent would be started with). So it proves a take-down result reaches each adapter's
follow-up once, with its words; what the agent then says, and how it looks, is checked by hand.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, get_args
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord import continuation_dispatch as discord_dispatch
from daimon.adapters.slack import continuation_dispatch as slack_dispatch
from daimon.core.continuity import continuation
from daimon.core.continuity import dispatch as core_dispatch
from daimon.core.ids import ChangeId, ChatPlatform, TenantId
from daimon.core.notebooks import take_down as td
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 12, 9, 4, 0, tzinfo=UTC)


@pytest.mark.parametrize("platform", get_args(ChatPlatform))
async def test_a_take_down_result_reaches_the_adapters_follow_up_once(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    platform: ChatPlatform,
) -> None:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord" if platform == "teams" else platform)
    place = td.Place(
        platform=platform, parent_channel_id="parent", thread_id="42", account_id=uuid.uuid4(),
        user_id="user", agent_ma_id="agent", agent_name="target",
    )  # fmt: skip
    claim = ChangeId(uuid.uuid4())
    tell = td.chat_teller(db_session_factory, now=lambda: NOW)
    for _ in range(2):  # a second delivery of one claim queues nothing
        await tell(TenantId(tenant.id), claim, place, td.WORDS["removed"])

    seeds: list[str] = []

    async def run(row: Any, seed: Any) -> None:
        # Discord passes the decision, Slack and the shared ladder the seed text.
        seeds.append(getattr(seed, "seed_user_message", seed))

    async def none(*_a: Any, **_k: Any) -> None:
        return None

    async def live(*_a: Any, **_k: Any) -> Any:
        return SimpleNamespace(active_turn_message_id=None)

    async def protection(*_a: Any, **_k: Any) -> Any:
        return SimpleNamespace(may_post=True, value="protected")

    async def may_post() -> bool:
        return True

    monkeypatch.setattr(continuation, "get_setup_agent", AsyncMock(return_value=SimpleNamespace()))
    monkeypatch.setattr(continuation, "require_anthropic_allowed", lambda: None)
    module = {"discord": discord_dispatch, "slack": slack_dispatch, "teams": core_dispatch}[
        platform
    ]
    for name, value in (
        ("_latest_human_message_at", none),
        ("get_live_thread_session", live),
        ("protection_state", protection),
    ):
        monkeypatch.setattr(module, name, value, raising=False)
    monkeypatch.setattr(core_dispatch, "get_live_thread_session", live, raising=False)
    monkeypatch.setattr(core_dispatch, "protection_state", protection, raising=False)
    kwargs: dict[str, Any] = {"tenant_id": tenant.id, "run_follow_up": run}
    if platform == "discord":
        thread = MagicMock(spec=discord.Thread)
        thread.id = 42
        kwargs.update(thread=thread, may_post=may_post, now=lambda: NOW)
        args: list[Any] = [db_session_factory, MagicMock()]
    elif platform == "slack":
        kwargs.update(channel="parent", thread_id="42", active_turn=False, now=lambda: NOW)
        args = [db_session_factory, MagicMock(), SimpleNamespace(chat_postMessage=AsyncMock())]
    else:
        kwargs.update(
            platform="teams", thread_id="42", post_notice=none,
            latest_user_message_at=none, dispatch_errors=(ValueError,), now=lambda: NOW,
        )  # fmt: skip
        args = [db_session_factory, MagicMock()]
    for _ in range(2):
        await module.dispatch_pending_continuations(*args, **kwargs)

    assert len(seeds) == 1, "delivered once however many passes"
    assert td.WORDS["removed"] in seeds[0]
    key = uuid.uuid5(uuid.NAMESPACE_URL, f"take_down:{claim}")
    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None and row.reason == "job_finished" and row.status == "delivered"
