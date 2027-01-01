"""`/dm-me` and later DM turns answer to the source channel's budget.

Admission, the live role lookup and the DM store are patched on the module.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import anthropic
import httpx
import pytest
from daimon.adapters.slack import direct_messages as dm_module
from daimon.adapters.slack.blockkit import ERROR_COLOR, NEUTRAL_COLOR
from daimon.adapters.slack.runtime import new_dm_bursts
from daimon.core.authz import AgentRef, Place, Surface, build_subject
from daimon.core.direct_messages import (
    COLD_DM_START_LOST,
    ColdDmNotices,
    DirectMessageReply,
    start_cold_dm,
)
from daimon.core.errors import TurnError
from daimon.core.native_admins import GroupMembersCache
from daimon.core.output_runtime import ArtifactOutputRuntime
from daimon.core.scope import ResolvedConfig
from daimon.core.stores.direct_messages import DirectMessageRow, set_dm_enabled
from daimon.core.stores.dm_access import set_grant
from daimon.core.stores.domain import Role
from daimon.core.turn.admission import Admission, AdmissionGrant
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import AdmissionDenied
from daimon.testing.factories import (
    make_account,
    make_dm_conversation,
    make_platform_principal,
    make_tenant,
)
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.stopped_clock import stopped_clock
from daimon.testing.turn_fakes import deps_for
from daimon.testing.turn_router import turn_events
from mux.contracts.ids import Page, ResourceRef
from mux.errors import ProviderError
from mux.testing.drivers.anthropic.ma import sse_response
from pydantic import SecretStr
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import shown_text
from .harness import make_orchestrate_app, streaming_that_never_ends

_TEAM = "T_DM_BUDGET"
_CHANNEL = "C_SOURCE"


def _said(text: str) -> SimpleNamespace:
    """A finished private answer with no saved files."""
    return SimpleNamespace(text=text, outputs=None)


_dm_conversation = partial(
    make_dm_conversation, external_user_id="U1", workspace_id=_TEAM, source_channel_id=_CHANNEL
)


@pytest.fixture(autouse=True)
def _answer_each_dm_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """The default quiet gap is 3 s, and a test that is not about bursts waited it out.
    `_burst_setup` sets its own gap after this runs."""
    monkeypatch.setattr(dm_module, "debounce_seconds", AsyncMock(return_value=0.0))


@pytest.mark.parametrize(
    ("role", "action", "expected"),
    [
        (Role.USER, "enable", "Only a workspace admin can turn Daimon DMs on or off here."),
        (Role.ADMIN, "enable", "Daimon DMs are on for this workspace."),
        (Role.ADMIN, "disable", "Daimon DMs are off for this workspace."),
    ],
)
async def test_dm_policy_replies_use_workspace_words(
    monkeypatch: pytest.MonkeyPatch, role: Role, action: str, expected: str
) -> None:
    client = MagicMock()
    client.reactions_add = client.reactions_remove = AsyncMock()
    client.chat_postEphemeral = AsyncMock()
    monkeypatch.setattr(dm_module, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(dm_module, "_live_role", AsyncMock(return_value=role))
    save = AsyncMock()
    monkeypatch.setattr(dm_module, "set_dms", save)
    runtime = MagicMock()
    await dm_module.handle_dm_command(
        runtime,
        {"team_id": _TEAM, "user_id": "U1", "channel_id": _CHANNEL, "text": action},
    )
    sent = client.chat_postEphemeral.await_args.kwargs
    assert shown_text(sent) == expected
    colour = sent["attachments"][0]["color"]
    assert colour == (ERROR_COLOR if role is Role.USER else NEUTRAL_COLOR)
    assert save.await_count == (1 if role is Role.ADMIN else 0)


async def test_reply_in_dm_thread_stays_in_that_thread(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id=_TEAM)
        account = await make_account(session, tenant=tenant)
        await _dm_conversation(
            session, tenant=tenant, account_id=account.id, route_key=f"{_TEAM}:D_THREAD"
        )
    client = MagicMock()
    client.reactions_add = client.reactions_remove = AsyncMock()
    client.chat_postMessage = AsyncMock(return_value={"ok": True, "ts": "3.1"})
    monkeypatch.setattr(dm_module, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(dm_module, "_live_role", AsyncMock(return_value=Role.USER))
    monkeypatch.setattr(dm_module, "reply_to_dm_result", AsyncMock(return_value=_said("A" * 7001)))
    runtime = MagicMock()
    runtime.dm_bursts = new_dm_bursts()
    runtime.sessionmaker = db_session_factory
    runtime.settings.agent_identity.enabled = False

    await dm_module.handle_direct_message(
        runtime,
        {
            "type": "message",
            "channel_type": "im",
            "channel": "D_THREAD",
            "user": "U1",
            "ts": "2.1",
            "thread_ts": "1.1",
            "text": "follow-up in the thread",
        },
        team_id=_TEAM,
    )

    assert client.chat_postMessage.await_count == 3
    assert all(
        call.kwargs["thread_ts"] == "1.1" for call in client.chat_postMessage.await_args_list
    )


async def test_error_in_dm_thread_stays_in_that_thread(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id=_TEAM)
        account = await make_account(session, tenant=tenant)
        await _dm_conversation(
            session, tenant=tenant, account_id=account.id, route_key=f"{_TEAM}:D_THREAD_ERROR"
        )
    client = MagicMock()
    client.reactions_add = client.reactions_remove = AsyncMock()
    client.chat_postMessage = AsyncMock()
    monkeypatch.setattr(dm_module, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(dm_module, "_live_role", AsyncMock(return_value=Role.USER))
    monkeypatch.setattr(
        dm_module,
        "reply_to_dm_result",
        AsyncMock(side_effect=AdmissionDenied(reason="channel_budget_exceeded")),
    )
    runtime = MagicMock()
    runtime.dm_bursts = new_dm_bursts()
    runtime.sessionmaker = db_session_factory

    await dm_module.handle_direct_message(
        runtime,
        {
            "type": "message",
            "channel_type": "im",
            "channel": "D_THREAD_ERROR",
            "user": "U1",
            "ts": "2.1",
            "thread_ts": "1.1",
            "text": "follow-up in the thread",
        },
        team_id=_TEAM,
    )

    assert client.chat_postMessage.await_args.kwargs["thread_ts"] == "1.1"


async def test_lost_first_dm_notice_stays_in_that_thread() -> None:
    runtime = MagicMock()
    runtime.dm_bursts = new_dm_bursts()
    client = MagicMock()
    client.chat_postMessage = AsyncMock()
    key = (_TEAM, "D_THREAD", "U1")
    burst = runtime.dm_bursts.open(key, {"ts": "2.1", "text": "first"})

    await dm_module._tell_lost_cold_start(  # pyright: ignore[reportPrivateUsage]
        runtime, client, key, burst=burst, thread={"thread_ts": "1.1"}
    )

    sent = client.chat_postMessage.await_args.kwargs
    assert sent["thread_ts"] == "1.1"
    assert shown_text(sent) == COLD_DM_START_LOST


@pytest.mark.parametrize("over_budget", [True, False])
async def test_dm_admits_and_records_the_channel_it_ran_in(
    monkeypatch: pytest.MonkeyPatch, over_budget: bool
) -> None:
    admitted: list[dict[str, Any]] = []

    async def admit(deps: object, **kwargs: Any) -> MagicMock:
        admitted.append(kwargs)
        if over_budget:
            raise AdmissionDenied(reason="channel_budget_exceeded")
        return MagicMock(source_sealed=False, source_shared=False)

    client = MagicMock()
    client.reactions_add = client.reactions_remove = AsyncMock()
    client.conversations_history = AsyncMock(return_value={"messages": []})
    client.conversations_open = AsyncMock(return_value={"channel": {"id": "D_NEW"}})
    client.chat_postMessage = AsyncMock()
    client.chat_postEphemeral = AsyncMock()
    monkeypatch.setattr(dm_module, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(dm_module, "_live_role", AsyncMock(return_value=Role.USER))
    monkeypatch.setattr(dm_module, "require_dm_enabled", AsyncMock())
    monkeypatch.setattr(dm_module, "sealed_channel_ids", AsyncMock(return_value=frozenset()))
    monkeypatch.setattr(dm_module, "admit", admit)
    start_dm = AsyncMock()
    monkeypatch.setattr(dm_module, "start_dm", start_dm)

    await dm_module.handle_dm_command(
        MagicMock(), {"team_id": _TEAM, "user_id": "U1", "channel_id": _CHANNEL, "text": ""}
    )

    (call,) = admitted
    assert (call["is_dm"], call["dm_source_channel_id"]) == (True, _CHANNEL), (
        "admitted against the channel /dm-me ran in"
    )
    reply = shown_text(client.chat_postEphemeral.await_args.kwargs)
    if over_budget:
        assert reply.startswith("The channel budget for this conversation is used up."), reply
        client.conversations_open.assert_not_awaited()
        start_dm.assert_not_awaited()
    else:
        assert reply == "Ready in your DMs.", "a channel within its budget opens the DM"
        assert start_dm.await_args.kwargs["source_channel_id"] == _CHANNEL, (
            "the DM records its source channel"
        )


async def test_a_later_dm_turn_over_its_source_budget_tells_the_member(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id=_TEAM)
        account = await make_account(session, tenant=tenant)
        await _dm_conversation(
            session, tenant=tenant, account_id=account.id, route_key=f"{_TEAM}:D1"
        )
    client = MagicMock()
    client.reactions_add = client.reactions_remove = AsyncMock()
    client.chat_postMessage = AsyncMock()
    monkeypatch.setattr(dm_module, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(dm_module, "_live_role", AsyncMock(return_value=Role.USER))
    monkeypatch.setattr(
        dm_module,
        "reply_to_dm_result",
        AsyncMock(side_effect=AdmissionDenied(reason="channel_budget_exceeded")),
    )
    runtime = MagicMock()
    runtime.dm_bursts = new_dm_bursts()
    runtime.sessionmaker = db_session_factory
    event = {"type": "message", "channel_type": "im", "channel": "D1", "user": "U1"}

    await dm_module.handle_direct_message(
        runtime, {**event, "ts": "1.1", "text": "hi"}, team_id=_TEAM
    )

    reply = shown_text(client.chat_postMessage.await_args.kwargs)
    assert reply.startswith("The channel budget for this conversation is used up."), reply
    assert "thread_ts" not in client.chat_postMessage.await_args.kwargs


@pytest.mark.parametrize("excluded", [True, False])
async def test_dm_uses_ordinary_identity_when_excluded_or_lookup_fails(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    excluded: bool,
) -> None:
    from daimon.testing.db import fail_agent_checkout
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id=_TEAM)
        account = await make_account(session, tenant=tenant)
        await _dm_conversation(
            session, tenant=tenant, account_id=account.id, route_key=f"{_TEAM}:D2"
        )
    client = MagicMock()
    client.reactions_add = client.reactions_remove = AsyncMock()
    client.chat_postMessage = AsyncMock()
    monkeypatch.setattr(dm_module, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(dm_module, "_live_role", AsyncMock(return_value=Role.USER))
    find_agent = AsyncMock(wraps=dm_module.find_agent_by_daimon_tag)
    monkeypatch.setattr(dm_module, "find_agent_by_daimon_tag", find_agent)
    monkeypatch.setattr(dm_module, "debounce_seconds", AsyncMock(return_value=0))
    checkouts = fail_agent_checkout(monkeypatch, "list", PoolTimeoutError())

    async def reply(*_args: Any, **kwargs: Any) -> SimpleNamespace:
        await kwargs["on_agent"]("analyst")
        return _said("done")

    monkeypatch.setattr(dm_module, "reply_to_dm_result", reply)
    runtime = MagicMock()
    runtime.dm_bursts = new_dm_bursts()
    runtime.sessionmaker = db_session_factory
    runtime.settings.agent_identity.enabled = True
    runtime.anthropic = None
    runtime.settings.agent_identity.excluded_slack_team_ids = [_TEAM] if excluded else []
    await dm_module.handle_direct_message(
        runtime,
        {
            "type": "message",
            "channel_type": "im",
            "channel": "D2",
            "user": "U1",
            "ts": "1.1",
            "text": "hi",
        },
        team_id=_TEAM,
    )
    if excluded:
        find_agent.assert_not_awaited()
        assert checkouts == []
    else:
        find_agent.assert_awaited_once()
        assert checkouts == ["list"]
    client.chat_postMessage.assert_awaited_once()
    kwargs = client.chat_postMessage.await_args.kwargs
    assert kwargs["text"] == "done"
    assert "username" not in kwargs and "icon_url" not in kwargs


async def test_a_failed_dm_turn_never_shows_the_provider_text(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A turn error carrying a provider body is shown as its cause lines and a Ref."""
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id=_TEAM)
        account = await make_account(session, tenant=tenant)
        await _dm_conversation(
            session, tenant=tenant, account_id=account.id, route_key=f"{_TEAM}:D_PROVIDER_ERROR"
        )
    leak = "see https://api.internal.example/v1?access_token=sk-ant-private-0000"
    provider_error = anthropic.APIStatusError(
        message=leak,
        response=httpx.Response(
            502, request=httpx.Request("POST", "https://api.anthropic.com"), text=leak
        ),
        body={"error": {"message": leak}},
    )
    client = MagicMock()
    client.reactions_add = client.reactions_remove = AsyncMock()
    client.chat_postMessage = AsyncMock()
    monkeypatch.setattr(dm_module, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(dm_module, "_live_role", AsyncMock(return_value=Role.USER))
    monkeypatch.setattr(
        dm_module,
        "reply_to_dm_result",
        AsyncMock(side_effect=TurnError(kind="upstream", cause=provider_error)),
    )
    runtime = MagicMock()
    runtime.dm_bursts = new_dm_bursts()
    runtime.sessionmaker = db_session_factory

    await dm_module.handle_direct_message(
        runtime,
        {
            "type": "message",
            "channel_type": "im",
            "channel": "D_PROVIDER_ERROR",
            "user": "U1",
            "ts": "3.1",
            "text": "hello",
        },
        team_id=_TEAM,
    )

    text = shown_text(client.chat_postMessage.await_args.kwargs)
    assert text.startswith(
        "Daimon couldn't reach its AI service.\n\nTry again in a minute.\n\n_Ref "
    )
    for private in ("sk-ant", "access_token", "api.internal.example"):
        assert private not in text, private


@pytest.mark.parametrize(
    ("error", "words"),
    [
        (
            ProviderError("overloaded", retryable=True),
            "Daimon's AI service is busy.\n\nTry again in a minute.",
        ),
        (
            ProviderError("rate_limited", retryable=True, native_error_code="insufficient_quota"),
            "Daimon's account with its AI provider is out of credit.\n\nAsk whoever runs Daimon to top it up.",
        ),
    ],
    ids=["busy", "no credit"],
)
async def test_a_dm_the_ai_service_refuses_is_told_why(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    error: ProviderError,
    words: str,
) -> None:
    runtime, client, reply = await _burst_setup(db_session_factory, monkeypatch, 0)
    reply.side_effect = error
    await dm_module.handle_direct_message(runtime, _dm("hello", "3.1"), team_id=_TEAM)
    [notice] = _notices(client)
    assert notice.startswith(words)


async def _burst_setup(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    seconds: float,
) -> tuple[MagicMock, MagicMock, AsyncMock]:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id=_TEAM)
        account = await make_account(session, tenant=tenant)
        await _dm_conversation(
            session, tenant=tenant, account_id=account.id, route_key=f"{_TEAM}:D_BURST"
        )
    client = MagicMock()
    client.reactions_add = AsyncMock()
    client.reactions_remove = AsyncMock()
    client.chat_postMessage = AsyncMock(return_value={"ok": True, "ts": "9.1"})
    monkeypatch.setattr(dm_module, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(dm_module, "_live_role", AsyncMock(return_value=Role.USER))
    monkeypatch.setattr(dm_module, "debounce_seconds", AsyncMock(return_value=seconds))
    reply = AsyncMock(return_value=_said("done"))
    monkeypatch.setattr(dm_module, "reply_to_dm_result", reply)
    runtime = MagicMock()
    runtime.dm_bursts = new_dm_bursts()
    runtime.sessionmaker = db_session_factory
    runtime.settings.agent_identity.enabled = False
    return runtime, client, reply


def _dm(text: str, ts: str) -> dict[str, Any]:
    return {
        "type": "message",
        "channel_type": "im",
        "channel": "D_BURST",
        "user": "U1",
        "ts": ts,
        "text": text,
    }


def _marks(call: AsyncMock) -> list[str]:
    return [item.kwargs["timestamp"] for item in call.await_args_list]


@contextlib.asynccontextmanager
async def _first_held_at_its_mark(client: MagicMock) -> AsyncIterator[None]:
    """Hold the first message at its mark until the block ends.

    What the block sends joins that burst however long the lookups before the mark took,
    and the quiet gap then counts from the last message the block sent.
    """
    marked, release = asyncio.Event(), asyncio.Event()

    async def mark(**_: Any) -> None:
        if not marked.is_set():
            marked.set()
            await release.wait()

    client.reactions_add.side_effect = mark
    try:
        await asyncio.wait_for(marked.wait(), 5)
    except TimeoutError:
        raise AssertionError("the first message was never marked") from None
    try:
        yield
    finally:
        release.set()


async def test_a_burst_of_dms_is_one_turn_after_the_quiet_gap(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime, client, reply = await _burst_setup(db_session_factory, monkeypatch, 0.4)
    first = asyncio.create_task(
        dm_module.handle_direct_message(runtime, _dm("one", "1.1"), team_id=_TEAM)
    )
    async with _first_held_at_its_mark(client):
        await dm_module.handle_direct_message(runtime, _dm("two", "1.2"), team_id=_TEAM)
        assert _marks(client.reactions_add) == ["1.1", "1.2"], "marked as soon as each arrives"
    await asyncio.sleep(0.05)  # part of the quiet gap passes with nothing new
    reply.assert_not_awaited()
    await dm_module.handle_direct_message(runtime, _dm("three", "1.3"), team_id=_TEAM)
    await first
    reply.assert_awaited_once()
    kwargs = reply.await_args.kwargs
    assert kwargs["text"] == "one\n\ntwo\n\nthree"
    assert (kwargs["message_id"], kwargs["merged_message_ids"]) == ("1.1", ("1.2", "1.3"))
    assert sorted(_marks(client.reactions_remove)) == ["1.1", "1.2", "1.3"], (
        "cleared after the turn"
    )
    client.chat_postMessage.assert_awaited_once()


async def test_an_approval_reply_in_a_burst_is_its_own_turn_without_waiting(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime, client, reply = await _burst_setup(db_session_factory, monkeypatch, 5.0)

    async def send_burst() -> None:
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(
                dm_module.handle_direct_message(runtime, _dm("install it", "2.1"), team_id=_TEAM)
            )
            async with _first_held_at_its_mark(client):
                await dm_module.handle_direct_message(runtime, _dm("yes", "2.2"), team_id=_TEAM)

    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        await clock.finish(send_burst())  # The approval closes the window at once.
    assert [call.kwargs["text"] for call in reply.await_args_list] == ["install it", "yes"]


async def test_a_lone_approval_reply_is_never_held(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime, client, reply = await _burst_setup(db_session_factory, monkeypatch, 5.0)
    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        await clock.finish(
            dm_module.handle_direct_message(runtime, _dm("yes", "3.1"), team_id=_TEAM)
        )
    reply.assert_awaited_once()
    client.reactions_add.assert_not_awaited()


async def test_a_debounce_of_zero_answers_each_dm_at_once(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime, client, reply = await _burst_setup(db_session_factory, monkeypatch, 0)
    await dm_module.handle_direct_message(runtime, _dm("hello", "4.1"), team_id=_TEAM)
    await dm_module.handle_direct_message(runtime, _dm("again", "4.2"), team_id=_TEAM)
    assert [call.kwargs["text"] for call in reply.await_args_list] == ["hello", "again"]
    client.reactions_add.assert_not_awaited()


async def test_messages_sent_during_a_turn_are_answered_together_by_the_next(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nothing sent while a turn runs is refused: it is held, marked and merged."""
    runtime, client, reply = await _burst_setup(db_session_factory, monkeypatch, 0.05)
    gate, started = asyncio.Event(), asyncio.Event()

    async def first_waits(*args: Any, **kwargs: Any) -> SimpleNamespace:
        if reply.await_count == 1:
            started.set()
            await gate.wait()
        return _said("done")

    reply.side_effect = first_waits
    first = asyncio.create_task(
        dm_module.handle_direct_message(runtime, _dm("one", "10.1"), team_id=_TEAM)
    )
    await asyncio.wait_for(started.wait(), 5)
    await dm_module.handle_direct_message(runtime, _dm("two", "10.2"), team_id=_TEAM)
    await dm_module.handle_direct_message(runtime, _dm("three", "10.3"), team_id=_TEAM)
    assert _marks(client.reactions_add) == ["10.1", "10.2", "10.3"], "held while the turn runs"
    gate.set()
    await first
    assert [call.kwargs["text"] for call in reply.await_args_list] == ["one", "two\n\nthree"]
    assert reply.await_args.kwargs["merged_message_ids"] == ("10.3",)
    assert _marks(client.reactions_remove) == ["10.1", "10.2", "10.3"], "marks come off after it"
    assert client.chat_postMessage.await_count == 2, "each turn posts its answer"


@pytest.mark.parametrize(("next_name", "turns"), [("DAIMON", 1), ("other-agent", 2)])
async def test_private_ingress_steers_only_to_the_running_answer_name(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    next_name: str,
    turns: int,
) -> None:
    """The ingress uses the answer callback's name, including during a rename."""
    from daimon.core.scope import DeploymentDefault
    from daimon.core.turn import steering

    runtime, _client, reply = await _burst_setup(db_session_factory, monkeypatch, 3)
    runtime.deployment_default = DeploymentDefault(agent_name="daimon")
    entered, release = asyncio.Event(), asyncio.Event()
    offered: list[str] = []

    async def steer(text: str, _key: str, _media: Any) -> str:
        offered.append(text)
        return "processed"

    async def end() -> None:
        pass

    async def answering(*_args: Any, **kwargs: Any) -> SimpleNamespace:
        await kwargs["on_agent"]("daimon")
        current = steering.bind("U1", "session")
        assert current is not None
        current.open("session", steer, end)
        if reply.await_count == 1:
            entered.set()
            await release.wait()
        await steering.settle(current)
        return _said("done")

    reply.side_effect = answering
    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        first = asyncio.create_task(
            dm_module.handle_direct_message(runtime, _dm("yes", "12.1"), team_id=_TEAM)
        )
        await clock.finish(entered.wait())
        runtime.deployment_default = DeploymentDefault(agent_name=next_name)
        running = runtime.dm_bursts._open[(_TEAM, "D_BURST", "U1")]  # pyright: ignore[reportPrivateUsage]
        assert running.answer_identity is not None
        observed = await dm_module.current_dm_answer_name(
            runtime.sessionmaker,
            running.answer_identity,
            user_id="U1",
            default=runtime.deployment_default,
        )
        assert observed == next_name
        await clock.finish(
            dm_module.handle_direct_message(runtime, _dm("two", "12.2"), team_id=_TEAM)
        )
        release.set()
        await clock.advance(4)
        await clock.finish(first)
    assert reply.await_count == turns
    assert offered == (["two"] if turns == 1 else [])


async def test_a_group_queued_behind_a_turn_runs_on_the_role_read_when_it_starts(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime, _client, reply = await _burst_setup(db_session_factory, monkeypatch, 0.05)
    live = AsyncMock(return_value=Role.ADMIN)
    monkeypatch.setattr(dm_module, "_live_role", live)
    gate, started = asyncio.Event(), asyncio.Event()
    roles: list[Role] = []

    async def first_waits(*args: Any, **kwargs: Any) -> SimpleNamespace:
        roles.append((await kwargs["standing"]())[0])
        if reply.await_count == 1:
            started.set()
            await gate.wait()
        return _said("done")

    reply.side_effect = first_waits
    first = asyncio.create_task(
        dm_module.handle_direct_message(runtime, _dm("one", "11.1"), team_id=_TEAM)
    )
    await asyncio.wait_for(started.wait(), 5)
    await dm_module.handle_direct_message(runtime, _dm("two", "11.2"), team_id=_TEAM)
    live.return_value = Role.USER
    gate.set()
    await first
    assert roles == [Role.ADMIN, Role.USER]


def _slow_lookup(monkeypatch: pytest.MonkeyPatch, *, fails: bool = False) -> asyncio.Event:
    """Hold the conversation lookup until the returned event is set; then run it or fail."""
    real = dm_module._find_conversation
    release = asyncio.Event()

    async def lookup(*args: Any, **kwargs: Any) -> Any:
        await release.wait()
        if fails:
            raise OperationalError("SELECT", {}, Exception("connection lost"))
        return await real(*args, **kwargs)

    monkeypatch.setattr(
        dm_module, "_find_conversation", lookup
    )  # patch-ok: delay then pass through or raise
    return release


def _notices(client: MagicMock) -> list[str]:
    return [shown_text(call.kwargs) for call in client.chat_postMessage.await_args_list]


async def test_a_failed_turn_takes_the_eyes_off_the_burst(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A turn error is told once; every message held for it loses its mark."""
    runtime, client, reply = await _burst_setup(db_session_factory, monkeypatch, 0.2)
    reply.side_effect = AdmissionDenied(reason="channel_budget_exceeded")
    first = asyncio.create_task(
        dm_module.handle_direct_message(runtime, _dm("one", "5.1"), team_id=_TEAM)
    )
    async with _first_held_at_its_mark(client):
        await dm_module.handle_direct_message(runtime, _dm("two", "5.2"), team_id=_TEAM)
    await first
    assert len(_notices(client)) == 1, "one notice for the failed turn, no second one"
    assert dm_module._NOT_SENT not in _notices(client), "the failure's own notice tells it"  # pyright: ignore[reportPrivateUsage]
    assert sorted(_marks(client.reactions_remove)) == ["5.1", "5.2"], "both marks come off"


async def test_an_unhandled_error_tells_the_rest_of_the_burst_it_was_not_sent(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """An error no turn handles still answers every message taken in, then propagates."""
    # A wait no slow machine outruns before "yes" joins; "yes" ends it at once.
    runtime, client, reply = await _burst_setup(db_session_factory, monkeypatch, 5.0)
    reply.side_effect = RuntimeError("bug")
    first = asyncio.create_task(
        dm_module.handle_direct_message(runtime, _dm("one", "6.1"), team_id=_TEAM)
    )
    async with _first_held_at_its_mark(client):
        await dm_module.handle_direct_message(runtime, _dm("yes", "6.2"), team_id=_TEAM)
    with pytest.raises(RuntimeError):
        await first
    reply.assert_awaited_once()
    assert _notices(client) == [dm_module._NOT_SENT], "one notice for both messages"  # pyright: ignore[reportPrivateUsage]
    assert sorted(_marks(client.reactions_remove)) == ["6.1", "6.2"], "both marks come off"


async def test_a_failed_lookup_tells_the_whole_burst_once(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A message that joined during a failed lookup is covered by its notice."""
    runtime, client, reply = await _burst_setup(db_session_factory, monkeypatch, 5.0)
    release = _slow_lookup(monkeypatch, fails=True)
    first = asyncio.create_task(
        dm_module.handle_direct_message(runtime, _dm("one", "7.1"), team_id=_TEAM)
    )
    await asyncio.sleep(0.05)
    await dm_module.handle_direct_message(runtime, _dm("two", "7.2"), team_id=_TEAM)
    release.set()
    await first
    reply.assert_not_awaited()
    assert len(_notices(client)) == 1, "one error notice answers both"
    assert not runtime.dm_bursts.join((_TEAM, "D_BURST", "U1"), _dm("three", "7.3")), (
        "the burst is closed once its notice is sent"
    )


async def test_a_message_joining_a_burst_with_no_conversation_gets_the_one_notice(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The cold notice speaks for the whole burst; nothing is told it wasn't sent."""
    runtime, client, reply = await _burst_setup(db_session_factory, monkeypatch, 5.0)
    monkeypatch.setattr(dm_module, "_COLD_DM_NOTICES", ColdDmNotices())
    release = _slow_lookup(monkeypatch)
    first = asyncio.create_task(
        dm_module.handle_direct_message(
            runtime, {**_dm("one", "8.1"), "channel": "D_NONE"}, team_id=_TEAM
        )
    )
    await asyncio.sleep(0.05)
    await dm_module.handle_direct_message(
        runtime, {**_dm("two", "8.2"), "channel": "D_NONE"}, team_id=_TEAM
    )
    release.set()
    await first
    reply.assert_not_awaited()
    assert len(_notices(client)) == 1, "only the notice that there is nothing to continue"
    assert dm_module._NOT_SENT not in _notices(client)  # pyright: ignore[reportPrivateUsage]


async def test_with_the_wait_off_a_message_sent_during_the_lookup_gets_its_own_turn(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Off gives each message its own turn; one that joined meanwhile is only briefly marked."""
    runtime, client, reply = await _burst_setup(db_session_factory, monkeypatch, 0)
    release = _slow_lookup(monkeypatch)
    first = asyncio.create_task(
        dm_module.handle_direct_message(runtime, _dm("one", "9.1"), team_id=_TEAM)
    )
    await asyncio.sleep(0.05)
    await dm_module.handle_direct_message(runtime, _dm("two", "9.2"), team_id=_TEAM)
    release.set()
    await first
    assert [call.kwargs["text"] for call in reply.await_args_list] == ["one", "two"]
    assert _marks(client.reactions_add) == ["9.2"], "only the one that was held is marked"
    assert _marks(client.reactions_remove) == ["9.2"], "and its mark comes off"


class _SavedFiles:
    """A self-hosted session's saved files, through the neutral artifacts port."""

    def __init__(self) -> None:
        self.deleted: list[str] = []

    async def list(self, scope: Any, session: Any, *, page: Any) -> Page[Any]:
        ref = SimpleNamespace(id="out_1")
        report = SimpleNamespace(
            ref=ref,
            filename="report.csv",
            media_type="text/csv",
            size_bytes=3,
            max_download_bytes=None,
        )
        return Page[Any](data=() if self.deleted else (report,))

    async def download(self, scope: Any, ref: Any) -> AsyncIterator[bytes]:
        yield b"a,b"

    async def delete(self, scope: Any, ref: Any, *, key: str) -> None:
        self.deleted.append(ref.id)


@pytest.mark.parametrize("revoked", [None, "recipient_revoked", "source_sealed"])
async def test_a_dm_turn_takes_the_files_sent_and_delivers_the_files_saved(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    revoked: str | None,
) -> None:
    """A file-only message reaches the turn; a self-hosted turn's saved file is uploaded to
    the private chat through the shared sweep, unless access was revoked meanwhile."""
    from daimon.core.direct_messages import SEALED_SINCE_MESSAGE, DirectMessageAccessRevoked
    from daimon.core.dm_access import sealed_since
    from daimon.core.output_runtime import ArtifactOutputRuntime
    from mux.contracts.ids import ResourceRef

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id=_TEAM)
        account = await make_account(session, tenant=tenant)
        row = await _dm_conversation(
            session, tenant=tenant, account_id=account.id, route_key=f"{_TEAM}:D_FILES"
        )
    client = MagicMock()
    client.token = "xoxb-test"
    client.reactions_add = client.reactions_remove = AsyncMock()
    client.chat_postMessage = AsyncMock(return_value={"ok": True, "ts": "5.1"})
    client.files_upload_v2 = AsyncMock(return_value={"ok": True, "files": [{"id": "F1"}]})
    monkeypatch.setattr(dm_module, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(dm_module, "_live_role", AsyncMock(return_value=Role.USER))
    saved = _SavedFiles()
    run = ResourceRef(provider="selfhosted", kind="session", id="s1", account_scope_id="t")
    outputs = ArtifactOutputRuntime(saved, run, scope=MagicMock())  # type: ignore[arg-type]
    reply = AsyncMock(return_value=SimpleNamespace(text="done", outputs=outputs, conversation=row))
    monkeypatch.setattr(dm_module, "reply_to_dm_result", reply)
    check = AsyncMock(
        side_effect=DirectMessageAccessRevoked(revoked, message=sealed_since(row))
        if revoked
        else None
    )
    monkeypatch.setattr(dm_module, "require_dm_delivery", check)
    runtime = MagicMock()
    runtime.dm_bursts = new_dm_bursts()
    runtime.sessionmaker = db_session_factory
    runtime.settings.mcp.app_root_url = "https://mcp.example"
    runtime.settings.mcp.jwt_secret = SecretStr("secret")
    attached = {
        "id": "F9",
        "name": "notes.txt",
        "mimetype": "text/plain",
        "size": 4,
        "url_private": "https://files.slack.example/notes.txt",
    }
    await dm_module.handle_direct_message(
        runtime,
        {
            "type": "message",
            "channel_type": "im",
            "channel": "D_FILES",
            "user": "U1",
            "ts": "4.1",
            "text": "",
            "files": [attached],
        },
        team_id=_TEAM,
    )
    assert reply.await_args is not None
    sent = reply.await_args.kwargs
    assert [f.name for f in sent["workspace_files"]] == ["notes.txt"], "the file goes in"
    assert sent["history_notes"] == ["[attachment: notes.txt]"]
    assert "[attachment] `notes.txt`" in sent["prefix"], "any provider's model is handed a link"
    assert "https://mcp.example/slack/file/" in sent["prefix"]
    assert await sent["reseed_prefix"]() == sent["prefix"]
    check.assert_awaited()
    notices = [
        call.kwargs["attachments"]
        for call in client.chat_postMessage.await_args_list
        if "attachments" in call.kwargs
    ]
    closed = f"{SEALED_SINCE_MESSAGE}\n\nChannel: <#{_CHANNEL}>"
    assert notices == (
        [dm_module.notice_fields(closed)["attachments"]] if revoked == "source_sealed" else []
    )
    if revoked:
        client.files_upload_v2.assert_not_awaited()
        assert saved.deleted == [], "a refused file stays saved"
    else:
        upload = client.files_upload_v2.await_args.kwargs
        assert (upload["channel"], upload["thread_ts"]) == ("D_FILES", None), "in the chat"
        assert (upload["filename"], upload["content"]) == ("report.csv", b"a,b")
        assert saved.deleted == ["out_1"], "posted once, then cleared"


@dataclass
class _SlackChat:
    """A private chat with real rows, what Slack says of its person, and what reached them."""

    sessions: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    deps: TurnDeps
    admission: Admission
    client: MagicMock
    group: dict[str, Any]

    async def start(self, *, instead_of: str | None = None) -> DirectMessageRow:
        row = await start_cold_dm(
            self.deps, self.admission, tenant_id=self.tenant_id, workspace_id=_TEAM,
            platform="slack", route_key=f"{_TEAM}:D_FILES", channel_id="D_FILES",
            external_user_id="U1", expected_scope_id=instead_of,
        )  # fmt: skip
        assert row is not None, "the chat moved to this conversation"
        return row

    async def deliver(self, row: DirectMessageRow) -> tuple[int, list[str]]:
        """Send the files of an answer in `row`: how many went out, and what was said."""
        self.client.files_upload_v2 = AsyncMock(return_value={"ok": True, "files": [{"id": "F1"}]})
        self.client.chat_postMessage = AsyncMock(return_value={"ok": True, "ts": "5.1"})
        grant = AdmissionGrant(
            tenant_id=self.tenant_id,
            subject=build_subject(is_admin=False, platform_user_id="U1", verified_membership=True),
            surface=Surface.DM,
            turn_place=Place(),
            agent=AgentRef.of("daimon"),
            run_place=Place(),
            channel_id=row.channel_id,
            thread_id=row.scope_id,
            is_dm=True,
            cold_dm=True,
            human_invocation=True,
        )
        run = ResourceRef(provider="selfhosted", kind="session", id="s1", account_scope_id="t")
        outputs = ArtifactOutputRuntime(_SavedFiles(), run, scope=MagicMock())  # type: ignore[arg-type]
        answered = httpx.MockTransport(lambda _request: httpx.Response(200, json=self.group))
        async with httpx.AsyncClient(transport=answered) as http:
            await dm_module._deliver_files(  # pyright: ignore[reportPrivateUsage]
                MagicMock(
                    sessionmaker=self.sessions,
                    turn_deps=self.deps,
                    group_members=GroupMembersCache(),
                    http_client=http,
                ),
                self.client,
                DirectMessageReply(text="done", conversation=row, grant=grant, outputs=outputs),
                team_id=_TEAM,
                channel_id="D_FILES",
                thread={},
            )
        said = [shown_text(call.kwargs) for call in self.client.chat_postMessage.await_args_list]
        return self.client.files_upload_v2.await_count, said


@pytest.fixture
async def slack_chat(db_session_factory: async_sessionmaker[AsyncSession]) -> _SlackChat:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id=_TEAM)
        person = await make_platform_principal(
            session, platform="slack", external_id="U1", tenant=tenant
        )
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
    client = MagicMock(token="xoxb-test")
    client.users_info = AsyncMock(return_value={"user": {"id": "U1", "team_id": _TEAM}})
    return _SlackChat(
        db_session_factory,
        tenant.id,
        deps_for(None, db_session_factory),
        Admission(
            account_id=person.account_id,
            agent=ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
            environment=ma_environment(id="env_1", name="default", tenant_id=tenant.id),
            config=ResolvedConfig(agent_name="daimon", environment_name="default"),
        ),
        client,
        {"ok": True, "users": ["U1"]},
    )


_LEFT = {"user": {"id": "U1", "team_id": _TEAM, "deleted": True}}
_UNSENT = (
    "I couldn't check that you're still in this workspace, so this answer's files weren't sent."
    "\n\nAsk for them again in a minute."
)


@pytest.mark.parametrize(
    ("slack_says", "group", "sent", "said"),
    [
        (None, None, 1, []),
        (_LEFT, None, 0, []),
        (TimeoutError(), None, 0, [_UNSENT]),
        (None, {"ok": True, "users": ["U1"]}, 1, []),
        (None, {"ok": True, "users": ["U2"]}, 0, []),
        (None, {"ok": False, "error": "fatal_error"}, 0, [_UNSENT]),
    ],
    ids=["member", "left", "no_answer", "in_the_group", "not_in_the_group", "group_unknown"],
)
async def test_an_answers_files_go_out_while_slack_still_admits_the_person(
    slack_chat: _SlackChat,
    slack_says: dict[str, Any] | Exception | None,
    group: dict[str, Any] | None,
    sent: int,
    said: list[str],
) -> None:
    """Asked of Slack before the file, with the user group an admin limited the agent to."""
    row = await slack_chat.start()
    if slack_says is not None:
        slack_chat.client.users_info.side_effect = [slack_says]
    if group is not None:
        slack_chat.group = group
        async with slack_chat.sessions.begin() as session:
            await set_grant(
                session, tenant_id=slack_chat.tenant_id, agent_name="daimon", who="listed",
                user_ids=[], group_ids=["S1"], set_by=None, now=datetime.now(UTC),
            )  # fmt: skip
    assert await slack_chat.deliver(row) == (sent, said)


async def test_replacing_the_chat_ends_only_a_reply_under_way(slack_chat: _SlackChat) -> None:
    """A finished answer's files still arrive after the person started another conversation;
    nothing more of a reply under way goes out."""
    row = await slack_chat.start()
    await slack_chat.start(instead_of=row.scope_id)
    assert await slack_chat.deliver(row) == (1, [])
    under_way = row.model_copy(update={"claimed_at": datetime.now(UTC)})
    assert await slack_chat.deliver(under_way) == (0, [])


async def test_a_steered_message_with_a_file_carries_its_link(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A message taken by a running reply keeps its link line, as a new reply's would."""
    client = MagicMock()
    client.token = "xoxb-test"
    monkeypatch.setattr(dm_module, "resolve_web_client", AsyncMock(return_value=client))
    runtime = MagicMock()
    runtime.settings.mcp.app_root_url = "https://mcp.example"
    runtime.settings.mcp.jwt_secret = SecretStr("secret")
    attached = {
        "id": "F9",
        "name": "notes.txt",
        "mimetype": "text/plain",
        "size": 4,
        "url_private": "https://files.slack.example/notes.txt",
    }
    taken = await dm_module._attached(  # pyright: ignore[reportPrivateUsage]
        runtime, {"text": "see this", "files": [attached]}, _TEAM
    )
    assert taken.text.endswith("see this")
    assert "https://mcp.example/slack/file/" in taken.text
    assert [f.name for f in taken.files] == ["notes.txt"]


async def _real_core_dm_world(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    stream: Callable[[SimpleNamespace], httpx.Response],
) -> tuple[Any, list[dict[str, Any]]]:
    """A private chat through the real core on a Managed Agents agent against a fake provider.

    `stream` answers the event stream; it gets the runtime, which it may use to begin a
    shutdown. Returns the runtime and the events sent to the session.
    """
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.stores.direct_messages import set_dm_agent_name
    from daimon.testing.builders import plain_turn_deps
    from daimon.testing.factories import (
        make_ledger_entry,
        make_platform_principal,
        make_tenant_config,
    )
    from daimon.testing.ma import resolved_agent_env_router
    from daimon.testing.ma_models import ma_agent, ma_environment
    from mux.testing.drivers.anthropic.ma import (
        build_fake_anthropic,
        json_body,
        list_response,
        make_fake_memory_store_handler,
        send_events_response,
    )
    from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id=_TEAM)
        await make_tenant_config(
            session, tenant=tenant, agent_name="daimon", environment_name="default"
        )
        await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("10"))
        member = await make_platform_principal(
            session, platform="slack", external_id="U1", tenant=tenant
        )
        await _dm_conversation(
            session, tenant=tenant, account_id=member.account_id, route_key=f"{_TEAM}:D_FILES"
        )
        await set_dm_agent_name(session, tenant_id=tenant.id, agent_name="daimon")
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    router.add("POST", r"/v1/memory_stores", lambda r, _m: make_fake_memory_store_handler()(r))
    sent: list[dict[str, Any]] = []

    def create(request: httpx.Request, _m: object) -> httpx.Response:
        body = json_body(request)
        row = ma_session(
            id="sess_1",
            agent=ma_session_agent(id=body["agent"], name="daimon"),
            environment_id=body["environment_id"],
            resources=body.get("resources", ()),
        )
        return httpx.Response(200, json=row.model_dump(mode="json"))

    def events(request: httpx.Request, _m: object) -> httpx.Response:
        sent.append(json_body(request))
        return send_events_response()

    router.add("POST", r"/v1/sessions", create)
    router.add("GET", r"/v1/sessions/sess_1", create)
    router.add("POST", r"/v1/sessions/sess_1/events", events)
    router.add("GET", r"/v1/sessions/sess_1/events/stream", lambda _r, _m: stream(runtime))
    router.add("GET", r"/v1/sessions/sess_1/events", lambda _r, _m: list_response([]))
    deps = plain_turn_deps(
        build_fake_anthropic(router.dispatch),
        db_session_factory,
        defaults_root=tmp_path,
        membership_resolver=CachedMembershipResolver(
            AsyncMock(return_value=Membership(is_member=True))
        ),
    )
    client = MagicMock()
    client.token = "xoxb-test"
    client.reactions_add = client.reactions_remove = AsyncMock()
    client.chat_postMessage = AsyncMock(return_value={"ok": True, "ts": "5.1"})
    monkeypatch.setattr(dm_module, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(dm_module, "_live_role", AsyncMock(return_value=Role.USER))
    monkeypatch.setattr(dm_module, "require_dm_delivery", AsyncMock())
    runtime = MagicMock()
    runtime.dm_bursts = new_dm_bursts()
    runtime.sessionmaker = db_session_factory
    runtime.turn_deps = deps
    runtime.settings.mcp.app_root_url = "https://mcp.example"
    runtime.settings.mcp.jwt_secret = SecretStr("secret")
    return runtime, sent


async def test_a_private_chat_agent_that_is_not_self_hosted_is_told_of_the_file(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Through the real core on a Managed Agents agent, the model's message carries the link."""
    runtime, sent = await _real_core_dm_world(
        db_session_factory, monkeypatch, tmp_path, lambda _runtime: sse_response(turn_events())
    )
    await dm_module.handle_direct_message(
        runtime,
        {
            "type": "message",
            "channel_type": "im",
            "channel": "D_FILES",
            "user": "U1",
            "ts": "4.1",
            "text": "read this",
            "files": [
                {
                    "id": "F9",
                    "name": "notes.txt",
                    "mimetype": "text/plain",
                    "size": 4,
                    "url_private": "https://files.slack.example/notes.txt",
                }
            ],
        },
        team_id=_TEAM,
    )
    texts = [
        block["text"]
        for body in sent
        for event in body["events"]
        for block in event.get("content", ())
    ]
    assert any(
        "[attachment] `notes.txt`" in t and "https://mcp.example/slack/file/" in t for t in texts
    ), texts


async def test_the_shutdown_drain_interrupts_a_private_chat_session_while_the_client_is_open(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """`drain_and_close` cancels the running turn, and its session is told to stop before it returns."""
    streaming = asyncio.Event()
    runtime, sent = await _real_core_dm_world(
        db_session_factory,
        monkeypatch,
        tmp_path,
        lambda _runtime: streaming_that_never_ends(streaming),
    )
    app, _ = make_orchestrate_app(db_session_factory)
    app.runtime = runtime
    turn = asyncio.create_task(
        dm_module.handle_direct_message(
            runtime,
            {
                "type": "message",
                "channel_type": "im",
                "channel": "D_FILES",
                "user": "U1",
                "ts": "4.2",
                "text": "hello",
            },
            team_id=_TEAM,
        )
    )
    await asyncio.wait_for(streaming.wait(), timeout=10)
    socket = MagicMock()
    socket.close = AsyncMock()

    await app.drain_and_close(socket)

    assert turn.cancelled()
    assert "user.interrupt" in [event["type"] for body in sent for event in body["events"]], (
        "the cancelled turn's session was told to stop"
    )
