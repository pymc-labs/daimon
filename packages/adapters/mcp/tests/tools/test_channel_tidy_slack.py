"""Slack tidy tools: an agent edits and deletes only what it posted itself.

Messages go out through the real ``send_message``/``create_thread`` impls so
the ownership record is written as in production. Slack is faked at the HTTP
layer with ``aioresponses``.
"""

from __future__ import annotations

import dataclasses
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from aioresponses import aioresponses
from cryptography.fernet import Fernet
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import host_confirmed_call
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import _tidy as tidy_module
from daimon.adapters.mcp.tools import own_tidy
from daimon.adapters.mcp.tools._channel_policy import ChannelReadRefused
from daimon.adapters.mcp.tools.own_tidy import delete_post_impl, fix_post_impl
from daimon.adapters.mcp.tools.slack._send import (  # pyright: ignore[reportPrivateUsage]
    _slack_create_thread_impl,
    _slack_send_message_impl,
)
from daimon.adapters.mcp.tools.slack._tidy import (  # pyright: ignore[reportPrivateUsage]
    _slack_delete_message_impl,
    _slack_delete_reply_impl,
    _slack_delete_thread_impl,
    _slack_edit_message_impl,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.channel_tidy import (
    PER_TURN_LIMIT,
    content_hash,
    derive_content_key,
    record_turn_post,
)
from daimon.core.config import (
    AnthropicSettings,
    CryptoSettings,
    DatabaseSettings,
    McpSettings,
    Settings,
    SupportSettings,
)
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.agent_posts import get_post
from daimon.core.stores.domain import Role
from daimon.core.stores.security_audit import SecurityAuditRow, list_events
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.stores.turn_card_intents import create_turn_card_intent
from daimon.core.stores.turn_origins import create_origin
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from yarl import URL

from ..harness import auth_identity

_TEAM = "T_TIDY"
_CHANNEL = "C1"
_CALLER = "U_CALLER"
_AGENT = "ag_acme"
_OTHER_AGENT = "ag_other"

_CONVERSATIONS_INFO = re.compile(r"https://slack\.com/api/conversations\.info.*")
_CONVERSATIONS_REPLIES = re.compile(r"https://slack\.com/api/conversations\.replies.*")
_USERS_INFO = re.compile(r"https://slack\.com/api/users\.info.*")
_CHAT_POST = "https://slack.com/api/chat.postMessage"
_CHAT_UPDATE = "https://slack.com/api/chat.update"
_CHAT_DELETE = re.compile(r"https://slack\.com/api/chat\.delete.*")


@dataclass
class _World:
    runtime: McpRuntime
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    sessionmaker: async_sessionmaker[AsyncSession]
    content_key: bytes

    async def turn(
        self, *, agent: str = _AGENT, parent: str = _CHANNEL
    ) -> tuple[AuthIdentity, str]:
        now = datetime.now(UTC)
        async with self.sessionmaker.begin() as s:
            origin = await create_origin(
                s,
                tenant_id=self.tenant_id,
                account_id=self.account_id,
                platform="slack",
                parent_channel_id=parent,
                thread_id="1700000000.000001",
                responder_ma_agent_id=agent,
                responder_name=agent,
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                sender_foreign=False,
                shared_channel=False,
                expires_at=now + timedelta(hours=1),
                now=now,
                chat_session_id="test-session",
            )
        auth = auth_identity(
            self.account_id,
            self.tenant_id,
            role=Role.USER,
            platform="slack",
            external_id=_TEAM,
            platform_user_id=_CALLER,
            chat_agent_id=derive_agent_uuid(tenant_id=self.tenant_id, ma_agent_id=agent),
            chat_session_id="test-session",
        )
        return auth, str(origin.id)

    async def audit(self) -> list[SecurityAuditRow]:
        async with self.sessionmaker() as s:
            return await list_events(s, tenant_id=self.tenant_id)

    async def set_policy(self, policy: TenantAccessPolicy) -> None:
        async with self.sessionmaker.begin() as s:
            await set_access_policy(s, tenant_id=self.tenant_id, policy=policy)


async def _world(
    sessionmaker: async_sessionmaker[AsyncSession], *, escalation_channel_id: str | None = None
) -> _World:
    fernet_key = SecretStr(Fernet.generate_key().decode("ascii"))
    fernet = build_multifernet((fernet_key.get_secret_value(),))
    async with sessionmaker.begin() as s:
        tenant = await make_tenant(s, platform="slack", workspace_id=_TEAM)
        account = await make_account(s, tenant=tenant)
        await upsert_slack_bot_token(
            s, team_id=_TEAM, encrypted_token=encrypt_token(fernet, "xoxb-secret")
        )
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        crypto=CryptoSettings(keys=(fernet_key,)),
        mcp=McpSettings(),
        support=SupportSettings(slack_escalation_channel_id=escalation_channel_id),
    )
    router = MARouter()
    agents = [
        ma_agent(id=agent_id, name=agent_id, tenant_id=tenant.id)
        for agent_id in (_AGENT, _OTHER_AGENT)
    ]
    for agent in agents:
        router.add_agent(agent)
    router.add_agent_list(*agents)
    runtime = McpRuntime(
        session_factory=sessionmaker,
        client=build_fake_anthropic(router.dispatch),  # type: ignore[arg-type]
        settings=settings,
        deployment_default=DeploymentDefault(),
        fernet=fernet,
    )
    return _World(
        runtime,
        tenant.id,
        account.id,
        sessionmaker,
        derive_content_key(fernet_key.get_secret_value()),
    )


def _channel_access(m: aioresponses, *, times: int = 10) -> None:
    for _ in range(times):
        m.get(  # pyright: ignore[reportUnknownMemberType]
            _CONVERSATIONS_INFO,
            payload={"ok": True, "channel": {"id": _CHANNEL, "name": "g", "is_private": False}},
        )
        m.get(  # pyright: ignore[reportUnknownMemberType]
            _USERS_INFO, payload={"ok": True, "user": {"id": _CALLER, "is_restricted": False}}
        )


async def _post(
    world: _World, auth: AuthIdentity, m: aioresponses, ts: str, *, to: str = _CHANNEL
) -> str:
    m.post(_CHAT_POST, payload={"ok": True, "ts": ts})  # pyright: ignore[reportUnknownMemberType]
    if ":" in to:
        m.get(_CONVERSATIONS_REPLIES, payload={"ok": True, "messages": []})  # pyright: ignore[reportUnknownMemberType]
    await _slack_send_message_impl(
        world.runtime,
        auth,
        channel_id=to,
        content="first draft",
        attachments=None,
        file_handles=None,
    )
    return ts


def _calls(m: aioresponses, url: str) -> list[dict[str, Any]]:
    return [call.kwargs["json"] for call in m.requests.get(("POST", URL(url)), [])]


def _deletes(m: aioresponses) -> list[dict[str, Any]]:
    """chat.delete goes out as query parameters, one request key per message."""
    return [
        dict(call.kwargs["params"])
        for (method, url), calls in m.requests.items()
        if method == "POST" and url.path == "/api/chat.delete"
        for call in calls
    ]


async def test_an_agent_edits_then_deletes_its_own_message_and_each_is_audited_without_text(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    with aioresponses() as m:
        _channel_access(m)
        ts = await _post(world, auth, m, "1700000001.000100")
        m.post(_CHAT_UPDATE, payload={"ok": True, "ts": ts})  # pyright: ignore[reportUnknownMemberType]
        m.post(_CHAT_DELETE, payload={"ok": True, "ts": ts})  # pyright: ignore[reportUnknownMemberType]
        edited = await _slack_edit_message_impl(
            world.runtime,
            auth,
            channel_id=_CHANNEL,
            message_id=ts,
            content="second draft",
            origin_context_id=origin,
        )
        deleted = await _slack_delete_message_impl(
            world.runtime, auth, channel_id=_CHANNEL, message_id=ts, origin_context_id=origin
        )
        update_body = _calls(m, _CHAT_UPDATE)[0]
        delete_body = _deletes(m)[0]

    assert (edited.action, deleted.action) == ("edited", "deleted"), "both actions report back"
    assert update_body["ts"] == ts and update_body["blocks"] == [
        {"type": "markdown", "text": "second draft"}
    ], "chat.update carries the new text in one markdown block"
    assert delete_body == {"channel": _CHANNEL, "ts": ts}, "chat.delete targets the one message"
    rows = [r for r in await world.audit() if r.target_message_id == ts]
    assert [(r.tool_name, r.outcome) for r in rows] == [
        ("edit_message", "allowed"),
        ("delete_message", "allowed"),
    ], "each action writes one allowed audit row"
    assert rows[0].content_hmac == content_hash("first draft", world.content_key), (
        "the edit row records a hash of the text it replaced"
    )
    for row in rows:
        dumped = row.model_dump_json()
        assert "first draft" not in dumped and "second draft" not in dumped, (
            "an audit row never carries message text"
        )


async def test_human_and_other_agent_messages_are_refused_without_a_slack_call(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(committing_sessionmaker)
    other_auth, _ = await world.turn(agent=_OTHER_AGENT)
    auth, origin = await world.turn()
    with aioresponses() as m:
        _channel_access(m)
        theirs = await _post(world, other_auth, m, "1700000002.000100")
        with pytest.raises(ToolError, match="not posted by you"):
            await _slack_delete_message_impl(
                world.runtime,
                auth,
                channel_id=_CHANNEL,
                message_id="1700000009.000100",  # a person's message: no record
                origin_context_id=origin,
            )
        with pytest.raises(ToolError, match="another agent posted this message"):
            await _slack_edit_message_impl(
                world.runtime,
                auth,
                channel_id=_CHANNEL,
                message_id=theirs,
                content="rewritten",
                origin_context_id=origin,
            )
        assert not _deletes(m) and not _calls(m, _CHAT_UPDATE), "a refused call never reaches Slack"
    reasons = {r.reason for r in await world.audit() if r.outcome == "denied"}
    assert reasons == {"not_posted_by_agent", "other_agent"}, "each refusal is audited"


async def test_the_slack_escalation_channel_is_never_tidied(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(committing_sessionmaker, escalation_channel_id=_CHANNEL)
    auth, origin = await world.turn()
    with aioresponses() as m:
        _channel_access(m)
        ts = await _post(world, auth, m, "1700000003.000100")
        with pytest.raises(ToolError, match="support-escalation channel"):
            await _slack_delete_message_impl(
                world.runtime, auth, channel_id=_CHANNEL, message_id=ts, origin_context_id=origin
            )
        assert not _deletes(m), "nothing was deleted"


async def test_protected_and_sealed_channels_refuse_tidying(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(committing_sessionmaker)
    auth, _ = await world.turn()
    outside_auth, outside = await world.turn(parent="C_ELSEWHERE")
    with aioresponses() as m:
        _channel_access(m)
        ts = await _post(world, auth, m, "1700000004.000100")
        async with committing_sessionmaker.begin() as s:
            await set_access_policy(
                s,
                tenant_id=world.tenant_id,
                policy=TenantAccessPolicy(sealed_channel_ids=(_CHANNEL,)),
            )
        with pytest.raises(ChannelReadRefused):
            await _slack_delete_message_impl(
                world.runtime,
                outside_auth,
                channel_id=_CHANNEL,
                message_id=ts,
                origin_context_id=outside,
            )
        async with committing_sessionmaker.begin() as s:
            await set_access_policy(
                s,
                tenant_id=world.tenant_id,
                policy=TenantAccessPolicy(protected_channel_ids=(_CHANNEL,)),
            )
        _, origin = await world.turn()
        with pytest.raises(ToolError, match="writers to none"):
            await _slack_delete_message_impl(
                world.runtime, auth, channel_id=_CHANNEL, message_id=ts, origin_context_id=origin
            )
        assert not _deletes(m), "nothing was deleted"


async def test_delete_thread_needs_every_message_to_be_the_agents_own(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    root = "1700000005.000100"
    with aioresponses() as m:
        _channel_access(m)
        m.post(_CHAT_POST, payload={"ok": True, "ts": root})  # pyright: ignore[reportUnknownMemberType]
        await _slack_create_thread_impl(world.runtime, auth, channel_id=_CHANNEL, content="root")
        reply = await _post(world, auth, m, "1700000005.000200", to=f"{_CHANNEL}:{root}")
        human = {"ts": "1700000005.000300", "user": _CALLER}
        m.get(  # pyright: ignore[reportUnknownMemberType]
            _CONVERSATIONS_REPLIES,
            payload={"ok": True, "messages": [{"ts": root}, {"ts": reply}, human]},
        )
        with pytest.raises(ToolError, match="replies that are not yours"):
            await _slack_delete_thread_impl(
                world.runtime, auth, thread_id=f"{_CHANNEL}:{root}", origin_context_id=origin
            )
        assert not _deletes(m), "a thread with a person's reply survives"

        m.get(  # pyright: ignore[reportUnknownMemberType]
            _CONVERSATIONS_REPLIES,
            payload={"ok": True, "messages": [{"ts": root}, {"ts": reply}]},
        )
        m.post(_CHAT_DELETE, payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        result = await _slack_delete_thread_impl(
            world.runtime, auth, thread_id=f"{_CHANNEL}:{root}", origin_context_id=origin
        )
        deleted = [body["ts"] for body in _deletes(m)]

    assert deleted == [reply, root], "replies go first, then the root"
    assert result.messages_deleted == 2, "the result counts what was deleted"
    rows = [r for r in await world.audit() if r.tool_name == "delete_thread"]
    assert [(r.outcome, r.target_message_id) for r in rows] == [
        ("allowed", reply),
        ("allowed", root),
    ], "each message delete is audited"


_POLICY_CHANGES = {
    "protect": TenantAccessPolicy(protected_channel_ids=(_CHANNEL,)),
    "pin": TenantAccessPolicy(agent_channel_pins={_AGENT: ("C_ELSEWHERE",)}),
}


@pytest.mark.parametrize("change", sorted(_POLICY_CHANGES))
@pytest.mark.parametrize("action", ["edit", "delete", "delete_thread"])
async def test_a_policy_change_during_final_identity_io_stops_the_slack_call(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    action: str,
    change: str,
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    original = tidy_module.find_agent_by_derived_uuid

    async def wrapped(*args: Any, **kwargs: Any) -> Any:
        result = await original(*args, **kwargs)
        await world.set_policy(_POLICY_CHANGES[change])
        return result

    with aioresponses() as m:
        _channel_access(m)
        ts = await _post(world, auth, m, "1700000006.000100")
        m.get(  # pyright: ignore[reportUnknownMemberType]
            _CONVERSATIONS_REPLIES, payload={"ok": True, "messages": [{"ts": ts}]}
        )
        monkeypatch.setattr(tidy_module, "find_agent_by_derived_uuid", wrapped)
        with pytest.raises(ToolError, match="writers to none|runs it only in certain channels"):
            if action == "edit":
                await _slack_edit_message_impl(
                    world.runtime,
                    auth,
                    channel_id=_CHANNEL,
                    message_id=ts,
                    content="late",
                    origin_context_id=origin,
                )
            elif action == "delete":
                await _slack_delete_message_impl(
                    world.runtime,
                    auth,
                    channel_id=_CHANNEL,
                    message_id=ts,
                    origin_context_id=origin,
                )
            else:
                await _slack_delete_thread_impl(
                    world.runtime, auth, thread_id=f"{_CHANNEL}:{ts}", origin_context_id=origin
                )
        assert not _deletes(m) and not _calls(m, _CHAT_UPDATE), (
            "no edit or delete reached Slack after the policy changed"
        )
    rows = await world.audit()
    assert [(r.outcome, r.reason) for r in rows if r.outcome != "allowed"] == [
        ("denied", "policy_changed")
    ], "the begun action is closed with a denied row"


async def _turn_reply(
    world: _World,
    *,
    parts: int,
    base: int,
    agent: str = _AGENT,
    running: bool = False,
    requester: str = _CALLER,
) -> list[str]:
    """One turn's messages in a thread under the channel, oldest first.

    A finished turn's intent is gone from the table; a running one is still active.
    """
    intent_id = uuid.uuid4()
    if running:
        async with world.sessionmaker.begin() as s:
            intent_id = (
                await create_turn_card_intent(
                    s,
                    tenant_id=world.tenant_id,
                    platform="slack",
                    thread_id="1700000000.000001",
                    turn_token=uuid.uuid4(),
                )
            ).id
    ids = [f"17000001{base:02d}.{n:06d}" for n in range(parts)]
    for ts in ids:
        await record_turn_post(
            world.sessionmaker,
            tenant_id=world.tenant_id,
            platform="slack",
            ma_agent_id=agent,
            channel_id=_CHANNEL,
            message_id=ts,
            requester_platform_user_id=requester,
            source="turn",
            turn_card_intent_id=intent_id,
            thread_ts="1700000000.000001",
        )
    return ids


async def test_delete_reply_removes_every_message_of_one_reply_only(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    reply = await _turn_reply(world, parts=3, base=1)
    other = await _turn_reply(world, parts=1, base=2)
    theirs = await _turn_reply(world, parts=1, base=3, agent=_OTHER_AGENT)
    with aioresponses() as m:
        _channel_access(m, times=20)
        m.post(_CHAT_DELETE, payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        result = await _slack_delete_reply_impl(
            world.runtime, auth, channel_id=_CHANNEL, message_id=reply[1], origin_context_id=origin
        )
        deleted = {d["ts"] for d in _deletes(m)}
    assert result.messages_deleted == 3, "every message of the reply is counted"
    assert deleted == set(reply), "only this reply's messages go"
    assert not deleted & {*other, *theirs}, "another reply and another agent's post stay"
    rows = [r for r in await world.audit() if r.tool_name == "delete_reply"]
    assert len(rows) == 3, "each deletion is audited"


async def test_delete_reply_on_a_tool_post_deletes_just_it(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    with aioresponses() as m:
        _channel_access(m)
        first = await _post(world, auth, m, "1700000004.000100")
        await _post(world, auth, m, "1700000004.000200")
        m.post(_CHAT_DELETE, payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        result = await _slack_delete_reply_impl(
            world.runtime, auth, channel_id=_CHANNEL, message_id=first, origin_context_id=origin
        )
        deleted = [d["ts"] for d in _deletes(m)]
    assert (result.messages_deleted, deleted) == (1, [first]), "a send_message post is one message"


@pytest.mark.parametrize("tool", ["delete_reply", "delete_message"])
async def test_a_running_turns_reply_is_refused_before_anything_is_deleted(
    committing_sessionmaker: async_sessionmaker[AsyncSession], tool: str
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    finished = await _turn_reply(world, parts=1, base=1)
    running = await _turn_reply(world, parts=2, base=2, running=True)
    impl = _slack_delete_reply_impl if tool == "delete_reply" else _slack_delete_message_impl
    with aioresponses() as m:
        _channel_access(m, times=20)
        m.post(_CHAT_DELETE, payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        with pytest.raises(ToolError, match="still running"):
            await impl(
                world.runtime,
                auth,
                channel_id=_CHANNEL,
                message_id=running[1],
                origin_context_id=origin,
            )
        assert _deletes(m) == [], "no part of a running turn's reply reaches Slack"
        result = await impl(
            world.runtime,
            auth,
            channel_id=_CHANNEL,
            message_id=finished[0],
            origin_context_id=origin,
        )
    assert result.messages_deleted == 1, "a finished turn's reply is still deleted"
    rows = [r for r in await world.audit() if r.tool_name == tool and r.outcome == "denied"]
    assert [r.reason for r in rows] == ["turn_in_progress"], "the refusal is audited as denied"


async def test_delete_reply_skips_a_part_slack_no_longer_has_and_retires_its_row(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    reply = await _turn_reply(world, parts=3, base=1)
    with aioresponses() as m:
        _channel_access(m, times=20)
        # Newest part first: it answers not found once, the rest succeed.
        m.post(_CHAT_DELETE, payload={"ok": False, "error": "message_not_found"})  # pyright: ignore[reportUnknownMemberType]
        m.post(_CHAT_DELETE, payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        result = await _slack_delete_reply_impl(
            world.runtime, auth, channel_id=_CHANNEL, message_id=reply[0], origin_context_id=origin
        )
    assert result.messages_deleted == 2, "the part Slack no longer has is not counted"
    async with world.sessionmaker() as s:
        row = await get_post(
            s,
            tenant_id=world.tenant_id,
            platform="slack",
            channel_id=_CHANNEL,
            message_id=reply[2],
        )
    assert row is None, "its row is marked deleted, so it is never listed again"


async def test_anyone_may_delete_a_finished_turns_reply_there_is_no_requester_rule(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """The deliberate gap against Discord and Teams, which refuse a reply asked for by someone else."""
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    theirs = await _turn_reply(world, parts=2, base=1, requester="U_SOMEONE_ELSE")
    with aioresponses() as m:
        _channel_access(m, times=20)
        m.post(_CHAT_DELETE, payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        result = await _slack_delete_reply_impl(
            world.runtime, auth, channel_id=_CHANNEL, message_id=theirs[0], origin_context_id=origin
        )
        deleted = {d["ts"] for d in _deletes(m)}

    assert result.messages_deleted == 2, "the other person's finished reply is deleted"
    assert deleted == set(theirs), "every part reaches Slack"


async def test_a_limit_hit_mid_reply_says_how_many_went_and_how_many_are_left(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    reply = await _turn_reply(world, parts=PER_TURN_LIMIT + 2, base=1)
    with aioresponses() as m:
        _channel_access(m, times=60)
        m.post(_CHAT_DELETE, payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        with pytest.raises(ToolError, match=f"{PER_TURN_LIMIT} of {len(reply)} .* 2 left") as err:
            await _slack_delete_reply_impl(
                world.runtime,
                auth,
                channel_id=_CHANNEL,
                message_id=reply[0],
                origin_context_id=origin,
            )
        sent = len(_deletes(m))

    assert "tidy limit" in str(err.value), "the stop names the limit"
    assert sent == PER_TURN_LIMIT, "deletion stops at the limit"


# --- fix_post and delete_post ---------------------------------------------------------


async def test_fix_post_shows_the_text_slack_held_before_the_edit(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    with aioresponses() as m:
        _channel_access(m)
        ts = await _post(world, auth, m, "1700000009.000100")
        m.get(  # pyright: ignore[reportUnknownMemberType]
            _CONVERSATIONS_REPLIES,
            payload={
                "ok": True,
                "messages": [
                    {
                        "ts": ts,
                        "text": "first draft",
                        "blocks": [{"type": "markdown", "text": "first **draft**"}],
                    }
                ],
            },
        )
        m.post(_CHAT_UPDATE, payload={"ok": True, "ts": ts})  # pyright: ignore[reportUnknownMemberType]
        link = f"https://acme.slack.com/archives/{_CHANNEL}/p{ts.replace('.', '')}"
        fixed = await fix_post_impl(
            world.runtime, auth, place=link, text="second draft", origin_context_id=origin
        )
        update_body = _calls(m, _CHAT_UPDATE)[0]

    assert (fixed.message_id, fixed.old, fixed.new) == (ts, "first **draft**", "second draft")
    assert update_body["blocks"] == [{"type": "markdown", "text": "second draft"}]
    rows = [r for r in await world.audit() if r.target_message_id == ts]
    assert [(r.tool_name, r.outcome) for r in rows] == [("edit_message", "allowed")]
    for change in ({"rename": "x"}, {"archive": True}):
        with pytest.raises(ToolError, match="isn't available here"):
            await fix_post_impl(world.runtime, auth, message=ts, origin_context_id=origin, **change)


async def test_delete_post_on_a_slack_thread_with_your_replies_removes_your_thread(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    carded = dataclasses.replace(auth, no_confirmation_surface=True, confirmed_call_id=uuid.uuid4())
    root, alone = "1700000010.000100", "1700000010.000900"
    token = host_confirmed_call.set(carded.confirmed_call_id)
    try:
        with aioresponses() as m:
            _channel_access(m, times=20)
            m.post(_CHAT_POST, payload={"ok": True, "ts": root})  # pyright: ignore[reportUnknownMemberType]
            await _slack_create_thread_impl(world.runtime, auth, channel_id=_CHANNEL, content="r")
            reply = await _post(world, auth, m, "1700000010.000200", to=f"{_CHANNEL}:{root}")
            await _post(world, auth, m, alone)
            m.get(  # pyright: ignore[reportUnknownMemberType]
                _CONVERSATIONS_REPLIES,
                payload={"ok": True, "messages": [{"ts": root}, {"ts": reply}]},
            )
            m.post(_CHAT_DELETE, payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
            thread = await delete_post_impl(
                world.runtime, carded, message=root, origin_context_id=origin
            )
            single = await delete_post_impl(
                world.runtime, carded, message=alone, origin_context_id=origin
            )
            deleted = [body["ts"] for body in _deletes(m)]
    finally:
        host_confirmed_call.reset(token)

    assert deleted == [reply, root, alone], "the thread's replies, its root, then the one post"
    assert (thread.messages_deleted, single.messages_deleted) == (2, 1)
    rows = [(r.tool_name, r.target_message_id) for r in await world.audit()]
    assert rows == [
        ("delete_thread", reply),
        ("delete_thread", root),
        ("delete_message", alone),
    ], "each part is audited, and limited, as the older tool it stands for"


async def test_delete_post_on_a_slack_thread_someone_else_replied_in_deletes_just_its_root(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    carded = dataclasses.replace(auth, no_confirmation_surface=True, confirmed_call_id=uuid.uuid4())
    root = "1700000011.000100"
    token = host_confirmed_call.set(carded.confirmed_call_id)
    try:
        with aioresponses() as m:
            _channel_access(m, times=20)
            m.post(_CHAT_POST, payload={"ok": True, "ts": root})  # pyright: ignore[reportUnknownMemberType]
            await _slack_create_thread_impl(world.runtime, auth, channel_id=_CHANNEL, content="r")
            reply = await _post(world, auth, m, "1700000011.000200", to=f"{_CHANNEL}:{root}")
            person = {"ts": "1700000011.000300", "user": _CALLER}
            m.get(  # pyright: ignore[reportUnknownMemberType]
                _CONVERSATIONS_REPLIES,
                payload={"ok": True, "messages": [{"ts": root}, {"ts": reply}, person]},
            )
            m.post(_CHAT_DELETE, payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
            result = await delete_post_impl(
                world.runtime, carded, message=root, origin_context_id=origin
            )
            deleted = [body["ts"] for body in _deletes(m)]
    finally:
        host_confirmed_call.reset(token)

    assert deleted == [root], "what delete_message deletes today: the root, nothing else"
    assert result.messages_deleted == 1
    rows = [(r.tool_name, r.target_message_id) for r in await world.audit()]
    assert rows == [("delete_message", root)], "audited, and limited, as the message delete"


@pytest.mark.parametrize("role", ["status", None], ids=["status-card", "unlabelled"])
async def test_delete_post_on_a_card_with_replies_under_it_deletes_just_the_card(
    committing_sessionmaker: async_sessionmaker[AsyncSession], role: str | None
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    carded = dataclasses.replace(auth, no_confirmation_surface=True, confirmed_call_id=uuid.uuid4())
    root, reply = "1700000012.000100", "1700000012.000200"
    intent = uuid.uuid4()  # a finished turn's: its intent is gone from the table
    for ts, thread_ts, post_role in ((root, None, role), (reply, root, "answer")):
        await record_turn_post(
            world.sessionmaker,
            tenant_id=world.tenant_id,
            platform="slack",
            ma_agent_id=_AGENT,
            channel_id=_CHANNEL,
            message_id=ts,
            requester_platform_user_id=_CALLER,
            source="turn",
            turn_card_intent_id=intent,
            thread_ts=thread_ts,
            role=post_role,  # pyright: ignore[reportArgumentType]
        )
    token = host_confirmed_call.set(carded.confirmed_call_id)
    try:
        with aioresponses() as m:
            _channel_access(m)
            m.post(_CHAT_DELETE, payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
            result = await delete_post_impl(
                world.runtime, carded, message=root, origin_context_id=origin
            )
            deleted = [body["ts"] for body in _deletes(m)]
    finally:
        host_confirmed_call.reset(token)

    assert deleted == [root] and result.messages_deleted == 1, "the replies under it stay"
    rows = [(r.tool_name, r.target_message_id) for r in await world.audit()]
    assert rows == [("delete_message", root)]


@pytest.mark.parametrize(
    ("off", "shared", "deleted"),
    [
        ("delete_message", True, False),
        ("delete_thread", True, True),
        ("delete_thread", False, False),
    ],
    ids=["shared-root-message-off", "shared-root-thread-off", "own-thread-thread-off"],
)
async def test_a_slack_thread_is_checked_as_the_older_delete_that_runs(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    off: str,
    shared: bool,
    deleted: bool,
) -> None:
    """A thread someone else replied in loses just its root, as delete_message: that tool's
    capability decides. A thread all of the agent's own is delete_thread's to decide."""
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    carded = dataclasses.replace(auth, no_confirmation_surface=True, confirmed_call_id=uuid.uuid4())
    root = "1700000013.000100"
    checked: list[str] = []

    async def refusal(_runtime: Any, _auth: Any, tool: str, _origin: Any) -> str | None:
        checked.append(tool)
        return "That is off here." if tool == off else None

    monkeypatch.setattr(own_tidy, "capability_refusal", refusal)
    token = host_confirmed_call.set(carded.confirmed_call_id)
    try:
        with aioresponses() as m:
            _channel_access(m, times=20)
            m.post(_CHAT_POST, payload={"ok": True, "ts": root})  # pyright: ignore[reportUnknownMemberType]
            await _slack_create_thread_impl(world.runtime, auth, channel_id=_CHANNEL, content="r")
            reply = await _post(world, auth, m, "1700000013.000200", to=f"{_CHANNEL}:{root}")
            person = [{"ts": "1700000013.000300", "user": _CALLER}] if shared else []
            m.get(  # pyright: ignore[reportUnknownMemberType]
                _CONVERSATIONS_REPLIES,
                payload={"ok": True, "messages": [{"ts": root}, {"ts": reply}, *person]},
            )
            m.post(_CHAT_DELETE, payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
            if deleted:
                await delete_post_impl(
                    world.runtime, carded, message=root, origin_context_id=origin
                )
            else:
                with pytest.raises(ToolError, match="off here"):
                    await delete_post_impl(
                        world.runtime, carded, message=root, origin_context_id=origin
                    )
            sent = [body["ts"] for body in _deletes(m)]
    finally:
        host_confirmed_call.reset(token)

    assert checked == ["delete_message" if shared else "delete_thread"]
    assert sent == ([root] if deleted else []), "nothing is deleted past a refusal"
