"""Session transcripts obey the channel seal (security review C3).

A session's events hold everything its turns saw -- the channel backfill,
thread history and every sealed read result -- so a transcript tool is a
channel read by another name. These drive the transcript tools of the main
MCP server, agent chat and the hub against a real Postgres (tenant policy,
turn origins, thread mappings) and a faked Managed Agents API.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import uuid
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity, Role
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools import hub
from daimon.adapters.mcp.tools.agent_chat import (
    _ask_impl,  # pyright: ignore[reportPrivateUsage]
    _continue_turn_impl,  # pyright: ignore[reportPrivateUsage]
    _list_events_impl,  # pyright: ignore[reportPrivateUsage]
    _start_turn_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.agent_chat import (
    _list_sessions_impl as _list_my_sessions_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.sessions import (
    _get_session_impl,  # pyright: ignore[reportPrivateUsage]
    _list_session_events_impl,  # pyright: ignore[reportPrivateUsage]
    _list_sessions_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_agent_mcp_token, mint_chat_mcp_token
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.agent_owners import set_owner
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import create_origin
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.builders import new_agent_file
from daimon.testing.factories import make_platform_principal, make_tenant
from daimon.testing.ma import no_agents
from daimon.testing.ma_models import ma_agent
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity

_AGENT = "ag_acme"
_SEALED = "chan-acme"
_OPEN = "chan-b"
_SEALED_TOPIC = "the acme merger terms"


class _World:
    def __init__(
        self,
        db: AsyncSession,
        sessionmaker: async_sessionmaker[AsyncSession],
        tenant_id: uuid.UUID,
        account_id: uuid.UUID,
        platform: str,
    ) -> None:
        self.db = db
        self.sessionmaker = sessionmaker
        self.tenant_id = tenant_id
        self.account_id = account_id
        self.platform = platform
        self.sessions: dict[str, dict[str, Any]] = {}
        self.sent: list[str] = []
        self.sent_messages: list[str] = []
        self.agent_status = 200

    def add_session(self, session_id: str, **stamps: str) -> None:
        self.sessions[session_id] = ma_session(
            id=session_id,
            agent_id=_AGENT,
            metadata={"daimon_account": str(self.account_id), **stamps},
        ).model_dump(mode="json")

    async def origin(self, channel: str, thread: str) -> str:
        now = dt.datetime.now(dt.UTC)
        origin = await create_origin(
            self.db,
            tenant_id=self.tenant_id,
            account_id=self.account_id,
            platform=self.platform,
            parent_channel_id=channel,
            thread_id=thread,
            responder_ma_agent_id=_AGENT,
            responder_name="acme-project",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            sender_foreign=False,
            shared_channel=False,
            expires_at=now + dt.timedelta(minutes=10),
            now=now,
            chat_session_id="test-session",
        )
        await self.db.commit()
        return str(origin.id)

    async def seal(self, *channel_ids: str) -> None:
        await set_access_policy(
            self.db,
            tenant_id=self.tenant_id,
            policy=TenantAccessPolicy(sealed_channel_ids=channel_ids),
        )
        await self.db.commit()

    def auth(self, **extra: Any) -> AuthIdentity:
        """An ordinary chat token executing as the agent, as a channel turn holds."""
        agent_uuid = derive_agent_uuid(tenant_id=self.tenant_id, ma_agent_id=_AGENT)
        return AuthIdentity(
            account_id=self.account_id,
            tenant_id=self.tenant_id,
            role=Role.USER,
            platform=self.platform,
            chat_agent_id=agent_uuid,
            **extra,
            chat_session_id="test-session",
        )

    def agent_key_auth(self, bound_channel_id: str | None = None) -> AuthIdentity:
        """An agent-chat key (headless: plugin, another program), maybe minted in a channel."""
        agent_uuid = derive_agent_uuid(tenant_id=self.tenant_id, ma_agent_id=_AGENT)
        return auth_identity(
            self.account_id,
            self.tenant_id,
            role=Role.USER,
            platform=self.platform,
            agent_id=agent_uuid,
            bound_channel_id=bound_channel_id,
            chat_session_id="test-session",
        )

    def runtime(self) -> McpRuntime:
        router = MARouter()
        agent = ma_agent(id=_AGENT, name="acme-project", tenant_id=self.tenant_id)
        router.add(
            "GET",
            rf"/v1/agents/{_AGENT}",
            lambda _r, _m: httpx.Response(
                self.agent_status,
                json=agent.model_dump(mode="json")
                if self.agent_status == 200
                else {"error": {"message": "agent not found", "type": "not_found_error"}},
            ),
        )
        router.add(
            "GET",
            r"/v1/agents",
            lambda _r, _m: list_response(
                [agent.model_dump(mode="json")] if self.agent_status == 200 else []
            ),
        )
        router.add(
            "GET",
            r"/v1/sessions",
            lambda _r, _m: list_response(list(self.sessions.values())),
        )

        def events(_r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
            return list_response(
                [
                    {
                        "id": "sevt_1",
                        "type": "user.message",
                        "content": [{"type": "text", "text": _SEALED_TOPIC}],
                        "processed_at": "2026-09-30T10:00:00Z",
                    }
                ]
            )

        def send(_r: httpx.Request, m: re.Match[str]) -> httpx.Response:
            self.sent.append(m.group(1))
            self.sent_messages.append(json.dumps(json.loads(_r.content)))
            return list_response(
                [
                    {
                        "id": "sevt_sent",
                        "type": "user.message",
                        "content": [{"type": "text", "text": "again"}],
                        "processed_at": None,
                    }
                ]
            )

        router.add("GET", r"/v1/sessions/([^/?]+)/events", events)
        router.add("POST", r"/v1/sessions/([^/?]+)/events", send)
        router.add(
            "GET",
            r"/v1/sessions/([^/?]+)",
            lambda _r, m: httpx.Response(200, json=self.sessions[m.group(1)]),
        )
        settings = MagicMock()
        settings.features = {}
        settings.mcp.public_url = None
        settings.mcp.jwt_secret = None
        return McpRuntime(
            session_factory=self.sessionmaker,
            client=build_fake_anthropic(router.dispatch),  # type: ignore[arg-type]
            settings=settings,  # type: ignore[arg-type]
            deployment_default=DeploymentDefault(),
        )


@pytest.fixture
async def world(db_session: AsyncSession, sessionmaker: async_sessionmaker[AsyncSession]) -> _World:
    return await _world(db_session, sessionmaker, platform="discord")


async def _world(
    db: AsyncSession, sessionmaker: async_sessionmaker[AsyncSession], *, platform: str
) -> _World:
    tenant = await make_tenant(db, platform=platform, workspace_id=f"ws-{uuid.uuid4()}")  # pyright: ignore[reportArgumentType]
    principal = await make_platform_principal(
        db, platform=platform, external_id="consultant", tenant=tenant
    )
    await db.commit()
    return _World(db, sessionmaker, tenant.id, principal.account_id, platform)


def _events_text(page: Any) -> str:
    return " ".join(str(block) for item in page.items for block in item.content or [])


# --- main MCP server: list_sessions / get_session / list_session_events ------


async def test_sealed_transcript_is_refused_from_another_channel(world: _World) -> None:
    """The exploit: in #clientb, "show the events of my session from #acme"."""
    await world.seal(_SEALED)
    world.add_session("ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1")
    outside = await world.origin(_OPEN, "thr-b")

    with pytest.raises(ToolError, match="read only from inside"):
        await _list_session_events_impl(
            world.runtime(), world.auth(), "ses_acme", None, None, None, outside
        )
    with pytest.raises(ToolError, match="read only from inside"):
        await _list_session_events_impl(world.runtime(), world.auth(), "ses_acme", None, None, None)
    with pytest.raises(ToolError, match="read only from inside"):
        await _get_session_impl(world.runtime(), world.auth(), "ses_acme", outside)


async def test_sealed_transcript_is_readable_from_inside_its_channel(world: _World) -> None:
    await world.seal(_SEALED)
    world.add_session("ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1")
    inside = await world.origin(_SEALED, "thr-2")

    page = await _list_session_events_impl(
        world.runtime(), world.auth(), "ses_acme", None, None, None, inside
    )

    assert _SEALED_TOPIC in _events_text(page)


async def test_a_sealed_provider_turn_reads_inside_its_signed_seals_only(world: _World) -> None:
    """A provider turn names no origin: its credential's seals are its inside."""
    await world.seal(_SEALED, "chan-other")
    world.add_session("ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1")
    world.add_session("ses_other", daimon_channel="chan-other", daimon_thread="thr-o")
    sealed = world.auth(seal_ids=frozenset({_SEALED}))

    page = await _list_session_events_impl(world.runtime(), sealed, "ses_acme", None, None, None)
    assert _SEALED_TOPIC in _events_text(page), "its own seal's conversation is readable"
    with pytest.raises(ToolError, match="read only from inside"):
        await _list_session_events_impl(world.runtime(), sealed, "ses_other", None, None, None)
    with pytest.raises(ToolError, match="read only from inside"):
        # Without signed seals or an origin (MA's path) nothing sealed is read.
        await _list_session_events_impl(world.runtime(), world.auth(), "ses_acme", None, None, None)


async def test_list_sessions_hides_sealed_conversations_outside_their_channel(
    world: _World,
) -> None:
    await world.seal(_SEALED)
    world.add_session("ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1")
    world.add_session("ses_b", daimon_channel=_OPEN, daimon_thread="thr-b")
    world.add_session("ses_headless", daimon_agent_chat="true")
    outside = await world.origin(_OPEN, "thr-b")
    inside = await world.origin(_SEALED, "thr-9")

    seen_outside = await _list_sessions_impl(world.runtime(), world.auth(), None, None, outside)
    seen_inside = await _list_sessions_impl(world.runtime(), world.auth(), None, None, inside)

    assert sorted(s.id for s in seen_outside) == ["ses_b", "ses_headless"]
    assert sorted(s.id for s in seen_inside) == ["ses_acme", "ses_b", "ses_headless"]


async def test_an_isolated_channels_sessions_are_read_only_by_its_own_agents(
    world: _World,
) -> None:
    """An agent answering C's setup thread runs inside C but is not one of C's own
    agents, so C's conversations stay out of its reach, and held to C it reads no
    others; C's own agent reads C's alone."""
    world.add_session(
        "ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1", daimon_sealed=_SEALED
    )
    world.add_session("ses_b", daimon_channel=_OPEN, daimon_thread="thr-b")
    setup_thread = await world.origin(_SEALED, "thr-setup")

    async def isolate(own_agent: str) -> None:
        await set_access_policy(
            world.db,
            tenant_id=world.tenant_id,
            policy=TenantAccessPolicy(
                sealed_channel_ids=(_SEALED,),
                isolated_channel_ids=(_SEALED,),
                agent_channel_pins={own_agent: (_SEALED,)},
            ),
        )
        await world.db.commit()

    await isolate("local")
    listed = await _list_sessions_impl(world.runtime(), world.auth(), None, None, setup_thread)
    assert listed == [], "an outside agent inside C reads neither C's sessions nor others'"
    with pytest.raises(ToolError, match="read only from inside"):
        await _list_session_events_impl(
            world.runtime(), world.auth(), "ses_acme", None, None, None, setup_thread
        )

    await isolate("acme-project")
    listed = await _list_sessions_impl(world.runtime(), world.auth(), None, None, setup_thread)
    assert [s.id for s in listed] == ["ses_acme"], "C's own agent reads only C's sessions"
    page = await _list_session_events_impl(
        world.runtime(), world.auth(), "ses_acme", None, None, None, setup_thread
    )
    assert _SEALED_TOPIC in _events_text(page), "C's own agent reads C's session inside C"


async def test_sealing_a_channel_later_covers_its_old_conversations(world: _World) -> None:
    world.add_session("ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1")
    await _list_session_events_impl(world.runtime(), world.auth(), "ses_acme", None, None, None)

    await world.seal(_SEALED)

    with pytest.raises(ToolError, match="read only from inside"):
        await _list_session_events_impl(world.runtime(), world.auth(), "ses_acme", None, None, None)


async def test_unsealing_does_not_open_a_transcript_written_under_the_seal(
    world: _World,
) -> None:
    await world.seal(_SEALED)
    world.add_session(
        "ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1", daimon_sealed=_SEALED
    )
    outside = await world.origin(_OPEN, "thr-b")
    inside = await world.origin(_SEALED, "thr-2")

    await world.seal("some-other-channel")

    with pytest.raises(ToolError, match="read only from inside"):
        await _list_session_events_impl(
            world.runtime(), world.auth(), "ses_acme", None, None, None, outside
        )
    page = await _list_session_events_impl(
        world.runtime(), world.auth(), "ses_acme", None, None, None, inside
    )
    assert _SEALED_TOPIC in _events_text(page)


async def test_a_thread_sealed_on_its_own_stays_its_own_after_unseal(
    world: _World,
) -> None:
    """The parent was never sealed: only the sealed thread itself is inside."""
    await world.seal("thr-1")
    world.add_session(
        "ses_thread", daimon_channel=_OPEN, daimon_thread="thr-1", daimon_sealed="thr-1"
    )
    sibling = await world.origin(_OPEN, "thr-2")
    same = await world.origin(_OPEN, "thr-1")

    await world.seal("some-other-channel")

    with pytest.raises(ToolError, match="read only from inside"):
        await _list_session_events_impl(
            world.runtime(), world.auth(), "ses_thread", None, None, None, sibling
        )
    await _list_session_events_impl(
        world.runtime(), world.auth(), "ses_thread", None, None, None, same
    )


async def test_a_sealed_slack_thread_stays_its_own_after_unseal(
    db_session: AsyncSession, sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world = await _world(db_session, sessionmaker, platform="slack")
    await world.seal("C1:1700000000.000100")
    world.add_session(
        "ses_thread",
        daimon_channel="C1",
        daimon_thread="1700000000.000100",
        daimon_sealed="C1:1700000000.000100",
    )
    sibling = await world.origin("C1", "1700000000.000999")

    await world.seal()

    assert await _list_sessions_impl(world.runtime(), world.auth(), None, None, sibling) == []


async def test_an_agent_key_cannot_claim_a_turn_origin_on_the_session_tools(
    world: _World,
) -> None:
    """Origins belong to chat turns; an agent key is always outside."""
    await world.seal(_SEALED)
    world.add_session("ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1")
    inside = await world.origin(_SEALED, "thr-2")

    with pytest.raises(ToolError, match="read only from inside"):
        await _list_session_events_impl(
            world.runtime(), world.agent_key_auth(), "ses_acme", None, None, None, inside
        )
    assert (
        await _list_sessions_impl(world.runtime(), world.agent_key_auth(), None, None, inside) == []
    )


async def test_a_session_from_before_the_stamp_fails_closed_in_a_sealed_tenant(
    world: _World,
) -> None:
    """Unstamped sessions a thread ran on: the parent channel is unknown."""
    await world.seal(_SEALED)
    world.add_session("ses_legacy")
    world.add_session("ses_headless", daimon_agent_chat="true")
    await create_thread_session(
        world.db,
        tenant_id=world.tenant_id,
        platform="discord",
        thread_id="thr-legacy",
        account_id=world.account_id,
        ma_session_id="ses_legacy",
        ma_agent_id=_AGENT,
    )
    await world.db.commit()
    same_thread = await world.origin(_SEALED, "thr-legacy")

    outside = await _list_sessions_impl(world.runtime(), world.auth(), None, None)
    in_thread = await _list_sessions_impl(world.runtime(), world.auth(), None, None, same_thread)

    assert [s.id for s in outside] == ["ses_headless"]
    assert sorted(s.id for s in in_thread) == ["ses_headless", "ses_legacy"]


async def test_a_sealed_slack_thread_is_its_own_seal(
    db_session: AsyncSession, sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world = await _world(db_session, sessionmaker, platform="slack")
    await world.seal("C1:1700000000.000100")
    world.add_session("ses_thread", daimon_channel="C1", daimon_thread="1700000000.000100")
    world.add_session("ses_sibling", daimon_channel="C1", daimon_thread="1700000000.000999")
    sibling = await world.origin("C1", "1700000000.000999")
    same = await world.origin("C1", "1700000000.000100")

    from_sibling = await _list_sessions_impl(world.runtime(), world.auth(), None, None, sibling)
    from_same = await _list_sessions_impl(world.runtime(), world.auth(), None, None, same)

    assert [s.id for s in from_sibling] == ["ses_sibling"]
    assert sorted(s.id for s in from_same) == ["ses_sibling", "ses_thread"]


# --- agent chat and the hub: headless callers, always outside ----------------


async def test_agent_key_cannot_read_or_continue_a_sealed_conversation(world: _World) -> None:
    await world.seal(_SEALED)
    world.add_session("ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1")
    world.add_session("ses_mine")
    runtime = world.runtime()
    auth = world.agent_key_auth()

    with pytest.raises(ToolError, match="read only from inside"):
        await _list_events_impl(runtime, auth, "ses_acme", None, None, None)
    with pytest.raises(ToolError, match="read only from inside"):
        await _continue_turn_impl(runtime, auth, "ses_acme", "what did they say?")
    assert world.sent == [], "a refused follow-up must never reach the session"
    assert [s.id for s in await _list_my_sessions_impl(runtime, auth)] == ["ses_mine"]


async def test_an_unfound_agents_session_reads_and_follow_up_name_the_missing_agent(
    world: _World,
) -> None:
    await set_access_policy(
        world.db,
        tenant_id=world.tenant_id,
        policy=TenantAccessPolicy(agent_rules={"acme-project": AgentRule(runs_in=(_OPEN,))}),
    )
    await world.db.commit()
    world.add_session("ses_mine")
    runtime = world.runtime()
    auth = world.agent_key_auth()
    await _list_events_impl(runtime, auth, "ses_mine", None, None, None)
    world.agent_status = 404

    for read in (
        lambda: _list_events_impl(runtime, auth, "ses_mine", None, None, None),
        lambda: _continue_turn_impl(runtime, auth, "ses_mine", "continue"),
    ):
        with pytest.raises(ToolError, match="this conversation's agent could not be found") as exc:
            await read()
        assert "channel read only from inside" not in str(exc.value)
    assert await _list_sessions_impl(runtime, auth, None, None) == []
    assert world.sent == []


async def test_an_agent_key_minted_in_a_sealed_channel_reads_and_continues_it(
    world: _World,
) -> None:
    await world.seal(_SEALED)
    world.add_session(
        "ses_acme",
        daimon_agent_chat="true",
        daimon_channel=_SEALED,
        daimon_thread="thr-1",
        daimon_sealed=_SEALED,
    )
    world.add_session("ses_mine")
    runtime = world.runtime()
    auth = world.agent_key_auth(bound_channel_id=_SEALED)

    page = await _list_events_impl(runtime, auth, "ses_acme", None, None, None)
    await _continue_turn_impl(runtime, auth, "ses_acme", "what did they say?")

    assert _SEALED_TOPIC in _events_text(page), "a key bound to the channel reads inside it"
    assert world.sent == ["ses_acme"], "a key bound to the channel continues inside it"
    listed = sorted(s.id for s in await _list_my_sessions_impl(runtime, auth))
    assert listed == ["ses_acme", "ses_mine"], "the sealed conversation is listed inside it"


async def test_mcp_follow_up_names_withheld_keys_without_changing_the_existing_file(
    world: _World,
) -> None:
    tenant = await get_tenant(world.db, world.tenant_id)
    assert tenant is not None
    agent_id = derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=_AGENT)
    await new_agent_file(world.db, tenant, agent_id=agent_id, key="GH_PAT", content="secret-value")
    await new_agent_file(world.db, tenant, agent_id=agent_id, key="OTHER", content="ordinary")
    world.add_session("ses_mine", daimon_agent_chat="true")
    world.sessions["ses_mine"]["resources"] = [
        {
            "type": "file",
            "id": "res_env",
            "file_id": "file_env",
            "mount_path": ".env",
            "created_at": dt.datetime.now(dt.UTC).isoformat(),
            "updated_at": dt.datetime.now(dt.UTC).isoformat(),
        }
    ]
    auth = world.agent_key_auth()
    for mode in ("off", "on", "off"):
        await set_feature_value(
            world.db,
            tenant_id=world.tenant_id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value=mode,
            set_by=None,
            surface="cli",
        )
        await world.db.commit()
        await _continue_turn_impl(world.runtime(), auth, "ses_mine", "next")
        sent = world.sent_messages[-1]
        assert ("GH_PAT" in sent) is (mode == "on")
        assert "secret-value" not in sent
    assert world.sent == ["ses_mine"] * 3


async def test_mcp_follow_up_without_a_key_file_has_no_key_notice(world: _World) -> None:
    tenant = await get_tenant(world.db, world.tenant_id)
    assert tenant is not None
    agent_id = derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=_AGENT)
    await new_agent_file(world.db, tenant, agent_id=agent_id, key="GH_PAT", content="secret-value")
    await new_agent_file(world.db, tenant, agent_id=agent_id, key="OTHER", content="ordinary")
    await set_feature_value(
        world.db,
        tenant_id=world.tenant_id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="on",
        set_by=None,
        surface="cli",
    )
    await world.db.commit()
    world.add_session("ses_bundle", daimon_agent_chat="true")
    await _continue_turn_impl(world.runtime(), world.agent_key_auth(), "ses_bundle", "next")
    assert "GH_PAT" not in world.sent_messages[-1]


async def test_a_bound_key_cannot_continue_a_conversation_opened_before_the_seal(
    world: _World,
) -> None:
    """Its memory is writable and its stamp lacks the seal, so a follow-up
    under the seal would outlive an unseal: the key may read it, not add to it."""
    await world.seal(_SEALED)
    world.add_session(
        "ses_acme", daimon_agent_chat="true", daimon_channel=_SEALED, daimon_thread="thr-1"
    )
    runtime = world.runtime()
    auth = world.agent_key_auth(bound_channel_id=_SEALED)

    page = await _list_events_impl(runtime, auth, "ses_acme", None, None, None)
    with pytest.raises(ToolError, match="before its channel.s readers were limited"):
        await _continue_turn_impl(runtime, auth, "ses_acme", "and now?")

    assert _SEALED_TOPIC in _events_text(page), "reading it from inside stays allowed"
    assert world.sent == [], "a refused follow-up must never reach the session"


async def test_an_agent_key_minted_in_another_channel_stays_outside_the_seal(
    world: _World,
) -> None:
    await world.seal(_SEALED)
    world.add_session("ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1")
    auth = world.agent_key_auth(bound_channel_id=_OPEN)

    with pytest.raises(ToolError, match="read only from inside"):
        await _list_events_impl(world.runtime(), auth, "ses_acme", None, None, None)


async def test_hub_lists_no_sealed_conversation(world: _World) -> None:
    """A person removed from #acme keeps the hub: it must not list the session."""
    await world.seal(_SEALED)
    world.add_session("ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1")
    world.add_session("ses_mine")
    ma = ma_agent(id=_AGENT, name="acme-project")

    listed = await hub._list_my_sessions_impl(world.runtime(), world.agent_key_auth(), ma)  # pyright: ignore[reportPrivateUsage]

    assert [s.id for s in listed] == ["ses_mine"]


# --- a sealed turn can't open or drive another session -----------------------


async def test_a_chat_turn_cannot_start_ask_or_continue_through_agent_chat(
    world: _World,
) -> None:
    """A session opened or continued from a sealed turn would carry sealed
    content out under no seal stamp, so a chat turn's credential is refused
    before anything reaches Managed Agents."""
    await world.seal(_SEALED)
    world.add_session("ses_open", daimon_channel=_OPEN, daimon_thread="thr-b")
    runtime = world.runtime()
    chat_turn = world.auth(agent_id=world.agent_key_auth().agent_id)

    with pytest.raises(ToolError, match="chat reply"):
        await _start_turn_impl(runtime, chat_turn, _SEALED_TOPIC)
    with pytest.raises(ToolError, match="chat reply"):
        await _continue_turn_impl(runtime, chat_turn, "ses_open", _SEALED_TOPIC)
    with pytest.raises(ToolError, match="chat reply"):
        await _ask_impl(runtime, chat_turn, _SEALED_TOPIC, handle="ses_open")
    assert world.sent == []


_SECRET = b"s" * 32


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("start_turn", {"message": _SEALED_TOPIC}),
        ("ask", {"message": _SEALED_TOPIC}),
        ("continue_turn", {"handle": "ses_open", "message": _SEALED_TOPIC}),
    ],
)
async def test_a_chat_turn_token_does_not_reach_the_agent_chat_turn_tools(
    world: _World, tool: str, arguments: dict[str, object]
) -> None:
    """The token a sealed channel turn holds: account + chat_agent_id."""
    app = create_mcp_app(
        anthropic=no_agents(),
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(
                jwt_secret=SecretStr(_SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            ),
            _env_file=None,  # type: ignore[call-arg]  # isolate from repo .env
        ),
        sessionmaker=world.sessionmaker,
    )
    async with world.sessionmaker() as db, db.begin():
        token, _, _ = await mint_chat_mcp_token(
            db,
            account_id=world.account_id,
            agent_id=derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=_AGENT),
            secret=_SECRET,
            now=dt.datetime.now(dt.UTC),
        )

    result = await call_mcp_tool(app, token=token, name=tool, arguments=arguments)

    payload = result.get("result", result)
    assert payload.get("isError") or "error" in result, f"{tool} must be refused: {result!r}"
    assert "Unknown tool" in str(result) or "not found" in str(result).lower(), result
    assert world.sent == []


# --- a recorded seal holds with nothing sealed any more ----------------------


async def test_with_every_seal_removed_the_recorded_seal_still_decides(world: _World) -> None:
    """No seal left in the policy: the inside reader still reads, others don't."""
    world.add_session(
        "ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1", daimon_sealed="thr-1"
    )
    same = await world.origin(_SEALED, "thr-1")
    sibling = await world.origin(_SEALED, "thr-2")
    outside = await world.origin(_OPEN, "thr-b")

    page = await _list_session_events_impl(
        world.runtime(), world.auth(), "ses_acme", None, None, None, same
    )
    assert _SEALED_TOPIC in _events_text(page)
    for origin in (sibling, outside, None):
        with pytest.raises(ToolError, match="read only from inside"):
            await _list_session_events_impl(
                world.runtime(), world.auth(), "ses_acme", None, None, None, origin
            )


async def test_a_successor_stamped_with_an_inherited_seal_is_refused_outside(
    world: _World,
) -> None:
    """The stamp a replacement inherits (see test_session_preparation), with the
    channel unsealed since: list, get, events and continue all refuse."""
    from daimon.core.session_seal import origin_stamp

    world.add_session(
        "ses_successor", **origin_stamp(channel_id=_SEALED, thread_id="thr-1", seal={_SEALED})
    )
    outside = await world.origin(_OPEN, "thr-b")
    runtime = world.runtime()

    assert await _list_sessions_impl(runtime, world.auth(), None, None, outside) == []
    with pytest.raises(ToolError, match="read only from inside"):
        await _get_session_impl(runtime, world.auth(), "ses_successor", outside)
    with pytest.raises(ToolError, match="read only from inside"):
        await _list_session_events_impl(
            runtime, world.auth(), "ses_successor", None, None, None, outside
        )
    with pytest.raises(ToolError, match="read only from inside"):
        await _continue_turn_impl(runtime, world.agent_key_auth(), "ses_successor", "hi")
    assert world.sent == []


async def test_a_session_stamped_sealed_by_the_first_release_stays_sealed_to_its_thread(
    world: _World,
) -> None:
    """#337 wrote a bare "true": read as the stamped channel and thread both."""
    world.add_session(
        "ses_acme", daimon_channel=_SEALED, daimon_thread="thr-1", daimon_sealed="true"
    )
    same = await world.origin(_SEALED, "thr-1")
    sibling = await world.origin(_SEALED, "thr-2")
    outside = await world.origin(_OPEN, "thr-b")

    await _list_session_events_impl(
        world.runtime(), world.auth(), "ses_acme", None, None, None, same
    )
    for origin in (sibling, outside):
        with pytest.raises(ToolError, match="read only from inside"):
            await _list_session_events_impl(
                world.runtime(), world.auth(), "ses_acme", None, None, None, origin
            )


# --- a thread sealed twice: under its parent's seal and on its own -----------


async def test_unsealing_the_parent_keeps_a_thread_sealed_on_its_own_sealed(
    world: _World,
) -> None:
    """Parent and thread both sealed when the conversation ran; the parent is
    unsealed later. The thread's own seal still holds: siblings are refused."""
    from daimon.core.session_seal import origin_stamp

    world.add_session(
        "ses_thread",
        **origin_stamp(channel_id=_SEALED, thread_id="thr-1", seal={_SEALED, "thr-1"}),
    )
    same = await world.origin(_SEALED, "thr-1")
    sibling = await world.origin(_SEALED, "thr-2")
    await world.seal("thr-1")

    with pytest.raises(ToolError, match="read only from inside"):
        await _list_session_events_impl(
            world.runtime(), world.auth(), "ses_thread", None, None, None, sibling
        )
    await _list_session_events_impl(
        world.runtime(), world.auth(), "ses_thread", None, None, None, same
    )


@pytest.mark.parametrize(
    ("platform", "channel", "thread", "sibling_thread", "thread_seal"),
    [
        ("discord", _SEALED, "thr-1", "thr-2", "thr-1"),
        ("slack", "C1", "1700000000.000100", "1700000000.000999", "C1:1700000000.000100"),
    ],
)
async def test_a_thread_sealed_twice_stays_its_own_through_every_unseal(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    platform: str,
    channel: str,
    thread: str,
    sibling_thread: str,
    thread_seal: str,
) -> None:
    """Both seals from the start, as admit() records them; then the thread
    seal is removed, then every seal: the thread reads, a sibling never does."""
    from daimon.core.session_seal import origin_stamp

    world = await _world(db_session, sessionmaker, platform=platform)
    await world.seal(channel, thread_seal)
    world.add_session(
        "ses_thread",
        **origin_stamp(channel_id=channel, thread_id=thread, seal={channel, thread_seal}),
    )
    same = await world.origin(channel, thread)
    sibling = await world.origin(channel, sibling_thread)

    for policy in ((channel,), ()):
        await world.seal(*policy)
        listed = await _list_sessions_impl(world.runtime(), world.auth(), None, None, same)
        assert [s.id for s in listed] == ["ses_thread"], policy
        assert (
            await _list_sessions_impl(world.runtime(), world.auth(), None, None, sibling) == []
        ), policy


async def test_unsealing_the_parent_keeps_a_slack_thread_sealed_on_its_own_sealed(
    db_session: AsyncSession, sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    from daimon.core.session_seal import origin_stamp

    world = await _world(db_session, sessionmaker, platform="slack")
    world.add_session(
        "ses_thread",
        **origin_stamp(
            channel_id="C1",
            thread_id="1700000000.000100",
            seal={"C1", "C1:1700000000.000100"},
        ),
    )
    same = await world.origin("C1", "1700000000.000100")
    sibling = await world.origin("C1", "1700000000.000999")
    await world.seal("C1:1700000000.000100")

    assert await _list_sessions_impl(world.runtime(), world.auth(), None, None, sibling) == []
    listed = await _list_sessions_impl(world.runtime(), world.auth(), None, None, same)
    assert [s.id for s in listed] == ["ses_thread"]


async def test_unsealing_the_thread_keeps_the_parent_seal(world: _World) -> None:
    from daimon.core.session_seal import origin_stamp

    world.add_session(
        "ses_thread",
        **origin_stamp(channel_id=_SEALED, thread_id="thr-1", seal={_SEALED, "thr-1"}),
    )
    sibling = await world.origin(_SEALED, "thr-2")
    outside = await world.origin(_OPEN, "thr-b")
    await world.seal(_SEALED)

    for origin in (sibling, outside):
        with pytest.raises(ToolError, match="read only from inside"):
            await _list_session_events_impl(
                world.runtime(), world.auth(), "ses_thread", None, None, None, origin
            )


# --- a pin binds a signed bearer with no platform user too ------------------


def _bearer_app(world: _World) -> Any:
    return create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(
                jwt_secret=SecretStr(_SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            ),
            _env_file=None,  # type: ignore[call-arg]  # isolate from repo .env
        ),
        sessionmaker=world.sessionmaker,
        anthropic=world.runtime().client,
    )


async def _bearer(world: _World, role: Role) -> str:
    from daimon.core.stores.accounts import set_role
    from daimon.core.stores.tenants import get_tenant
    from daimon.testing.factories import make_account

    tenant = await get_tenant(world.db, world.tenant_id)
    assert tenant is not None
    account = await make_account(world.db, tenant=tenant)
    await set_role(world.db, account.id, role)
    await world.db.commit()
    world.add_session("ses_headless", daimon_agent_chat="true")
    world.sessions["ses_headless"]["metadata"]["daimon_account"] = str(account.id)
    agent_id = derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=_AGENT)
    async with world.sessionmaker.begin() as session:
        # A coding key is held to its holder owning the agent (or being an admin).
        await set_owner(
            session,
            tenant_id=world.tenant_id,
            agent_id=agent_id,
            owner_account_id=account.id,
            source="admin_assigned",
        )
        return await mint_agent_mcp_token(
            session,
            account_id=account.id,
            tenant_id=world.tenant_id,
            secret=_SECRET,
            now=dt.datetime.now(dt.UTC),
            agent_id=agent_id,
            label=None,
        )


async def _pin(world: _World, agent: str) -> None:
    await set_access_policy(
        world.db,
        tenant_id=world.tenant_id,
        policy=TenantAccessPolicy(agent_channel_pins={agent: (_SEALED,)}),
    )
    await world.db.commit()


@pytest.mark.parametrize("role", [Role.USER, Role.ADMIN])
@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("continue_turn", {"handle": "ses_headless", "message": "run despite the pin"}),
        ("ask", {"handle": "ses_headless", "message": "run despite the pin"}),
    ],
    ids=["continue_turn", "ask-resume"],
)
async def test_a_signed_bearer_with_no_platform_user_is_held_to_a_pin(
    world: _World, role: Role, tool: str, arguments: dict[str, object]
) -> None:
    """No platform user skips billing, not security: the pin still applies, admins too."""
    token = await _bearer(world, role)
    await _pin(world, "acme-project")

    result = await call_mcp_tool(_bearer_app(world), token=token, name=tool, arguments=arguments)

    assert result["result"].get("isError"), result
    assert "rule runs it only in certain channels" in str(result)
    assert world.sent == [], "a refused turn must never reach the session"


async def test_a_signed_bearer_new_turn_on_a_pinned_agent_is_refused(world: _World) -> None:
    from unittest.mock import AsyncMock, patch

    token = await _bearer(world, Role.ADMIN)
    await _pin(world, "acme-project")
    create = AsyncMock(side_effect=AssertionError("a pinned agent must not start"))

    with patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create):
        result = await call_mcp_tool(
            _bearer_app(world), token=token, name="start_turn", arguments={"message": "hi"}
        )

    assert result["result"].get("isError") and "rule runs it only in certain channels" in str(
        result
    ), result
    create.assert_not_awaited()


async def test_a_signed_bearer_runs_an_unpinned_agent(world: _World) -> None:
    token = await _bearer(world, Role.USER)
    await _pin(world, "another-agent")

    result = await call_mcp_tool(
        _bearer_app(world),
        token=token,
        name="continue_turn",
        arguments={"handle": "ses_headless", "message": "go"},
    )

    assert not result["result"].get("isError"), result
    assert world.sent == ["ses_headless"]


async def test_a_signed_bearer_is_refused_when_the_policy_cannot_be_read(world: _World) -> None:
    from unittest.mock import AsyncMock, patch

    from sqlalchemy import text

    token = await _bearer(world, Role.USER)
    await world.db.execute(
        text(
            "INSERT INTO tenant_access_policies (tenant_id, policy) "
            "VALUES (:t, CAST('{\"bogus\": true}' AS jsonb)) "
            "ON CONFLICT (tenant_id) DO UPDATE SET policy = EXCLUDED.policy"
        ),
        {"t": world.tenant_id},
    )
    await world.db.commit()

    create = AsyncMock(side_effect=AssertionError("an unreadable policy must not start"))
    with patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create):
        result = await call_mcp_tool(
            _bearer_app(world), token=token, name="start_turn", arguments={"message": "go"}
        )

    assert result["result"].get("isError"), result
    assert "access settings here can't be read" in str(result), result
    create.assert_not_awaited()
    assert world.sent == []


async def _register_long_job(world: _World, **stamps: str):
    from decimal import Decimal

    from daimon.core.config import LongJobsSettings
    from daimon.core.long_job_models import LongJob
    from daimon.core.stores import long_jobs as store
    from daimon.core.stores.domain import FeatureTarget
    from daimon.core.stores.feature_values import set_feature_value

    now = dt.datetime.now(dt.UTC)
    job = LongJob(
        id=uuid.uuid4(),
        tenant_id=world.tenant_id,
        owner_account_id=world.account_id,
        owner_external_user_id="user",
        agent_id=_AGENT,
        agent_name="worker",
        agent_version=1,
        environment_id="private-env",
        environment_updated_at=now,
        platform="discord",
        parent_channel_id=_SEALED,
        thread_id="thread",
        parent_session_id="ses_parent",
        tool_use_id="call",
        command=_SEALED_TOPIC,
        title="private job title",
        summary="private output summary",
        output_files=["private-output.csv"],
        deadline_minutes=60,
        max_usd=Decimal("5"),
        state="queued",
        version=0,
        created_at=now,
        source_metadata=stamps,
    )
    async with world.sessionmaker.begin() as db:
        await set_feature_value(
            db,
            tenant_id=world.tenant_id,
            target=FeatureTarget("workspace"),
            key="long_jobs",
            value="on",
            set_by=None,
            surface="chat",
        )
        await store.register(db, job, ceilings=LongJobsSettings())
    return job


@pytest.mark.parametrize("private", [False, True])
@pytest.mark.parametrize("admin", [False, True])
async def test_long_job_source_and_worker_remain_private_after_unseal(
    world, monkeypatch, private, admin
):
    import json
    from dataclasses import replace
    from unittest.mock import AsyncMock

    from daimon.adapters.mcp.tools import _long_job_access as access_tools
    from daimon.adapters.mcp.tools import long_jobs as tools
    from fastmcp import Client, FastMCP

    await world.seal(_SEALED)
    stamps = dict(daimon_channel=_SEALED, daimon_thread="thread", daimon_sealed=_SEALED)
    if private:
        stamps["daimon_private_dm"] = "private-grant"
    job = await _register_long_job(world, **stamps)
    world.add_session("ses_parent", **stamps)
    world.add_session("ses_worker", daimon_long_job=str(job.id), **stamps)
    runtime = world.runtime()
    auth = world.auth()
    if admin:
        auth = replace(auth, account_id=uuid.uuid4(), role=Role.ADMIN)
    monkeypatch.setattr(tools, "_auth", AsyncMock(return_value=auth))
    monkeypatch.setattr(access_tools, "fresh_admin", AsyncMock(return_value=admin))
    mcp = FastMCP("source privacy regression")
    tools.register_long_job_tools(mcp, runtime)
    try:
        async with Client(mcp) as client:
            for unsealed in (False, True):
                if unsealed:
                    await world.seal()
                for sid in ("ses_parent", "ses_worker"):
                    with pytest.raises(ToolError):
                        await _list_session_events_impl(runtime, auth, sid, None, None, None)
                result = await client.call_tool("get_long_job", {"job_id": str(job.id)})
                redacted = json.loads(result.content[0].text)
                assert redacted["source"] == "source restricted"
                assert "command" not in redacted and "summary" not in redacted
                listing = await client.call_tool("list_long_jobs", {})
                assert json.loads(listing.content[0].text) == [redacted]
            inside = await world.origin(_SEALED, "thread")
            if not private and not admin:
                result = await client.call_tool(
                    "get_long_job", {"job_id": str(job.id), "origin_context_id": inside}
                )
                assert _SEALED_TOPIC in result.content[0].text
            cancelled = await client.call_tool("cancel_long_job", {"job_id": str(job.id)})
            assert set(json.loads(cancelled.content[0].text)) == {"id", "state", "owner_account_id"}
    finally:
        await runtime.client.close()


@pytest.mark.parametrize(
    "caller_kind,sealed,inside,readable",
    [
        ("owner", False, False, True),
        ("owner", True, False, False),
        ("owner", True, True, True),
        ("admin", False, False, True),
        ("admin_chat", False, False, True),
        ("admin_chat", True, False, False),
        ("admin_chat", True, True, True),
        ("member", False, False, False),
        ("foreign_admin", False, False, False),
    ],
)
async def test_long_job_act_read_invariant(
    world: _World, monkeypatch, caller_kind, sealed, inside, readable
):
    import json
    from dataclasses import replace
    from unittest.mock import AsyncMock

    from daimon.adapters.mcp.tools import _long_job_access as access_tools
    from daimon.adapters.mcp.tools import long_jobs as tools
    from daimon.core.stores import long_jobs as store
    from daimon.testing.factories import make_account
    from fastmcp import Client, FastMCP

    stamps = dict(daimon_channel=_SEALED, daimon_thread="thread")
    if sealed:
        await world.seal(_SEALED)
        stamps["daimon_sealed"] = _SEALED
    job = await _register_long_job(world, **stamps)
    runtime = world.runtime()
    auth = world.auth(platform_user_id="caller")
    admin = caller_kind in {"admin", "admin_chat", "foreign_admin"}
    act = caller_kind in {"owner", "admin", "admin_chat"}
    if caller_kind != "owner":
        from daimon.core.stores.tenants import get_tenant

        async with world.sessionmaker.begin() as db:
            tenant = await get_tenant(db, world.tenant_id)
            assert tenant is not None
            account = await make_account(db, tenant=tenant)
        auth = replace(auth, account_id=account.id, role=Role.ADMIN if admin else Role.USER)
    if caller_kind == "admin":
        auth = replace(auth, chat_agent_id=None)
    if caller_kind == "foreign_admin":
        async with world.sessionmaker.begin() as db:
            foreign = await make_tenant(db, platform="discord", workspace_id=str(uuid.uuid4()))
            other = await make_account(db, tenant=foreign)
        auth = replace(auth, tenant_id=foreign.id, account_id=other.id)
    origin_id = None
    if inside:
        # A verified origin owned by the actual caller, in the job's source.
        now = dt.datetime.now(dt.UTC)
        async with world.sessionmaker.begin() as db:
            origin = await create_origin(
                db,
                tenant_id=auth.tenant_id,
                account_id=auth.account_id,
                platform="discord",
                parent_channel_id=_SEALED,
                thread_id="thread",
                responder_ma_agent_id=_AGENT,
                responder_name="acme-project",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=auth.role,
                now=now,
                expires_at=now + dt.timedelta(minutes=10),
                chat_session_id="test-session",
                sender_foreign=False,
                shared_channel=False,
            )
        origin_id = str(origin.id)
    monkeypatch.setattr(tools, "_auth", AsyncMock(return_value=auth))
    admin_lookup = AsyncMock(return_value=admin)
    monkeypatch.setattr(access_tools, "fresh_admin", admin_lookup)
    mcp = FastMCP("long job act/read contract")
    tools.register_long_job_tools(mcp, runtime)
    args = {"job_id": str(job.id)}
    list_args = {}
    if origin_id is not None:
        args["origin_context_id"] = origin_id
        list_args["origin_context_id"] = origin_id
    try:
        async with Client(mcp) as client:
            if not act:
                for tool in ("get_long_job", "cancel_long_job"):
                    with pytest.raises(ToolError, match="Long job not found"):
                        await client.call_tool(tool, args)
                listing = await client.call_tool("list_long_jobs", list_args)
                assert listing.data == []
            else:
                result = await client.call_tool("get_long_job", args)
                view = json.loads(result.content[0].text)
                listing = await client.call_tool("list_long_jobs", list_args)
                assert json.loads(listing.content[0].text) == [view]
                if readable:
                    assert view["command"] == job.command and view["summary"] == job.summary
                else:
                    assert set(view) == {
                        "id",
                        "state",
                        "owner_account_id",
                        "created_at",
                        "deadline_at",
                        "source",
                    }
                    assert view["source"] == "source restricted"
                cancelled = await client.call_tool("cancel_long_job", args)
                reply = json.loads(cancelled.content[0].text)
                assert reply == {
                    "id": str(job.id),
                    "state": job.state,
                    "owner_account_id": str(job.owner_account_id),
                }
        async with world.sessionmaker.begin() as db:
            await store.scope(db, job.tenant_id)
            audits = (
                (
                    await db.execute(
                        text(
                            "SELECT to_jsonb(a) FROM long_job_cancel_audit a "
                            "WHERE tenant_id=:tenant_id AND id=:job_id"
                        ),
                        {"tenant_id": job.tenant_id, "job_id": job.id},
                    )
                )
                .scalars()
                .all()
            )
            live = await store.get(
                db, job.id, tenant_id=job.tenant_id, owner_account_id=job.owner_account_id
            )
            assert live is not None and live.cancel_requested is act
            assert len(audits) == int(act)
            if act:
                audit = audits[0]
                assert set(audit) == {
                    "audit_id",
                    "tenant_id",
                    "id",
                    "state",
                    "owner_account_id",
                    "requested_by",
                    "requested_at",
                }
                assert audit["requested_by"] == str(auth.account_id)
                assert job.command not in json.dumps(audit) and job.summary not in json.dumps(audit)
    finally:
        await runtime.client.close()


@pytest.mark.parametrize(
    "failure", [ToolError("source proof unavailable"), RuntimeError("source lookup unavailable")]
)
async def test_long_job_cancel_survives_unavailable_source_proof(world, monkeypatch, failure):
    import json
    from unittest.mock import AsyncMock

    from daimon.adapters.mcp.tools import _long_job_access as access_tools
    from daimon.adapters.mcp.tools import long_jobs as tools
    from fastmcp import Client, FastMCP

    job = await _register_long_job(world, daimon_channel=_SEALED, daimon_thread="thread")
    runtime = world.runtime()
    monkeypatch.setattr(tools, "_auth", AsyncMock(return_value=world.auth()))
    monkeypatch.setattr(access_tools, "fresh_admin", AsyncMock(return_value=False))
    monkeypatch.setattr(
        access_tools,
        "source_metadata_readable",
        AsyncMock(side_effect=failure),
    )
    mcp = FastMCP("cancel without read")
    tools.register_long_job_tools(mcp, runtime)
    try:
        async with Client(mcp) as client:
            result = await client.call_tool("get_long_job", {"job_id": str(job.id)})
            assert json.loads(result.content[0].text)["source"] == "source restricted"
            result = await client.call_tool("cancel_long_job", {"job_id": str(job.id)})
            assert set(json.loads(result.content[0].text)) == {"id", "state", "owner_account_id"}
    finally:
        await runtime.client.close()


@pytest.mark.parametrize(
    "hold_kind,readable",
    [("none", True), ("plain", True), ("relay", False)],
)
async def test_stored_compute_and_job_output_is_refused_to_a_relay_hold_only(
    world: _World, monkeypatch, hold_kind, readable
):
    """`compute_task_result` and `get_long_job` read a stored row through the source check.

    A relay hold reads none, though the row ran in its own channel; a plain hold
    and an unheld turn read exactly what they did before.
    """
    from dataclasses import replace
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from daimon.adapters.mcp.tools import _long_job_access as access_tools
    from daimon.adapters.mcp.tools._long_job_access import LongJobCaller, long_job_access
    from daimon.adapters.mcp.tools.compute import _readable  # pyright: ignore[reportPrivateUsage]
    from daimon.core.turn_hold import TurnHold

    stamps = dict(daimon_channel=_SEALED, daimon_thread="thread")
    hold = {
        "none": None,
        "plain": TurnHold(world.platform, _SEALED, client=False),
        "relay": TurnHold(world.platform, _SEALED, client=False, relay=True),
    }[hold_kind]
    auth = replace(world.auth(), hold=hold)
    runtime = world.runtime()
    monkeypatch.setattr(access_tools, "fresh_admin", AsyncMock(return_value=False))
    try:
        # The stored compute row behind compute_task_result, status and the rest.
        session = SimpleNamespace(source_metadata=stamps)
        if readable:
            await _readable(runtime, auth, "", session)  # pyright: ignore[reportArgumentType]
        else:
            with pytest.raises(ToolError):
                await _readable(runtime, auth, "", session)  # pyright: ignore[reportArgumentType]
        # The stored job summary behind get_long_job.
        job = await _register_long_job(world, **stamps)
        caller = await LongJobCaller.load(runtime, auth, None)
        access = await long_job_access(caller, job)
        assert access.act
        assert access.read is readable
    finally:
        await runtime.client.close()


async def test_an_agent_chat_machines_source_reads_as_its_own_session_does(world: _World) -> None:
    """What a launch from agent chat records (`compute._agent_chat_source`) reads for its own
    session's credential, which names no origin. A session in a sealed channel stamps that
    channel and seal, so only a credential inside the seal reads it."""
    from dataclasses import replace
    from types import SimpleNamespace

    from daimon.adapters.mcp.tools.compute import (  # pyright: ignore[reportPrivateUsage]
        _agent_chat_source,
        _readable,
    )
    from daimon.core.compute_sessions import ComputePlace

    await world.seal(_SEALED)
    auth = world.auth(is_chat_execution=True)
    place = ComputePlace(world.platform, "agentchat:test-session", _AGENT, "acme-project", None)
    in_seal = replace(auth, seal_ids=frozenset({_SEALED}))
    sealed = replace(place, feature_channel_id=_SEALED)
    runtime = world.runtime()
    try:
        own = SimpleNamespace(source_metadata=_agent_chat_source(auth, place))
        await _readable(runtime, auth, None, own)  # pyright: ignore[reportArgumentType]
        kept = SimpleNamespace(source_metadata=_agent_chat_source(in_seal, sealed))
        await _readable(runtime, in_seal, None, kept)  # pyright: ignore[reportArgumentType]
        with pytest.raises(ToolError, match="can no longer read the source conversation"):
            await _readable(runtime, auth, None, kept)  # pyright: ignore[reportArgumentType]
    finally:
        await runtime.client.close()
