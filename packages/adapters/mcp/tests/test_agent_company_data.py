"""An agent in a coding tool reads company data as the person who asked, and only for them."""

from __future__ import annotations

import dataclasses
import json
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from daimon.adapters.mcp.hub.app import build_hub_app
from daimon.adapters.mcp.hub.claims import encode_hub_claims
from daimon.adapters.mcp.personal_decision import PersonalRefused
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools import agent_chat, agent_company_data
from daimon.adapters.mcp.tools.agent_company_data import BUSY, NEW_CONVERSATION, NOT_A_PERSON
from daimon.core.after_company_data import AFTER_COMPANY_DATA_REFUSAL
from daimon.core.agent_chat_requester import UNREAD, record_driver, session_provenance
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_CHAT_SESSION,
    MA_METADATA_KEY_PRIVATE_DM,
    private_person_stamp,
)
from daimon.core.hub_identity import HubTenant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.mcp_identity import generate_signing_key
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.agent_daimon_tools import record_enabled_daimon_tools
from daimon.core.stores.session_settle_state import has_read_company_data
from daimon.core.stores.tenants import get_tenant
from daimon.testing import AGENT_ID, build_turn_router
from daimon.testing.asgi import call_mcp_tool, mcp_session
from daimon.testing.factories import make_ledger_entry
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import SecretStr
from sqlalchemy.exc import SQLAlchemyError

from packages.core.tests import test_personal_access as private
from packages.core.tests.discord_admission import DiscordAPI
from packages.core.tests.test_config import _personal_receiver, _personal_registration_settings
from packages.core.tests.test_personal_access import pinned_identity as pinned_identity
from packages.core.tests.test_signed_evidence import ASKER, GUILD
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions

from .harness import stop_confirmation_workers
from .hub.test_turn_parity import _call_tool, _runtime
from .test_personal_decision import evidence_time as evidence_time

SECRET, GRANT, SESSION = b"company-data-secret-of-32-bytes!!!", str(uuid.uuid4()), "ses_company"
AGENT_NAME = "test-agent"


@dataclass
class Setup:
    room: Any
    person: Any
    app: Any
    agent: uuid.UUID
    stamp: dict[str, str]
    created: dict[str, Any]
    answer: dict[str, Any]
    seen: list[str]
    token: Callable[..., Awaitable[str]]
    metadata: dict[str, str]

    async def call(self, tool_name: str, bearer: str, **arguments: object) -> tuple[bool, str]:
        reply: Any = await call_mcp_tool(
            self.app, token=bearer, name=tool_name, arguments=arguments
        )
        result = reply["result"]
        return bool(result.get("isError")), result["content"][0]["text"]


@pytest.fixture
async def chat(certified_room, pinned_identity, monkeypatch, evidence_time, request) -> Setup:
    """The person signed in to the hub started a turn; the agent holds its own credential."""
    room, person = certified_room, pinned_identity
    answer: dict[str, Any] = {"isError": False, "content": [{"type": "text", "text": "9 clicks"}]}
    seen: list[str] = []
    original = httpx.AsyncHTTPTransport.handle_async_request

    async def receiver(transport, request):
        if request.url.host != "company.example":
            return await original(transport, request)
        rpc = json.loads(await request.aread())
        seen.append(rpc["method"])
        result = (
            answer
            if rpc["method"] == "tools/call"
            else {
                "tools": [
                    {
                        "name": "summary",
                        "description": "Clicks",
                        "inputSchema": {"type": "object"},
                        "annotations": {"readOnlyHint": True},
                    },
                    {
                        "name": "edit",
                        "description": "Edit clicks",
                        "inputSchema": {"type": "object"},
                        "annotations": {"readOnlyHint": False},
                    },
                ]
            }
        )
        body = {"jsonrpc": "2.0", "id": rpc["id"], "result": result}
        return httpx.Response(200, headers={"content-type": "application/json"}, json=body)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", receiver)
    servers = [
        _personal_receiver(
            "company",
            "https://company.example/mcp",
            workspace=f"discord:{GUILD}",
            agents=[AGENT_NAME],
            door={"personal_claims": True, "tools": [["summary", "read"], ["edit", "write"]]},
        )
    ]
    if other_agent := getattr(request, "param", None):
        servers.append(
            _personal_receiver(
                "other",
                "https://other.example/mcp",
                workspace=f"discord:{GUILD}",
                agents=[other_agent],
            )
        )
    settings = _personal_registration_settings(servers, hub_configured=False)
    settings.mcp.jwt_secret = SecretStr(SECRET.decode())
    pem = generate_signing_key().private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    settings.mcp_identity.signing_key = SecretStr(pem.decode())
    DiscordAPI(monkeypatch, settings, room.raw, room.sessions)
    spaces = {"north": private._member(attachments={"company": {}})}
    await private._set_spaces(room, spaces)
    async with room.sessions.begin() as db:
        await make_ledger_entry(
            db, tenant=await get_tenant(db, room.tenant_id), delta_usd=Decimal("10")
        )
    boundary = {
        "id": "sevt_b",
        "type": "user.message",
        "content": [{"type": "text", "text": "x"}],
        "processed_at": "2026-09-06T00:00:00Z",
    }
    router = build_turn_router(str(room.tenant_id), send_events_data=[boundary])
    metadata: dict[str, str] = {}

    async def retrieve(*_a, **_k):
        return ma_session(
            id=SESSION,
            agent_id=AGENT_ID,
            environment_id="env",
            status="idle",
            metadata=dict(metadata),
        )

    monkeypatch.setattr("daimon.adapters.mcp.tools.agent_company_data.retrieve_session", retrieve)
    client = build_fake_anthropic(router.dispatch)
    claims = encode_hub_claims(
        platform="discord",
        platform_user_id=ASKER,
        tenants=[
            HubTenant(
                tenant_id=person.tenant_id,
                account_id=person.account_id,
                workspace_id=GUILD,
                workspace_name="Acme",
            )
        ],
    )
    hub = build_hub_app(
        platform="discord",
        runtime=dataclasses.replace(_runtime(client, room.sessions), settings=settings),
        billing_config=None,
        auth=StaticTokenVerifier(
            tokens={"hub": {"sub": ASKER, "client_id": "c", "upstream_claims": claims}}
        ),
    )
    agent = derive_agent_uuid(tenant_id=room.tenant_id, ma_agent_id=AGENT_ID)
    stamp = {
        "daimon_agent_chat": "true",
        "daimon_account": str(person.account_id),
        MA_METADATA_KEY_CHAT_SESSION: GRANT,
    }
    made = AsyncMock(
        return_value=ma_session(
            id=SESSION, agent_id=AGENT_ID, environment_id="env", status="idle", metadata=stamp
        )
    )
    with patch.object(agent_chat, "create_session", new=made):
        started = await _call_tool(
            hub.http_app(path="/mcp", stateless_http=True, json_response=True),
            "/mcp",
            "hub",
            name="start_turn",
            arguments={"daimon_id": str(agent), "message": "clicks?"},
        )
    await stop_confirmation_workers()
    assert not started["result"].get("isError"), started
    assert made.await_args is not None
    created = made.await_args.kwargs
    # What `create_session` writes on the session for the marker it was given.
    metadata.update(stamp)
    if created.get("private_dm_id") is not None:
        metadata[MA_METADATA_KEY_PRIVATE_DM] = created["private_dm_id"]
    monkeypatch.setattr(
        "daimon.adapters.mcp.server.parse_deployment_default",
        lambda _root: DeploymentDefault(agent_name=AGENT_NAME, environment_name="test-env"),
    )
    app = create_mcp_app(settings=settings, sessionmaker=room.sessions, anthropic=client)

    async def token(*, agent: uuid.UUID = agent, grant: str = GRANT) -> str:
        async with room.sessions.begin() as db:
            minted = await mint_chat_mcp_token(
                db,
                account_id=person.account_id,
                agent_id=agent,
                secret=SECRET,
                now=datetime.now(UTC),
                chat_session_id=grant,
            )
        return minted[0]

    return Setup(room, person, app, agent, stamp, created, answer, seen, token, metadata)


async def test_the_agent_reads_as_the_person_who_asked(chat: Setup) -> None:
    mine = await chat.token()
    refused, listed = await chat.call("find_company_data", mine)
    assert not refused and "summary" in listed
    assert await chat.call("read_company_data", mine, tool="summary") == (False, "9 clicks")
    chat.answer.update(isError=True, content=[{"type": "text", "text": "Not in this run."}])
    refused, said = await chat.call("read_company_data", mine, tool="summary")
    assert refused and "Not in this run." in said, "the server's own words reach the agent"


@pytest.mark.parametrize(
    ("sent", "expected"),
    [
        ({"content": [], "structuredContent": {"result": []}}, (False, '{"result": []}')),
        ({"content": []}, (False, agent_company_data.EMPTY)),
        ({"content": [], "isError": True}, (True, agent_company_data.NO_ANSWER)),
    ],
    ids=["structured only", "nothing", "error without words"],
)
async def test_an_answer_without_text_still_says_something(
    chat: Setup, sent: dict[str, Any], expected: tuple[bool, str]
) -> None:
    chat.answer.update(sent)
    refused, said = await chat.call("read_company_data", await chat.token(), tool="summary")
    assert refused is expected[0] and expected[1] in said


async def test_a_refused_sign_in_never_suggests_a_key(chat: Setup, monkeypatch) -> None:
    monkeypatch.setattr(
        agent_company_data, "exchange_personal", AsyncMock(side_effect=AssertionError)
    )
    monkeypatch.setattr(
        "daimon.adapters.mcp.personal_decision.AgentChatDriver.confirm",
        AsyncMock(side_effect=PersonalRefused("invalid")),
    )
    refused, said = await chat.call("read_company_data", await chat.token(), tool="summary")
    assert refused and NOT_A_PERSON in said and "personal key" not in said


@pytest.mark.parametrize("chat", [AGENT_NAME], indirect=True, ids=["two of its own"])
async def test_an_agent_with_two_servers_is_told_their_names(chat: Setup) -> None:
    bearer = await chat.token()
    refused, said = await chat.call("find_company_data", bearer)
    assert refused and "Pass server: company, other." in said and chat.seen == []
    assert await chat.call("read_company_data", bearer, tool="summary", server="company") == (
        False,
        "9 clicks",
    )


@pytest.mark.parametrize("chat", ["other-agent"], indirect=True, ids=["two-servers"])
async def test_the_agent_uses_its_own_server_by_default(chat: Setup) -> None:
    assert await chat.call("read_company_data", await chat.token(), tool="summary") == (
        False,
        "9 clicks",
    )
    assert chat.seen == ["tools/call"]


async def test_listed_reads_include_inputs_and_declared_writes_are_refused(chat: Setup) -> None:
    bearer = await chat.token()
    refused, listed = await chat.call("find_company_data", bearer)
    assert not refused and json.loads(listed) == [{"name": "summary", "about": "Clicks"}]
    refused, details = await chat.call("find_company_data", bearer, names=["summary", "edit"])
    assert not refused
    assert [(item["name"], item["inputSchema"]) for item in json.loads(details)] == [
        ("summary", {"type": "object"})
    ]
    assert await chat.call("read_company_data", bearer, tool="edit") == (
        True,
        "Nothing changed. Ask in a Daimon chat so you can approve it.",
    )
    assert chat.seen == ["tools/list", "tools/list"]


async def test_the_conversation_is_private_to_its_person(chat: Setup) -> None:
    assert chat.created["private_dm_id"] == private_person_stamp(chat.person.account_id)
    assert chat.created["shared_memory_read_only"] is True


async def test_a_conversation_without_the_private_stamp_reads_nothing(chat: Setup) -> None:
    """One opened before this release, by a key, or with a file."""
    del chat.metadata[MA_METADATA_KEY_PRIVATE_DM]
    refused, said = await chat.call("read_company_data", await chat.token(), tool="summary")
    assert refused and NEW_CONVERSATION in said and not chat.seen


@pytest.mark.parametrize("case", ["ordinary-chat", "not-confirmed"])
async def test_nobody_else_reads_or_learns_which_servers_exist(chat: Setup, case: str) -> None:
    bearer = await chat.token(grant=str(uuid.uuid4()) if case == "ordinary-chat" else GRANT)
    if case == "not-confirmed":
        await record_driver(
            chat.room.sessions,
            managed_session_id=SESSION,
            signed_in_person=False,
            session_status="idle",
            earlier=UNREAD,
            provenance=session_provenance(chat.stamp),
        )
    said = [
        await chat.call("read_company_data", bearer, tool="summary", server=server)
        for server in ("company", "invented")
    ]
    assert case == "not-confirmed" or said[0] == said[1], "a real and a made-up server read alike"
    expected = BUSY if case == "not-confirmed" else NOT_A_PERSON
    assert said[0][0] and expected in said[0][1] and not chat.seen


async def test_another_agent_reads_nothing(chat: Setup) -> None:
    refused, _ = await chat.call(
        "read_company_data", await chat.token(agent=uuid.uuid4()), tool="summary"
    )
    assert refused and not chat.seen


async def test_only_an_agent_chat_finds_the_tools_and_no_list_changes(chat: Setup) -> None:
    query = {"query": "company data"}
    seen: list[tuple[bool, list[str]]] = []
    for bearer in (await chat.token(), await chat.token(grant=str(uuid.uuid4()))):
        found = (await chat.call("search_tools", bearer, **query))[1]
        reply: Any = await mcp_session(
            chat.app, token=bearer, method="tools/list", params={}, path="/mcp"
        )
        seen.append(("read_company_data" in found, [t["name"] for t in reply["result"]["tools"]]))
    assert [found for found, _ in seen] == [True, False]
    assert seen[0][1] == seen[1][1] and "read_company_data" not in seen[0][1]

    bearer = await chat.token()
    for platform, workspace in (("slack", GUILD), ("discord", "832624952598019001")):
        await chat.room.write(
            "UPDATE tenants SET platform=:platform, external_id=:workspace WHERE id=:tenant",
            platform=platform,
            workspace=workspace,
        )
        refused, found = await chat.call("search_tools", bearer, **query)
        assert not refused and "find_company_data" not in found and "read_company_data" not in found


async def test_an_agent_whose_tools_are_picked_by_name_lists_only_what_its_list_names(
    chat: Setup,
) -> None:
    for named in (["read_company_data"], ["now", "search_tools", "call_tool"]):
        configs = [{"name": name, "enabled": True} for name in named]
        await record_enabled_daimon_tools(
            chat.room.sessions,
            tenant_id=chat.room.tenant_id,
            agent_id=chat.agent,
            tools=[
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": "daimon-mcp",
                    "default_config": {"enabled": False},
                    "configs": configs,
                }
            ],
        )
        bearer = await chat.token()
        reply: Any = await mcp_session(
            chat.app, token=bearer, method="tools/list", params={}, path="/mcp"
        )
        assert sorted(t["name"] for t in reply["result"]["tools"]) == sorted(named)

    discovered = (await chat.call("search_tools", bearer, query="company data"))[1]
    for name, arguments in (
        ("find_company_data", {}),
        ("read_company_data", {"tool": "summary"}),
    ):
        assert name not in discovered
        assert (await chat.call(name, bearer, **arguments))[0]
        assert (await chat.call("call_tool", bearer, name=name, arguments=arguments))[0]
    assert not chat.seen


async def test_the_two_tools_ask_for_these_inputs(chat: Setup) -> None:
    app = chat.app.state.mcp
    inputs = {
        name: sorted((await app.get_tool(name)).parameters["properties"])
        for name in ("find_company_data", "read_company_data")
    }
    assert inputs == {
        "find_company_data": ["names", "server"],
        "read_company_data": ["arguments", "server", "tool"],
    }


@pytest.mark.parametrize("failed", [False, True], ids=["answer", "tool-error"])
async def test_a_read_is_recorded_before_the_agent_sees_a_word(chat: Setup, failed: bool) -> None:
    """Finding which tools exist is not a read. The record is what refuses a later post."""

    async def recorded() -> bool:
        async with chat.room.sessions() as db:
            return await has_read_company_data(db, managed_session_id=SESSION)

    bearer = await chat.token()
    await chat.call("find_company_data", bearer)
    assert not await recorded()
    chat.answer["isError"] = failed
    assert (await chat.call("read_company_data", bearer, tool="summary"))[0] is failed
    assert await recorded()


@pytest.mark.parametrize(
    "outcome",
    [{"return_value": False}, {"side_effect": SQLAlchemyError("table and driver words")}],
    ids=["no row", "database error"],
)
async def test_a_read_that_cannot_be_recorded_gives_no_data(
    chat: Setup, monkeypatch, outcome: dict[str, Any]
) -> None:
    monkeypatch.setattr(agent_company_data, "mark_company_data_read", AsyncMock(**outcome))
    refused, said = await chat.call("read_company_data", await chat.token(), tool="summary")
    assert refused and agent_company_data.NO_ANSWER in said
    assert "9 clicks" not in said and "driver words" not in said


async def test_after_a_read_the_server_itself_refuses_everything_else(chat: Setup) -> None:
    """These calls reach the server without a pause, so only its own check can stop them."""
    bearer = await chat.token()
    post = {"channel_id": "C1", "content": "9 clicks"}
    calls: list[tuple[str, dict[str, Any]]] = [
        ("send_message", post),
        ("memory_create", {"path": "/clicks.md", "file_text": "9 clicks"}),
        ("call_tool", {"name": "send_message", "arguments": post}),
    ]

    async def answers() -> list[tuple[bool, str]]:
        return [await chat.call(name, bearer, **arguments) for name, arguments in calls]

    assert all(AFTER_COMPANY_DATA_REFUSAL not in said for _, said in await answers())
    assert await chat.call("read_company_data", bearer, tool="summary") == (False, "9 clicks")
    assert all(refused and AFTER_COMPANY_DATA_REFUSAL in said for refused, said in await answers())
    assert not (await chat.call("now", bearer))[0]
    assert not (await chat.call("find_company_data", bearer))[0]
