"""An agent in a coding tool reads company data as the person who asked, and only for them."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from functools import partial
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from cryptography.hazmat.primitives import serialization
from daimon.adapters.mcp.company_data_changes import ChangeDesk
from daimon.adapters.mcp.hub.app import build_hub_app
from daimon.adapters.mcp.hub.claims import encode_hub_claims
from daimon.adapters.mcp.personal_decision import PersonalRefused
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools import agent_chat, agent_company_data
from daimon.adapters.mcp.tools._hub_budget import StampArrival
from daimon.adapters.mcp.tools.agent_company_data import BUSY, NEW_CONVERSATION, NOT_A_PERSON
from daimon.core.after_company_data import AFTER_COMPANY_DATA_REFUSAL
from daimon.core.agent_chat_requester import UNREAD, record_driver, session_provenance
from daimon.core.company_data_calls import CallLog
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_CHAT_SESSION,
    MA_METADATA_KEY_PRIVATE_DM,
    private_person_stamp,
)
from daimon.core.hub_identity import HubTenant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.mcp_identity import generate_signing_key, identity_signer
from daimon.core.membership import Membership
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.agent_daimon_tools import record_enabled_daimon_tools
from daimon.core.stores.company_data_changes import set_switch
from daimon.core.stores.session_settle_state import has_read_company_data
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workspace_members import replace_members
from daimon.testing import AGENT_ID, build_turn_router
from daimon.testing.asgi import call_mcp_tool, mcp_session
from daimon.testing.factories import make_ledger_entry, make_platform_principal
from daimon.testing.ma_models import ma_agent
from daimon.testing.membership import FixtureMembershipResolver
from daimon_door import Document, read_document
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, session_response
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import async_sessionmaker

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


def _card(*fields: tuple[str, str], question: str) -> dict[str, object]:
    return {
        "question": question,
        "button": "Yes",
        "done": "It was saved.",
        "private": False,
        "fields": [list(field) for field in fields],
    }


DOOR: dict[str, Any] = {
    "personal_claims": True,
    "tools": [
        ["summary", "read"],
        ["edit", "write"],
        ["share", "write"],
        ["chat", "write"],
    ],
    "cannot_undo": ["share"],
    "cards": {
        "edit": _card(("title", "Title"), question="Edit this page?"),
        "share": _card(
            ("team", "Team"),
            ("people[]", "Person {n}"),
            ("role", "Access"),
            question="Share this file?",
        ),
        "chat": _card(("title", "Title"), question="Send this mail?"),
    },
    "from_apps": {"edit": "everyday", "share": "sensitive", "chat": "chat_only"},
}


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
    hub: Any
    team_queries: list[tuple[dict[str, str], Document]]
    hub_events: list[dict[str, Any]]
    make_hub: Callable[..., Any]
    make_desk: Callable[..., ChangeDesk]
    provider_agent: BetaManagedAgentsAgent

    async def ask_hub(self, name: str, *, bearer: str = "hub", **arguments: object) -> Any:
        app = self.hub.http_app(path="/mcp", stateless_http=True, json_response=True)
        app.add_middleware(StampArrival)
        return (await _call_tool(app, "/mcp", bearer, name=name, arguments=arguments))["result"]

    async def call(self, tool_name: str, bearer: str, **arguments: object) -> tuple[bool, str]:
        reply: Any = await call_mcp_tool(
            self.app, token=bearer, name=tool_name, arguments=arguments
        )
        result = reply["result"]
        return bool(result.get("isError")), result["content"][0]["text"]


@pytest.fixture
async def chat(
    certified_room, pinned_identity, monkeypatch, evidence_time, request, db_nullpool_engine
):
    """The person signed in to the hub started a turn; the agent holds its own credential."""
    room, person = certified_room, pinned_identity
    answer: dict[str, Any] = {"isError": False, "content": [{"type": "text", "text": "9 clicks"}]}
    seen: list[str] = []
    team_queries: list[tuple[dict[str, str], Document]] = []
    variation = getattr(request, "param", None)
    door = DOOR
    if variation == "connected-teams":
        door = DOOR | {"tools": [*DOOR["tools"], ["connected_teams", "read"]]}
    if variation == "cardless":
        door = DOOR | {
            "tools": [*DOOR["tools"], ["rename", "write"]],
            "from_apps": {**DOOR["from_apps"], "rename": "everyday"},
        }
    tools = [
        {
            "name": name,
            "description": "Clicks" if name == "summary" else f"What {name} does",
            "inputSchema": {"type": "object"},
            "annotations": {
                "readOnlyHint": kind == "read",
                "destructiveHint": name in DOOR["cannot_undo"],
            },
        }
        for name, kind in door["tools"]
    ]
    original = httpx.AsyncHTTPTransport.handle_async_request

    async def receiver(transport, request):
        if request.url.host != "company.example":
            return await original(transport, request)
        rpc = json.loads(await request.aread())
        seen.append(rpc["method"])
        if rpc["method"] == "tools/call" and rpc["params"]["name"] == "connected_teams":
            params = rpc["params"]
            team_queries.append(
                (params["arguments"], read_document(params["_meta"]["daimon/audience"]))
            )
        result = answer if rpc["method"] == "tools/call" else {"tools": tools}
        body = {"jsonrpc": "2.0", "id": rpc["id"], "result": result}
        return httpx.Response(200, headers={"content-type": "application/json"}, json=body)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", receiver)
    servers = [
        _personal_receiver(
            "company",
            "https://company.example/mcp",
            workspace=f"discord:{GUILD}",
            agents=[AGENT_NAME],
            door=door,
        )
    ]
    if variation not in (None, "connected-teams", "cardless", "hub-replies"):
        servers.append(
            _personal_receiver(
                "other",
                "https://other.example/mcp",
                workspace=f"discord:{GUILD}",
                agents=[variation],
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
    provider_agent = ma_agent(id=AGENT_ID, name=AGENT_NAME, tenant_id=str(room.tenant_id))
    router = MARouter()
    router.add(
        "GET",
        rf"/v1/agents/{AGENT_ID}$",
        lambda _request, _match: httpx.Response(200, json=provider_agent.model_dump(mode="json")),
    )
    build_turn_router(str(room.tenant_id), send_events_data=[boundary], router=router)
    metadata: dict[str, str] = {}
    hub_events: list[dict[str, Any]] = []
    router.add(
        "GET",
        rf"/v1/sessions/{SESSION}$",
        lambda _request, _match: session_response(
            session_id=SESSION, status="idle", agent_id=AGENT_ID, metadata=dict(metadata)
        ),
    )
    router.add(
        "GET",
        rf"/v1/sessions/{SESSION}/events$",
        lambda _request, _match: httpx.Response(200, json={"data": hub_events, "next_page": None}),
    )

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
    tenant = HubTenant(
        tenant_id=person.tenant_id,
        account_id=person.account_id,
        workspace_id=GUILD,
        workspace_name="Acme",
    )
    claims = encode_hub_claims(platform="discord", platform_user_id=ASKER, tenants=[tenant])
    other = encode_hub_claims(platform="discord", platform_user_id="999", tenants=[tenant])
    signed_in = {"sub": ASKER, "client_id": "c", "upstream_claims": claims}
    later = int(datetime.now(UTC).timestamp()) + 3600
    tokens = {
        "hub": signed_in,
        "fresh": {**signed_in, "expires_at": later},
        "other": {**signed_in, "upstream_claims": other, "expires_at": later},
    }
    members = FixtureMembershipResolver(ASKER) if variation == "hub-replies" else None
    if members is not None:
        async with room.sessions.begin() as db:
            tenant = await get_tenant(db, room.tenant_id)
            assert tenant is not None
            roster = {ASKER: False}
            for bearer, user, admin in (
                ("member", "730000000000005001", False),
                ("admin", "730000000000005002", True),
            ):
                principal = await make_platform_principal(
                    db, platform="discord", external_id=user, tenant=tenant
                )
                roster[user] = admin
                members.members[user] = Membership(is_member=True, is_admin=admin)
                claims = encode_hub_claims(
                    platform="discord",
                    platform_user_id=user,
                    tenants=[
                        HubTenant(
                            tenant_id=tenant.id,
                            account_id=principal.account_id,
                            workspace_id=GUILD,
                            workspace_name="Acme",
                        )
                    ],
                )
                tokens[bearer] = {"sub": user, "client_id": "c", "upstream_claims": claims}
            await replace_members(
                db,
                tenant_id=tenant.id,
                members=roster,
                workspace_name="Acme",
                now=datetime.now(UTC),
            )

    def make_hub(**desk: Any) -> Any:
        return build_hub_app(
            platform="discord",
            runtime=dataclasses.replace(
                _runtime(client, room.sessions), settings=settings, membership_resolver=members
            ),
            billing_config=None,
            auth=StaticTokenVerifier(tokens=tokens),
            **desk,
        )

    hub = make_hub()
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
    calls = CallLog(async_sessionmaker(db_nullpool_engine, expire_on_commit=False), gather_s=0.01)
    app = create_mcp_app(
        settings=settings, sessionmaker=room.sessions, call_log=calls, anthropic=client
    )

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

    signer = identity_signer(settings.mcp_identity)
    assert signer is not None
    make_desk = partial(
        ChangeDesk,
        sessions=room.sessions,
        settings=settings,
        signer=signer,
        decide=app.state.decide_personal,
    )
    hub = make_hub(desk=app.state.change_desk, files=app.state.file_desk)
    yield Setup(
        room,
        person,
        app,
        agent,
        stamp,
        created,
        answer,
        seen,
        token,
        metadata,
        hub,
        team_queries,
        hub_events,
        make_hub,
        make_desk,
        provider_agent,
    )
    await calls.close()


async def test_the_agent_reads_as_the_person_who_asked(chat: Setup) -> None:
    mine = await chat.token()
    refused, listed = await chat.call("find_company_data", mine)
    assert not refused and "summary" in listed
    assert await chat.call("read_company_data", mine, tool="summary") == (False, "9 clicks")
    chat.answer.update(isError=True, content=[{"type": "text", "text": "Not in this run."}])
    refused, said = await chat.call("read_company_data", mine, tool="summary")
    assert refused and "Not in this run." in said, "the server's own words reach the agent"


async def test_each_read_is_one_row_the_refused_ones_too(chat: Setup) -> None:
    """Looking for tools is not a call. A made-up name is never stored."""
    mine = await chat.token()
    await chat.call("find_company_data", mine)
    await chat.call("read_company_data", mine, tool="summary", arguments={"q": "private-words"})
    await chat.call("read_company_data", mine, tool="invented-by-the-agent")
    chat.answer.update(isError=True)
    await chat.call("read_company_data", mine, tool="summary")
    del chat.metadata[MA_METADATA_KEY_PRIVATE_DM]
    await chat.call("read_company_data", mine, tool="summary")
    await chat.call("read_company_data", await chat.token(grant=str(uuid.uuid4())), tool="summary")
    async with asyncio.timeout(5):
        while len(rows := await _calls(chat)) < 5:
            await asyncio.sleep(0.05)
    assert [(row.tool, row.outcome, row.reason) for row in rows] == [
        ("summary", "answered", None),
        ("other", "refused", "tool"),
        ("summary", "tool_error", None),
        ("summary", "refused", "new_conversation"),
        ("summary", "refused", "not_a_person"),
    ]
    assert {(row.place, row.entry, row.server, row.account_id) for row in rows} == {
        ("app", "coding_tool", "company", chat.person.account_id)
    }
    assert "private-words" not in repr(rows)


async def _calls(chat: Setup) -> list[Any]:
    async with chat.room.sessions() as db:
        return list(await db.execute(text("SELECT * FROM company_data_calls ORDER BY at")))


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
    query = {"query": "company data Google file edit"}
    seen: list[tuple[bool, list[str]]] = []
    company_tools = {
        "find_company_data",
        "read_company_data",
        "prepare_company_data_change",
        "prepare_file_access",
        "edit_open_file",
    }
    for bearer in (await chat.token(), await chat.token(grant=str(uuid.uuid4()))):
        found = (await chat.call("search_tools", bearer, **query))[1]
        reply: Any = await mcp_session(
            chat.app, token=bearer, method="tools/list", params={}, path="/mcp"
        )
        discovered = {name for name in company_tools if name in found}
        assert discovered in (company_tools, set())
        seen.append((bool(discovered), [t["name"] for t in reply["result"]["tools"]]))
    assert [found for found, _ in seen] == [True, False]
    assert seen[0][1] == seen[1][1] and company_tools.isdisjoint(seen[0][1])

    bearer = await chat.token()
    for platform, workspace in (("slack", GUILD), ("discord", "832624952598019001")):
        await chat.room.write(
            "UPDATE tenants SET platform=:platform, external_id=:workspace WHERE id=:tenant",
            platform=platform,
            workspace=workspace,
        )
        refused, found = await chat.call("search_tools", bearer, **query)
        assert not refused and not any(name in found for name in company_tools)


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
        ("prepare_company_data_change", {"tool": "edit", "arguments": {"title": "Plan"}}),
        ("prepare_file_access", {"file": "file"}),
        ("edit_open_file", {"tool": "edit", "arguments": {"file": "file"}}),
    ):
        assert name not in discovered
        assert (await chat.call(name, bearer, **arguments))[0]
        assert (await chat.call("call_tool", bearer, name=name, arguments=arguments))[0]
    assert not chat.seen


async def test_the_tools_ask_for_these_inputs(chat: Setup) -> None:
    app = chat.app.state.mcp
    inputs = {
        name: sorted((await app.get_tool(name)).parameters["properties"])
        for name in (
            "find_company_data",
            "read_company_data",
            "prepare_company_data_change",
            "prepare_file_access",
            "edit_open_file",
        )
    }
    assert inputs == {
        "find_company_data": ["names", "server"],
        "read_company_data": ["arguments", "server", "tool"],
        "prepare_company_data_change": ["arguments", "retry_of", "server", "tool"],
        "prepare_file_access": ["file", "server"],
        "edit_open_file": ["arguments", "server", "tool"],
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
    async with chat.room.sessions.begin() as db:
        await set_switch(db, enabled=True)
    refused, said = await chat.call(
        "prepare_company_data_change", bearer, tool="edit", arguments={"title": "Plan"}
    )
    assert not refused and "waits" in said
