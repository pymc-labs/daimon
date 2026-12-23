"""Company data in the shared list, over the receiver's real decision: who sees it, that each
list and read is decided once, what a refused person is told, and the agent's line."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import Any

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.connection_tools import HUB_NOTE, NONE
from daimon.adapters.mcp.hub import app as hub_app
from daimon.adapters.mcp.hub.company import AGENT_NOTE, CHANGES_IN_CHAT, CompanyData, agent_note
from daimon.adapters.mcp.hub.connections import ConnectionsHub, register_hub_connections
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import Settings
from daimon.core.connections.agent_use import UNKNOWN
from daimon.core.mcp_identity import encode_seed, generate_signing_key
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.turn_origins import bind_origin_session
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from pydantic import SecretStr

from packages.adapters.mcp.tests.test_company_data_inputs import _CATALOGUE, _OPENED
from packages.adapters.mcp.tests.test_company_data_inputs import company as company
from packages.adapters.mcp.tests.test_personal_decision import evidence_time as evidence_time
from packages.core.tests import test_personal_access as private
from packages.core.tests.conftest import origin_clock as origin_clock
from packages.core.tests.test_door_decision import DECLARATION_SKEW, skewed_declaration
from packages.core.tests.test_door_decision import read_setup as read_setup
from packages.core.tests.test_personal_access import pinned_identity as pinned_identity
from packages.core.tests.test_signed_evidence import ASKER
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions

from .test_connections import Server, _connect, connection_deps

_READS = "Tools: summary (reads), hidden (reads)"
_HOW = (
    "Run a tool that reads with use_tool, and any other with make_change. "
    "find_tools searches them by what they do."
)
_ANSWER = {"content": [{"type": "text", "text": "Three orders"}], "structuredContent": {"n": 3}}
_UNCHECKED = "Some connections could not be checked. Try again later."


@pytest.fixture
def hub(company, monkeypatch):
    """The `company` case, asked through the hub's shared tools instead of the two of its own."""

    def shared(mcp, runtime, *, decide, signer, accounts, transport):
        deps = connection_deps(runtime, Server(["search"]))
        receivers = CompanyData(runtime, decide, signer, transport)
        register_hub_connections(mcp, ConnectionsHub(runtime, deps, receivers))

    monkeypatch.setattr(
        "daimon.adapters.mcp.tools.company_data.register_company_data_tools", shared
    )
    return company


async def _turn_on(case: Any, *, only: int | None = None) -> None:
    async with case.room.sessions.begin() as session:
        for tenant in case.tenants if only is None else [case.tenants[only]]:
            await set_feature_value(
                session,
                tenant_id=tenant.tenant_id,
                target=FeatureTarget("workspace"),
                key="connections",
                value="on",
                set_by=None,
                surface="chat",
            )


async def _receive(post: httpx.Request) -> httpx.Response:
    body = json.loads(post.content)
    if "id" not in body:
        return httpx.Response(202)
    result = {"initialize": _OPENED, "tools/list": _CATALOGUE, "tools/call": _ANSWER}
    return httpx.Response(
        200, json={"jsonrpc": "2.0", "id": body["id"], "result": result[body["method"]]}
    )


def _methods(case: Any) -> list[str]:
    return [json.loads(post.content)["method"] for post in case.posts]


async def test_the_list_shows_what_the_person_may_read_beside_their_connections(hub):
    async with hub() as case:
        case.tenants = [
            replace(tenant, workspace_name=name)
            for tenant, name in zip(case.tenants, ("Acme", "Beta"), strict=True)
        ]
        await _turn_on(case)
        await _connect(case.room.sessions, case.tenants[0])
        listed = await case.call("what_can_i_use")
        assert listed == (
            f"Acme\n- Docs (docs)\n  Tools: search (not checked yet)\n"
            f"- notes (notes)\n  {_READS}\n- tools (tools)\n  {_READS}\n\n"
            f"Beta\n- ledger (ledger)\n  {_READS}\n\n{_HOW}\n\n{HUB_NOTE}",
            False,
        ), "only the operator's names, beside the person's own connections"
        assert sorted(case.asked) == ["ledger", "notes", "other", "tools"], "each decided once"
        assert case.posts == [], "a list must not contact a receiver"


async def test_a_workspace_with_connections_off_asks_nothing(hub):
    async with hub() as case:
        await _turn_on(case, only=1)
        text, _ = await case.call("what_can_i_use")
        assert "ledger" in text and "tools (tools)" not in text
        assert case.asked == ["ledger"], "a workspace that did not turn it on is not looked at"
        assert await case.call("use_tool", connection="tools", tool="summary") == (UNKNOWN, True)


@pytest.mark.parametrize("denial", ["left", "spaces", "no_reads"])
async def test_a_refused_person_sees_nothing_and_a_name_that_does_not_exist(hub, denial):
    async with hub() as case:
        await _turn_on(case)
        name = "ledger"
        if denial == "left":
            members = case.second_server.members
            members[:] = [m for m in members if m["user"]["id"] != ASKER]
        elif denial == "spaces":
            await case.second.write(
                "UPDATE feature_values SET value='off' WHERE tenant_id=:tenant AND key='spaces'"
            )
        else:
            name = "tools"
            for server in ("tools", "notes"):
                for tool in ("summary", "hidden"):
                    await private._tool_rule(
                        case.room,
                        case.request,
                        None,
                        f"{server}/{tool}",
                        "deny",
                        agent="agent-0",
                        url=f"https://app.example/mcp-identity/{server}",
                    )
        del case.tenants[0 if name == "ledger" else 1]
        assert await case.call("what_can_i_use") == (f"{NONE}\n\n{HUB_NOTE}", False)
        found = await case.call("find_tools", query="summary")
        assert found == (f"No tool matches. Try other words.\n\n{HUB_NOTE}", False)
        for connection in (name, "missing"):
            for call, arguments in (
                ("use_tool", {"tool": "summary"}),
                ("use_tool", {"tool": "edit"}),
                ("use_tool", {"tool": "absent"}),
                ("make_change", {"tool": "edit"}),
                ("make_change", {"tool": "summary"}),
                ("read_skill", {"skill": "any"}),
                ("read_knowledge", {"uri": "any"}),
            ):
                answer = await case.call(call, connection=connection, **arguments)
                assert answer == (UNKNOWN, True), (connection, call, arguments)
        assert case.posts == [], "nothing may be sent for a person who is refused"


async def test_a_failed_check_is_said_and_hides_no_other(hub):
    async def fail(request):
        raise RuntimeError("private failure in ledger")

    async with hub() as case:
        await _turn_on(case)
        case.second_server.hooks["guild"] = fail
        text, failed = await case.call("what_can_i_use")
        assert not failed and "tools (tools)" in text and "ledger" not in text
        assert text.endswith(f"{_UNCHECKED}\n\n{HUB_NOTE}")
        text, failed = await case.call("use_tool", connection="ledger", tool="summary")
        assert failed and text.startswith("Daimon can’t check your access"), text


async def test_a_read_is_decided_once_and_its_answer_sent_on_as_it_came(hub):
    async with hub(receive=_receive) as case:
        await _turn_on(case)
        read = {"connection": "tools", "tool": "summary", "arguments": {"day": "today"}}
        assert await case.call("use_tool", **read) == ("Three orders", False)
        assert case.asked == ["tools"], "decided once, and no other receiver is asked"
        assert _methods(case) == ["initialize", "notifications/initialized", "tools/call"]
        sent = json.loads(case.posts[-1].content)["params"]
        assert (sent["name"], sent["arguments"]) == ("summary", {"day": "today"})
        signed = await case.receiver.token(case.posts[-1].headers["authorization"], "tools/call")
        assert signed.document_sha is not None, "the read carries what the decision allows"
        assert case.token not in "".join(str(post.headers) for post in case.posts)


async def test_a_search_describes_the_reads_of_each_receiver(hub):
    async with hub(receive=_receive) as case:
        await _turn_on(case)
        del case.tenants[1]
        text, failed = await case.call("find_tools", query="summary")
        assert not failed and "summary on tools (tools): reads" in text, text
        assert "edit" not in text, "a tool that changes something is not offered"
        assert sorted(case.asked) == ["notes", "other", "tools"], "the search is decided once"


async def test_a_change_is_sent_to_chat_and_never_to_the_receiver(hub):
    async with hub() as case:
        await _turn_on(case)
        change = {"connection": "tools", "tool": "edit"}
        assert await case.call("make_change", **change) == (CHANGES_IN_CHAT, True)
        text, failed = await case.call("use_tool", **change)
        assert failed and text == "Nothing changed. Ask in a Daimon chat so you can approve it."
        text, failed = await case.call("make_change", connection="tools", tool="summary")
        assert failed and "use_tool" in text, "a read is sent to the tool that runs it"
        assert case.posts == []


async def test_a_receiver_that_fails_is_named_without_its_text(hub):
    async def broken(post):
        return httpx.Response(500, text="private upstream text")

    async with hub(receive=broken) as case:
        await _turn_on(case)
        assert await case.call("use_tool", connection="tools", tool="summary") == (
            "tools could not answer. Try again in a moment.",
            True,
        )
        text, failed = await case.call("find_tools", query="summary")
        assert not failed and text.startswith("No tool matches")


async def test_a_name_a_connection_has_stays_that_connection_s(hub):
    async with hub(receive=_receive) as case:
        await _turn_on(case)
        await _connect(case.room.sessions, case.tenants[0], key="docs", name="Tools")
        text, _ = await case.call("what_can_i_use")
        assert "- Tools (docs)" in text and "- tools (tools-2)" in text, text
        case.asked.clear()
        await case.call("use_tool", connection="tools", tool="search")
        assert case.asked == [] and case.posts == [], "the connection's name reaches no receiver"
        answer = await case.call("use_tool", connection="tools-2", tool="summary")
        assert answer == ("Three orders", False)


async def test_the_server_gives_the_discord_hub_the_receiver_s_own_decision(
    company, monkeypatch, tmp_path
):
    given = {}
    build = hub_app.build_hub_app
    monkeypatch.setattr(
        hub_app, "build_hub_app", lambda **values: given.update(values) or build(**values)
    )
    async with company() as case:
        settings = case.settings
        settings.mcp_identity.signing_key = SecretStr(encode_seed(generate_signing_key()))
        settings.hub.jwt_signing_key = SecretStr("a key used only in offline tests")
        settings.crypto.keys = [SecretStr(Fernet.generate_key().decode())]
        settings.defaults_root = tmp_path
        (tmp_path / "config.yaml").write_text("agent_name: example-agent\n")
        app = create_mcp_app(
            settings=settings,
            sessionmaker=case.room.sessions,
            auth=StaticTokenVerifier(tokens={}),
        )
    assert given["connections"] is not None and given["platform"] == "discord"
    assert given["company"].decide is app.state.decide_personal


@pytest.mark.parametrize("read_setup", [True], indirect=True)
async def test_the_agent_s_line_shows_only_while_its_session_holds_the_receiver(read_setup):
    setup = read_setup
    settings = setup.request["settings"]
    caller = setup.issued.facts.authority
    runtime = McpRuntime(
        session_factory=setup.sessions,
        client=setup.request["client"],
        settings=settings,
        deployment_default=DeploymentDefault(environment_name=None),
    )

    async def note(grant: str | None = setup.snapshot.chat_session_id) -> str | None:
        return await agent_note(
            runtime,
            AuthIdentity(
                tenant_id=caller.tenant_id,
                account_id=caller.account_id,
                role=Role.USER,
                chat_session_id=grant,
            ),
        )

    assert await note() == AGENT_NOTE
    assert await note(None) is None, "a coding key has no session"
    assert await note("another-session") is None, "a session elsewhere says nothing of this one"

    declared = runtime
    for change in DECLARATION_SKEW:
        runtime = replace(declared, settings=skewed_declaration(settings, change))
        listed = change != "remove-agent"
        assert await note() == (AGENT_NOTE if listed else None), f"calls follow {change} at once"
    runtime = declared

    bare = {"declared_receivers": (), "receiver_vault_id": None}
    config = setup.snapshot.model_copy(update=bare).model_dump(mode="json")
    await setup.change_mapping(effective_config=config)
    assert await note() is None, "this session was given no receiver"

    # A hosted session keeps no such record; its turn names what it was given.
    await setup.change_mapping(effective_config=None)
    assert await note() is None
    async with setup.sessions.begin() as session:
        await bind_origin_session(
            session,
            origin_id=setup.origin.id,
            chat_session_id=setup.snapshot.chat_session_id,
            hosted_receivers=("tools",),
        )
    assert await note() == AGENT_NOTE

    removed = {"database": settings.database, "mcp": settings.mcp}
    runtime = replace(runtime, settings=Settings.model_validate(removed))
    assert await note() is None, "the operator took the receiver away"
