"""Every tool of Daimon's a contained private job can hold, listed and then really called.

This is the matrix of what containment promises: every granted target that an ordinary credential
of the same job can use with success stays reachable for the contained one. It has 22 tools
(`CALLS`) in eleven states (`_LACKS`), less one recorded exception: `_EMPTY`. The ordinary credential
is a provider turn's, minted beside the contained one by `private_run`. A scan of the source cannot
show this, since a tool also checks in its own body: here each is really called."""

from __future__ import annotations

import json
import uuid
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from itertools import count
from pathlib import Path
from typing import Any, cast

import discord
import httpx
import pytest
from aiohttp import web
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core._models import (
    AgentDaimonToolAllowlist,
    AgentToolRuleRecord,
    LongJobRecord,
    TenantAccessPolicyRecord,
)
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.authz import Surface
from daimon.core.config import DiscordSettings, McpSettings, Settings, SlackSettings
from daimon.core.connector_relay import relay_url
from daimon.core.contained_run import LISTING_UNDECIDED, ContainedGrant, ContainedRun, RunIdentity
from daimon.core.defaults.metadata import MA_METADATA_KEY_ACCOUNT
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.execution_grant import current_execution, current_routine_start_private
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import OPENAI_TEMPLATE_MCP_LABEL
from daimon.core.mcp_identity import DmRoutineRelay
from daimon.core.private_job import PRIVATE_DAIMON_TOOLS
from daimon.core.scope import ResolvedConfig
from daimon.core.stores.audience_facts import retire_facts
from daimon.core.stores.connections import ToolNote, forget_listed, note_tools, set_level
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolSafetyPolicy
from daimon.core.turn.contained_check import ContainedHold, VerifiedGrant
from daimon.core.turn.prepare import DEFAULT_MA_CAPABILITIES, ProviderPreparationRequest
from daimon.core.turn.template_mcp import TemplateMCPCredential
from daimon.core.turn_origin import execution_origin
from daimon.testing.asgi import mcp_session
from daimon.testing.builders import plain_turn_deps, set_routine_private
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma import no_agents
from daimon.testing.shared_helpers import door_settings
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.ids import ChannelRef, ModelRef, Scope
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from mux.errors import ScopeViolation
from mux.profiles.openai import PERSISTENT_WORKSPACE
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import HttpUrl, SecretStr
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from packages.adapters.mcp.tests.test_door_relay import PrivateRun, private_run
from packages.adapters.mcp.tests.test_door_relay import call_log as call_log
from packages.adapters.mcp.tests.test_door_relay import signed_call as signed_call
from packages.adapters.mcp.tests.test_door_relay import wire as wire
from packages.adapters.mcp.tests.tools import test_channel_tidy_discord as fake

from .stores.test_discord_raw_facts import GENERAL, GUILD
from .test_contained_entrances import (
    _watch_run as watch_run,  # pyright: ignore[reportPrivateUsage]
)
from .test_contained_entrances import provider_agent, save_local_agent
from .test_door_decision import AGENT, ReadSetup
from .test_door_decision import read_setup as read_setup
from .test_signed_evidence import ASKER, TEAM
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions
from .turn.conformance_support import admission
from .turn.test_run_prepared_turn import with_invocation

_THREAD, _CONVERSATION, _JOB = "720000000000000077", "sesn_example", str(uuid.UUID(int=7))
_SAID = "The kettle is on."
# Around the time the fake's message ids carry.
_WINDOW = {"since": "2025-07-29T00:00:00Z", "until": "2025-08-01T00:00:00Z"}
_HERE = f"https://discord.com/channels/{GUILD}/{GENERAL}"
# Each tool | the least it is called with | words of its answer when it runs, or None where no
# contained private job is ever offered it.
CALLS: dict[str, tuple[dict[str, object], str | None]] = {
    "where_am_i": ({"channel_id": GENERAL}, "reader"),
    "now": ({}, "+00:00"),
    "convert": (
        {"time": "2026-10-01T09:00:00", "from_tz": "UTC", "to_tz": "Asia/Manila"},
        "2026-10-01T17:00:00+08:00",
    ),
    "parse_link": ({"url": _HERE}, GENERAL),
    "list_channels": ({}, f"chan-{GENERAL}"),
    "list_threads": ({"channel_id": GENERAL}, "tidy-thread"),
    "read_channel": ({"channel_id": GENERAL}, _SAID),
    "read_thread": ({"thread_id": _THREAD}, _SAID),
    "read_window": ({"channels": [GENERAL], **_WINDOW}, _SAID),
    "get_message": ({"channel_id": GENERAL, "message_id": "<message>"}, _SAID),
    "search_messages": ({"content": "kettle"}, _SAID),
    "get_session": ({"session_id": _CONVERSATION}, _CONVERSATION),
    "list_sessions": ({}, _CONVERSATION),
    "list_session_events": ({"session_id": _CONVERSATION}, "evt_example"),
    "memory_view": ({"origin_context_id": "<origin>"}, None),
    "search_daimon_docs": ({"query": "kettle"}, "guide.md:3"),
    "read_daimon_docs": ({"page": "guide.md"}, _SAID),
    "list_loadable_skills": ({}, "Guide"),
    "load_skill": ({"name": "Guide"}, "Read the guide."),
    "what_can_i_use": ({}, "read on Tools"),
    "use_tool": ({"connection": "tools", "tool": "read", "arguments": {}}, "28"),
    "get_long_job": ({"job_id": _JOB}, "succeeded"),
}
_SESSIONS = frozenset({"get_session", "list_sessions", "list_session_events"})
_DISCORD = frozenset(
    {
        "where_am_i", "list_channels", "list_threads", "read_channel", "read_thread",
        "read_window", "get_message", "search_messages",
    }
)  # fmt: skip
# What the place lacks | the tools that then do nothing whatever they are asked, so are not
# listed and refuse. Every other tool of the table still runs, and is listed unless the state
# leaves the list undecided.
_LACKS: dict[str, frozenset[str]] = {
    "nothing": frozenset(),
    "a running connection": frozenset({"use_tool"}),
    "the connections feature": frozenset({"use_tool", "what_can_i_use"}),
    "a skill": frozenset({"load_skill", "list_loadable_skills"}),
    "docs": frozenset({"read_daimon_docs", "search_daimon_docs"}),
    "an agent Anthropic keeps": _SESSIONS,
    "an Anthropic key": _SESSIONS,
    # The job came from Discord; the process that serves its tools is set up for Slack alone.
    "Discord": _DISCORD | {"use_tool"},
    # The saved rooms and their readers do not parse.
    "a readable access policy": _DISCORD | _SESSIONS | {"use_tool"},
    # The process has no key to sign a request to the connection's server with.
    "a signing key": frozenset({"use_tool"}),
    # Off leaves a job that runs to be read: nothing is lost.
    "the long jobs feature": frozenset(),
}
# What an ordinary credential of the job is told by those tools.
_ORDINARY = {
    "a running connection": "Tools is paused, so nobody can use it for now.",
    "the connections feature": "Connections is turned off here",
    "a skill": "This conversation has no skills to load",
    "docs": "This deployment has no Daimon docs installed to read.",
    "an agent Anthropic keeps": "conversation not found",
    "an Anthropic key": "Error code: 401",
    "Discord": "this Daimon install isn't connected to Discord.",
    "a readable access policy": "access settings here could not be read",
    "a signing key": "Tools can only be used in a chat with Daimon or from a coding tool, not here.",
}
# The exceptions, each with its reason. Here the tool is hidden, and an ordinary credential's call
# succeeds with an empty list.
_EMPTY = {
    ("an agent Anthropic keeps", "list_sessions"): "the provider has no conversation of an agent "
    "that Daimon keeps, so the list is always empty",
}
# These run on the app that has the connection's receiver and the skills.
_ON_THE_RELAY = frozenset({"use_tool", "what_can_i_use", "load_skill", "list_loadable_skills"})


def _ordinary_words(lacks: str, tool: str) -> str:
    if tool == "memory_view":
        if lacks == "an Anthropic key":
            return "This agent's memory needs an Anthropic key"
        return "Memory is off when nobody is in the conversation."
    if tool == "use_tool" and lacks in {"Discord", "a readable access policy"}:
        return "I couldn’t check access just now."
    return _ORDINARY[lacks]


class _Discord(fake._FakeDiscord):  # pyright: ignore[reportPrivateUsage]
    """The tools' own fake with this room's ids, and the listings a read makes."""

    async def handle(self, route: discord.http.Route, kwargs: dict[str, Any]) -> Any:
        ids = {fake._GUILD: GUILD, fake._CALLER: ASKER, fake._THREAD: _THREAD, fake._CHANNEL: GENERAL}  # pyright: ignore[reportPrivateUsage]  # fmt: skip
        thread = super().channel(fake._THREAD)  # pyright: ignore[reportPrivateUsage]
        path, answer = route.path, cast(Any, None)
        if path == "/oauth2/applications/@me":
            answer = {
                "id": "1", "name": "Daimon", "description": "", "icon": None, "verify_key": "",
                "bot_public": True, "bot_require_code_grant": False,
                "owner": fake._user("9", bot=False),  # pyright: ignore[reportPrivateUsage]
                "flags": discord.ApplicationFlags(gateway_message_content=True).value,
            }  # fmt: skip
        elif path == "/guilds/{guild_id}/channels":
            answer = [self.channel(GENERAL)]
        elif path == "/guilds/{guild_id}/threads/active":
            answer = {"threads": [thread], "members": []}
        elif path == "/channels/{channel_id}/threads/archived/public":
            answer = {"threads": [], "members": [], "has_more": False}
        elif path == "/guilds/{guild_id}/messages/search":
            hits = [[message] for message in self.messages.values()]
            answer = {"messages": hits, "threads": [], "total_results": len(hits)}
        elif path == "/channels/{channel_id}" and str(route.channel_id) == _THREAD:
            answer = thread
        else:
            answer = await super().handle(route, kwargs)
        said = json.dumps(answer)
        for theirs, ours in ids.items():
            said = said.replace(f'"{theirs}"', f'"{ours}"')
        return json.loads(said)


async def _switch(run: PrivateRun, key: str, value: str) -> None:
    async with run.setup.sessions.begin() as session:
        await set_feature_value(
            session,
            tenant_id=run.setup.room.tenant_id,
            target=FeatureTarget("workspace"),
            key=key,
            value=value,
            set_by=None,
            surface="cli",
        )


async def _long_job(run: PrivateRun) -> None:
    now = datetime.now(UTC)
    async with run.setup.sessions.begin() as session:
        session.add(
            LongJobRecord(
                id=uuid.UUID(_JOB),
                tenant_id=run.setup.room.tenant_id,
                owner_account_id=run.setup.room.caller.person,
                owner_external_user_id=ASKER,
                agent_id=AGENT,
                agent_name="reader",
                agent_version=1,
                environment_id="env-example",
                environment_updated_at=now,
                platform="discord",
                parent_channel_id=GENERAL,
                thread_id=GENERAL,
                parent_session_id=_CONVERSATION,
                tool_use_id="tool-example",
                command="true",
                title="Example",
                deadline_minutes=5,
                max_usd=Decimal("1"),
                state="succeeded",
            )
        )
    await _switch(run, "long_jobs", "on")


def _conversations(run: PrivateRun) -> None:
    """The owner's one conversation with the agent, at the provider."""
    body = ma_session(
        id=_CONVERSATION,
        agent_id=AGENT,
        metadata={MA_METADATA_KEY_ACCOUNT: str(run.setup.room.caller.person)},
        created_at=datetime.now(UTC),
    )
    event = {
        "id": "evt_example", "type": "user.message", "processed_at": "2026-10-01T00:00:00Z",
        "content": [{"type": "text", "text": _SAID}],
    }  # fmt: skip

    def page(*data: object) -> httpx.Response:
        return httpx.Response(200, json={"data": data, "next_page": None})

    run.live.router.add_session(body)
    run.live.router.add("GET", r"/v1/sessions", lambda _r, _m: page(body.model_dump(mode="json")))
    run.live.router.add("GET", rf"/v1/sessions/{_CONVERSATION}/events", lambda _r, _m: page(event))


async def _listed(app: Any, token: str) -> set[str]:
    answer = await mcp_session(app, token=token, method="tools/list")
    return {tool["name"] for tool in answer["result"]["tools"]}


def test_every_tool_a_private_job_can_hold_has_a_row() -> None:
    assert CALLS.keys() == PRIVATE_DAIMON_TOOLS
    assert len(CALLS) == 22
    for tools in _LACKS.values():
        assert tools <= CALLS.keys()


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("lacks", _LACKS)
async def test_in_each_named_state_a_tool_is_hidden_only_where_an_ordinary_run_gets_nothing(
    read_setup: ReadSetup,
    signed_call: object,
    wire: object,
    call_log: object,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    lacks: str,
) -> None:
    """The matrix (see the top of this file). A hidden tool is refused, and gives the ordinary
    credential a refusal or an empty answer. A listed one does its work, or is refused in the
    ordinary words."""
    keyless = lacks == "an Anthropic key"
    if lacks == "Discord":
        call = cast(Any, signed_call)
        call.settings = call.settings.model_copy(update={"discord": None})
        call.discord = DiscordAdmission(call.settings, read_setup.sessions)
    async with private_run(
        read_setup,
        signed_call,
        wire,
        call_log,
        own_tools=tuple(sorted(PRIVATE_DAIMON_TOOLS)),
        # Without a key, only an agent that Daimon keeps can run.
        record="local" if keyless or lacks == "an agent Anthropic keeps" else "agent_",
    ) as run:
        chat = _Discord(everyone_perms=discord.Permissions.all_channel().value)
        fake.patch_discord_http(monkeypatch, chat.handle)
        ids = {"<message>": chat.add(GENERAL, content=_SAID), "<origin>": str(run.setup.origin.id)}
        chat.add(_THREAD, content=_SAID)
        _conversations(run)
        await _long_job(run)
        if lacks == "a running connection":
            await run.change("connection_paused")
        if lacks == "the connections feature":
            await _switch(run, "connections", "off")
        if lacks == "the long jobs feature":
            await _switch(run, "long_jobs", "off")
        if lacks == "a skill":
            config = run.setup.snapshot.model_copy(update={"loadable_skills": ()})
            await run.setup.change_mapping(effective_config=config.model_dump(mode="json"))
        if lacks == "a readable access policy":
            async with run.setup.sessions.begin() as session:
                await session.merge(
                    TenantAccessPolicyRecord(
                        tenant_id=run.setup.room.tenant_id, policy={"channel_rules": "example"}
                    )
                )
        docs = tmp_path / "docs"
        if lacks != "docs":
            docs.mkdir()
            (docs / "guide.md").write_text(f"# Guide\n\n{_SAID}\n")
        settings = run.settings.model_copy(
            update={
                "discord": None
                if lacks == "Discord"
                else DiscordSettings(bot_token=SecretStr("example")),
                "slack": SlackSettings(
                    signing_secret=SecretStr("example"), app_token=SecretStr("example")
                )
                if lacks == "Discord"
                else None,
                "self_knowledge": run.settings.self_knowledge.model_copy(
                    update={"docs_root": docs}
                ),
            }
        )
        client = run.live.client
        if keyless:
            client = build_fake_anthropic(lambda _: httpx.Response(401)).copy(
                api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER
            )
        whole = create_mcp_app(
            settings=settings, sessionmaker=read_setup.sessions, anthropic=client
        )
        relay = run.app
        # The whole app has no signing key, so its `use_tool` reaches nothing.
        on_the_relay = _ON_THE_RELAY - ({"use_tool"} if lacks == "a signing key" else set())
        lists = [
            (await mcp_session(app, token=run.contained, method="tools/list"))["result"]
            for app in (whole, relay)
        ]
        # A tool whose own check could not be read leaves the whole list undecided.
        undecided = lacks == "a readable access policy"
        said = {"_meta": {LISTING_UNDECIDED: "read"}} if undecided else {}
        assert [
            {key: value for key, value in answer.items() if key != "tools"} for answer in lists
        ] == [said, said]
        offered = {
            app: {tool["name"] for tool in answer["tools"]}
            for app, answer in zip((whole, relay), lists, strict=True)
        }
        assert not undecided or offered == {whole: set(), relay: set()}
        answers = dict[str, dict[str, tuple[bool, str]]]()
        for bearer in (run.contained, run.ordinary):
            told = answers[bearer] = {}
            for tool, (arguments, _) in CALLS.items():
                run.app = relay if tool in on_the_relay else whole
                filled = {key: ids.get(str(value), value) for key, value in arguments.items()}
                told[tool] = await run.text(bearer, tool, filled)
        contained, ordinary = answers[run.contained], answers[run.ordinary]
        assert offered[relay] <= _ON_THE_RELAY and offered[whole] <= PRIVATE_DAIMON_TOOLS
        wrong, refused = dict[str, tuple[bool, tuple[bool, str], tuple[bool, str]]](), set[str]()
        for tool, (_, words) in CALLS.items():
            (done, said), (did, heard) = contained[tool], ordinary[tool]
            # A call is decided for its own tool, so the others still run without a list.
            listed = (
                done if undecided else tool in offered[relay if tool in on_the_relay else whole]
            )
            if tool in _LACKS[lacks] or words is None:
                empty = (lacks, tool) in _EMPTY and (did, heard) == (True, "")
                denied = not did and _ordinary_words(lacks, tool) in heard
                right = not listed and not done and (empty or denied)
            elif tool == "what_can_i_use" and "use_tool" in _LACKS[lacks] & on_the_relay:
                # No way in, so it names no read.
                right = listed and done and did and said == ""
            elif done:
                right = listed and did and words in said
            else:
                right = listed and (did, heard) == (False, said)  # In the very same words.
                refused.add(tool)
            if not right:
                wrong[tool] = listed, (done, said[:300]), (did, heard[:300])
        assert wrong == {}
        assert refused == set()  # No state here has a listed tool that then refuses.
        assert "use_tool" not in offered[whole]  # It has no signing key.
        if lacks == "a signing key":
            # The app that hides `use_tool` names no read, though the relay's app names one.
            run.app = whole
            assert "what_can_i_use" in offered[whole]
            # An exact match, so it fails if a connection or a read is ever named here.
            assert await run.text(run.contained, "what_can_i_use", {}) == (
                True,
                "I couldn't check your Spaces, so what is shared with them is missing here for now. "
                "Try again in a moment.",
            )
        # The skill calls ran on the relay's app, which is set up apart and always has a key. The
        # whole app without one offers neither tool.
        loaders = {"load_skill", "list_loadable_skills"} & offered[whole]
        assert len(loaders) == (0 if keyless or undecided or lacks == "a skill" else 2)


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_a_private_job_keeps_its_own_tools_whatever_the_agents_saved_list_names(
    read_setup: ReadSetup, signed_call: object, wire: object, call_log: object
) -> None:
    """An admin's list for the agent cuts both credentials of a running job alike."""
    async with private_run(
        read_setup, signed_call, wire, call_log, own_tools=("get_long_job", "now", "parse_link")
    ) as run:
        await _long_job(run)
        run.app = create_mcp_app(
            settings=run.settings, sessionmaker=read_setup.sessions, anthropic=run.live.client
        )

        async def seen(bearer: str) -> tuple[set[str], bool]:
            done, said = await run.text(bearer, "get_long_job", {"job_id": _JOB})
            return await _listed(run.app, bearer), done and "succeeded" in said

        listed, done = await seen(run.ordinary)
        assert {"get_long_job", "now", "parse_link"} <= listed and done
        assert await seen(run.contained) == ({"get_long_job", "now", "parse_link"}, True)
        for names, left in (
            (["list_agents"], {"get_long_job"}),  # nothing a private job may use
            (["now"], {"get_long_job", "now"}),
            (["create_routine", "now"], {"get_long_job", "now"}),  # the older set
            (["now", "schedule"], {"get_long_job", "now"}),  # the newer
        ):
            async with read_setup.sessions.begin() as session:
                await session.merge(
                    AgentDaimonToolAllowlist(
                        tenant_id=read_setup.room.tenant_id,
                        agent_id=run.access.claims["chat_agent_id"],
                        tool_names=names,
                    )
                )
            assert await seen(run.ordinary) == (left, True), names
            assert await seen(run.contained) == (left, True), names
            gone = await run.text(run.contained, "parse_link", {"url": _HERE})
            assert gone == (False, "parse_link isn't available here. Nothing was done."), names
        # Who calls was read, and then the grant's own look at the list fails. Not known is not
        # the same as no list, which would open every tool again.
        with _unreadable(run, "FROM agent_daimon_tool_allowlists", after=1):
            answer = await mcp_session(run.app, token=run.contained, method="tools/list")
        assert answer["result"] == {"tools": [], "_meta": {LISTING_UNDECIDED: "read"}}
        with _unreadable(run, "FROM agent_daimon_tool_allowlists", after=1):
            assert await run.text(run.contained, "now", {}) == (False, _UNCHECKED)


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_an_agent_isolated_while_its_private_job_runs_leaves_it_the_isolated_tools(
    read_setup: ReadSetup, signed_call: object, wire: object, call_log: object
) -> None:
    """At the next list and the next call, though the server took the agent for an ordinary one
    less than a minute ago, and still does for an ordinary credential."""
    held = ("get_long_job", "now", "use_tool", "what_can_i_use")
    async with private_run(read_setup, signed_call, wire, call_log, own_tools=held) as run:
        await _long_job(run)
        relay, whole = run.app, create_mcp_app(
            settings=run.settings, sessionmaker=read_setup.sessions, anthropic=run.live.client
        )  # fmt: skip
        job = "get_long_job", {"job_id": _JOB}
        run.app = whole
        for bearer in (run.ordinary, run.contained):
            assert (await run.text(bearer, *job))[0]
        # The whole app has no signing key, so it lists no `use_tool`.
        assert await _listed(whole, run.contained) == {*held} - {"use_tool"}
        await run.change("isolated_on")
        assert await _listed(whole, run.contained) == {"what_can_i_use"}
        assert await run.text(run.contained, *job) == (
            False,
            "get_long_job isn't available here. Nothing was done.",
        )
        assert (await run.text(run.ordinary, *job))[0]  # For up to a minute, as on Claude.
        assert await _listed(relay, run.contained) == {"use_tool", "what_can_i_use"}


# What is stored of the server's read, and how the server lists it when it is asked | whether its
# first use answers, how often an ordinary credential's and a contained one's then ask the server
# what it lists, and how many calls of the read it gets | whether `use_tool` was listed before.
_FIRST_USES: dict[str, tuple[bool, tuple[int, int], int, bool]] = {
    "nothing of any tool, a read": (True, (1, 1), 1, True),
    "nothing of this tool, a read": (True, (1, 1), 1, True),
    "nothing of this tool, a write": (False, (1, 1), 0, True),
    "nothing of this tool, not at all": (False, (1, 1), 0, True),
    # An admin's level is stored, so the contained run is refused before the server is asked.
    "an admin's ask first, a read": (False, (1, 0), 0, False),
    "an admin's off, a read": (False, (1, 0), 0, False),
}


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("who", ["contained", "ordinary"])
@pytest.mark.parametrize("case", _FIRST_USES)
async def test_the_first_use_of_a_granted_read_asks_the_server_and_goes_by_its_answer(
    read_setup: ReadSetup,
    signed_call: object,
    wire: object,
    call_log: object,
    case: str,
    who: str,
) -> None:
    """Each credential alone, so that neither is helped by what the other made the server list.
    The grant takes the tool for a read; that it is one is for the server to say."""
    stored, _, listed = case.partition(", ")
    done, lists, calls, shown = _FIRST_USES[case]
    asked = lists[who == "contained"]
    async with private_run(read_setup, signed_call, wire, call_log) as run:
        place = {"tenant_id": read_setup.room.tenant_id, "connection_id": run.connection_id}
        async with read_setup.sessions.begin() as session:
            if stored == "nothing of any tool":
                await forget_listed(session, **place)
            elif stored.startswith("an admin's"):
                await note_tools(session, **place, listed=[ToolNote("summary", "read", {})])
                for name in ("read", "summary"):
                    level = "ask" if stored == "an admin's ask first" else "none"
                    assert await set_level(session, **place, name=name, level=level)
        answer = run.wire.answers

        async def answers(request: Any) -> Any:
            if (await request.json())["method"] != "tools/list" or listed == "a read":
                return await answer(request)
            tools = [{"name": "read", "inputSchema": {"type": "object"}}]
            if listed == "a write":
                hints = {"readOnlyHint": False, "destructiveHint": True}
                tools += [
                    {"name": "summary", "inputSchema": {"type": "object"}, "annotations": hints}
                ]
            return web.json_response({"jsonrpc": "2.0", "id": 1, "result": {"tools": tools}})

        run.wire.answers = answers
        if who == "contained":
            assert ("use_tool" in await _listed(run.app, run.contained)) is shown
            assert run.wire.calls == []  # A list of Daimon's tools asks no server.
        answered, _ = await run.text(
            getattr(run, who),
            "use_tool",
            {"connection": "tools", "tool": "summary", "arguments": {}},
        )
        sent = Counter(call[0]["method"] for call in run.wire.calls)
        assert (answered, sent["tools/list"], sent["tools/call"]) == (done, asked, calls)


@contextmanager
def _unreadable(run: PrivateRun, *words: str, after: int = 0) -> Iterator[None]:
    """The database fails every statement that has all of `words`, its values included, but the
    first `after` of them."""
    seen = count()

    def fail(_conn: object, _cursor: object, statement: str, values: object, *_: object) -> None:
        if all(word in f"{statement} {values}" for word in words) and next(seen) >= after:
            raise OperationalError(statement, {}, Exception("gone"))

    engine = run.setup.engine.sync_engine
    event.listen(engine, "before_cursor_execute", fail)
    try:
        yield
    finally:
        event.remove(engine, "before_cursor_execute", fail)


# What a run is told: `use_tool` is listed, why the list is undecided, `use_tool`'s answer, and
# whether `what_can_i_use` says that the Spaces could not be checked.
_Told = tuple[bool, str | None, tuple[bool, str], bool]
_OUTSIDE = (
    "This tool is outside this private job's read list. Ask its owner to use it in their own chat."
)
_ABSENT = "use_tool isn't available here. Nothing was done."
_UNCHECKED = "Couldn't check whether this tool is turned on here. Nothing was done. Try again."
_OPEN: _Told = (True, None, (True, "28"), False)


async def _told(run: PrivateRun, token: str) -> _Told:
    answer = (await mcp_session(run.app, token=token, method="tools/list"))["result"]
    listed = {tool["name"] for tool in answer["tools"]}
    read = {"connection": "tools", "tool": "read", "arguments": {}}
    used = await run.text(token, "use_tool", read)
    _, shown = await run.text(token, "what_can_i_use", {})
    unchecked = shown.startswith("I couldn't check your Spaces")
    return "use_tool" in listed, answer.get("_meta", {}).get(LISTING_UNDECIDED), used, unchecked


async def _deny(run: PrivateRun, *tools: str) -> None:
    """An admin's rules close Daimon's `tools` to the agent, on an install that applies them."""
    run.settings.tool_safety = ToolSafetyPolicy(enabled=True, agent_rules=True)
    async with run.setup.sessions.begin() as session:
        session.add_all(
            AgentToolRuleRecord(
                tenant_id=run.setup.room.tenant_id,
                agent_id=run.agent_id,
                agent_name=run.agent_id,
                tool_key=f"{DAIMON_SERVER_NAME}/{tool}",
                server_url=str(run.settings.mcp.public_url),
                channel_id=None,
                rule="deny",
                scope="chat_and_routines",
                revision=1,
                set_by="admin",
                set_at=datetime.now(UTC),
            )
            for tool in tools
        )


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_a_list_holds_the_tools_or_the_reason_there_are_none(
    read_setup: ReadSetup, signed_call: object, wire: object, call_log: object
) -> None:
    """The whole answer in each of its states: open, not read, all closed, and no turn."""
    async with private_run(read_setup, signed_call, wire, call_log, by_yes=True) as run:

        async def listing() -> dict[str, Any]:
            return (await mcp_session(run.app, token=run.contained, method="tools/list"))["result"]

        decided = await listing()
        assert {tool["name"] for tool in decided.pop("tools")} == {
            "use_tool",
            "load_skill",
            "list_loadable_skills",
        }
        assert decided == {}
        with _unreadable(run, "FROM agent_tool_rules", "tools/"):
            assert await listing() == {"tools": [], "_meta": {LISTING_UNDECIDED: "read"}}
        await _deny(run, "use_tool", "load_skill", "list_loadable_skills")
        assert await listing() == {"tools": []}
        async with run.setup.sessions.begin() as session:
            await set_routine_private(session, run.routine_id, private=False)
        assert await listing() == {"tools": [], "_meta": {LISTING_UNDECIDED: "turn"}}


def _credential_of(
    run: RunIdentity,
    grant: ContainedGrant,
    *,
    agent: BetaManagedAgentsAgent,
    client: AsyncAnthropic,
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    sender: str,
    relay: DmRoutineRelay | None = None,
) -> tuple[ContainedHold, TemplateMCPCredential]:
    """The run's own credential, as its turn makes it: the request names the run's place."""
    place, platform = run.channel_id, run.platform
    assert place is not None and platform is not None
    revision = ConfigRevision.create(
        ChannelRef(tenant_id=str(run.tenant_id), platform=platform, channel_id=place),
        1,
        resolve_default(
            BackendConfig(
                backend=PERSISTENT_WORKSPACE.provider,
                profile=PERSISTENT_WORKSPACE.profile_id,
                model="gpt-6-luna",
            )
        ),
    )
    admitted = with_invocation(
        replace(
            admission(),
            account_id=run.account_id,
            agent=agent,
            backend_revision=revision,
            origin_channel_id=place,
            origin_thread_id=place,
            private_dm_id=None if relay is None else place,
            dm_routine_relay=relay,
            config=ResolvedConfig(
                agent_name=agent.name, environment_name="example", responder_ma_agent_id=agent.id
            ),
        ),
        run.tenant_id,
        human=False,
        external_user_id=sender,
        channel_id=place,
        thread_id=place,
    )
    assert admitted.grant is not None
    subject = replace(
        admitted.grant, surface=Surface.DM, is_dm=True, public_thread=False, act_for_creator=True
    )
    request = ProviderPreparationRequest(
        deps=plain_turn_deps(
            client,
            sessions,
            settings=settings,
            mcp=settings.mcp,
            public_url=str(settings.mcp.public_url),
        ),
        admission=replace(admitted, grant=subject),
        scope=Scope(
            tenant_id=str(run.tenant_id),
            account_id=str(run.account_id),
            principal_id="turn",
            authorization_id="turn",
        ),
        tenant_id=run.tenant_id,
        platform=platform,
        external_user_id=sender,
        thread_id=place,
        session_account_id=run.account_id,
        reuse_existing=False,
        capabilities=DEFAULT_MA_CAPABILITIES,
        transfer=None,
        deadline=datetime.now(UTC) + timedelta(seconds=60),
        now=lambda: datetime.now(UTC),
    )
    hold = ContainedHold(run, VerifiedGrant(grant))
    credential = TemplateMCPCredential(
        request, request.scope, label=OPENAI_TEMPLATE_MCP_LABEL, contained=hold
    )
    credential.catalogue = frozenset(grant.daimon_tools)
    return hold, credential


def _served_by(monkeypatch: pytest.MonkeyPatch, app: Any) -> None:
    """The turn reads its credential's tool list from `app`, as it stands then."""

    async def served(call: httpx.Request) -> httpx.Response:
        body = json.loads(call.content)
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        result: object = {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "serverInfo": {"name": "offline", "version": "1"},
        }
        if body["method"] == "tools/list":
            token = call.headers["Authorization"].removeprefix("Bearer ")
            result = (await mcp_session(app, token=token, method="tools/list"))["result"]
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    edge = partial(httpx.AsyncClient, transport=httpx.MockTransport(served))
    monkeypatch.setattr(httpx, "AsyncClient", edge)


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("made", ["in-the-turn", "while-preparing"])
async def test_what_was_listed_to_a_run_is_what_its_own_credential_opens(
    read_setup: ReadSetup,
    signed_call: object,
    wire: object,
    call_log: object,
    monkeypatch: pytest.MonkeyPatch,
    made: str,
) -> None:
    """A data server and a skill open only to a credential bound to its turn."""
    loaders = {"load_skill", "list_loadable_skills"}
    async with private_run(read_setup, signed_call, wire, call_log) as run:
        run.settings.tool_safety = ToolSafetyPolicy(enabled=True, agent_rules=True)

        _served_by(monkeypatch, run.app)
        agent, room = run.live.agent, run.setup.room
        assert agent is not None
        hold, credential = _credential_of(
            RunIdentity(
                "private_job",
                run.execution,
                room.tenant_id,
                room.caller.person,
                run.agent_id,
                run.setup.origin.thread_id,
                "discord",
            ),
            run.grant,
            agent=agent,
            client=run.live.client,
            sessions=run.setup.sessions,
            settings=run.settings,
            sender=ASKER,
            relay=run.relay,
        )
        own, agent_id = str(run.settings.mcp.public_url), run.access.claims["chat_agent_id"]
        fire = current_execution.set((run.routine_id, run.execution))
        private = current_routine_start_private.set(True)
        try:
            if made == "while-preparing":
                await credential.mint(own, agent_id=uuid.UUID(agent_id))
                assert hold.listed == frozenset()
            with execution_origin(run.setup.origin.id):
                token = await credential.mint(own, agent_id=uuid.UUID(agent_id))
        finally:
            current_routine_start_private.reset(private)
            current_execution.reset(fire)
        assert hold.listed == {"use_tool"} | loaders
        assert await _listed(run.app, token) == hold.listed
        assert await run.read(token) == (True, 1)
        await credential.finalize()


@pytest.mark.parametrize("delivery", ["dm", "new_thread", "thread"])
async def test_a_watch_report_gets_its_credential_only_in_its_own_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    delivery: str,
) -> None:
    """Its conversation says where it is delivered, so nothing decides it before its turn runs.
    It is offered no tool of Daimon's: its list is empty, and decided."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    agent_id, source_url = "dm_agent_bound", "https://records.example.test/mcp"
    own = "https://x/mcp"
    settings = door_settings("records").model_copy(
        update={
            "mcp": McpSettings(jwt_secret=SecretStr("c" * 32), public_url=HttpUrl(own)),
            "tool_safety": ToolSafetyPolicy(enabled=True, agent_rules=True),
        }
    )
    spec = AgentSpec(
        name="bound",
        model=ModelRef(provider="selfhosted", id="model"),
        tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
        mcp_servers=(MCPConnection(name="records", url=source_url),),
    )
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
        await save_local_agent(session, tenant.id, agent_id, spec)
        wake, place, origin_id = await watch_run(
            session, tenant.id, account.id, tenant.platform, datetime.now(UTC), delivery
        )
    relayed, reads = str(relay_url(own, "records")), frozenset({"get_summary"})
    grant = ContainedRun(
        "watch_report", frozenset(), frozenset(), (), (("records", relayed),), (("records", reads),),
        agent_id=agent_id, own_url=own, definition_urls=(("records", source_url),),
    ).granted(
        spec.model_copy(
            update={
                "mcp_servers": (
                    MCPConnection(
                        name="records", url=relayed, tool_policy={"allowed_tools": [*reads]}
                    ),
                )
            }
        )
    )  # fmt: skip
    client = no_agents()
    app = create_mcp_app(settings=settings, sessionmaker=db_session_factory, anthropic=client)
    _served_by(monkeypatch, app)
    hold, credential = _credential_of(
        RunIdentity("watch_report", wake, tenant.id, account.id, agent_id, place, tenant.platform),
        grant,
        agent=provider_agent(agent_id, tenant.id),
        client=client,
        sessions=db_session_factory,
        settings=settings,
        sender="42",
    )
    derived = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id)
    with (
        capture_logs() as logs,
        pytest.raises(ScopeViolation, match="invalid scoped MCP credential"),
    ):
        await credential.mint(own, agent_id=derived)
    undecided = [each for each in logs if each["event"] == "template_mcp.listing_undecided"]
    assert [each["reason"] for each in undecided] == ["turn"]
    with execution_origin(origin_id):
        token = await credential.mint(own, agent_id=derived)
    assert hold.listed == frozenset()
    answer = await mcp_session(app, token=token, method="tools/list")
    assert answer["result"] == {"tools": []}
    await credential.finalize()


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_a_connection_a_run_may_not_use_leaves_its_list_decided(
    read_setup: ReadSetup, signed_call: object, wire: object, call_log: object
) -> None:
    """A rule closes `use_tool`, so what could not be read of the connection is not in doubt."""
    async with private_run(read_setup, signed_call, wire, call_log, by_yes=True) as run:
        await _deny(run, "use_tool")
        with _unreadable(run, "FROM connection_moves", "connection_moves.agent_id ="):
            answer = await mcp_session(run.app, token=run.contained, method="tools/list")
    listed = {tool["name"] for tool in answer["result"].pop("tools")}
    assert listed == {"load_skill", "list_loadable_skills"}
    assert answer["result"] == {}


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_a_connection_is_undecided_only_where_a_read_failed(
    read_setup: ReadSetup, signed_call: object, wire: object, call_log: object
) -> None:
    """The owner reaches the connection through their Space. An ordinary call never waits for
    the Space facts: while they are out of date it is refused and the run goes on."""
    own = ("use_tool", "what_can_i_use")
    async with private_run(
        read_setup, signed_call, wire, call_log, by_yes=True, own_tools=own
    ) as run:

        async def both(ordinary: _Told, contained: _Told) -> None:
            assert await _told(run, run.ordinary) == ordinary
            assert await _told(run, run.contained) == contained

        async def write(sql: str) -> None:
            async with run.setup.sessions.begin() as session:
                await session.execute(text(sql))

        await both(_OPEN, _OPEN)
        for words in (
            ("FROM connection_moves", "connection_moves.agent_id ="),  # what the agent has
            ("FROM connection_moves", "own_connection_id ="),  # the names a rule may have
            ("FROM agent_tool_rules", "tools/"),  # its rules
            ("FROM discord_audience_state",),  # the owner's Spaces
        ):
            with _unreadable(run, *words):
                listed, why, (done, _), _ = await _told(run, run.contained)
            assert (listed, why, done) == (False, "read", False), words

        role = "UPDATE tenant_access_policies SET policy = jsonb_set(policy, "
        role += "'{spaces,north,member_roles}', '[\"%s\"]')"
        await write(role % "710000000000000099")  # fresh, and the owner is not in the Space
        # The run goes on, with one tool less.
        await both((True, None, (False, _OUTSIDE), False), (False, None, (False, _ABSENT), False))
        await write(role % TEAM)
        await both(_OPEN, _OPEN)

        lapsed = (True, None, (False, _OUTSIDE), True), (False, None, (False, _ABSENT), True)
        state = "UPDATE discord_audience_state SET fresh_until = fresh_until"
        await write(f"{state} - interval '1 hour'")
        await both(*lapsed)
        await write(f"{state} + interval '1 hour'")
        await both(_OPEN, _OPEN)
        async with run.setup.sessions.begin() as session:  # as the gateway's failed refresh does
            await retire_facts(session, tenant_id=run.setup.room.tenant_id, now=datetime.now(UTC))
        await both(*lapsed)

        await run.change("connection_removed")
        listed, why, (done, _), _ = await _told(run, run.contained)
        assert (listed, why, done) == (False, None, False)
