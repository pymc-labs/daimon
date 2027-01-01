"""A session bound with daimon agent rules still proves its card from the recorded hash."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import _session_gate
from daimon.adapters.mcp.tools._session_gate import (
    _candidate_toolsets,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.config import RepoMemorySettings
from daimon.core.features.model_input import DEFAULT_TOOLSET, SessionToolset
from daimon.core.session_snapshot import hash_skills, hash_tools, session_tools
from daimon.core.stores.domain import FeatureTarget, Role, SessionPlace
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.tool_safety import CARDED_TOOLS, CONNECTION_CARD_TOOLS, ToolSafetyPolicy
from daimon.testing.builders import new_thread_session
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import auth_identity, discord_turn_origin

NO_SKILLS = hash_skills(())


TENANT = uuid.UUID(int=1)
AUTH = auth_identity(uuid.UUID(int=2), TENANT, role=Role.USER)
POLICY = ToolSafetyPolicy(enabled=True, agent_rules=True)
AGENT = ma_agent(
    id="agent",
    tools=[
        {
            "type": "mcp_toolset",
            "mcp_server_name": "daimon-mcp",
            "configs": [],
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
        }
    ],
    mcp_servers=[{"name": "daimon-mcp", "type": "url", "url": "https://mcp.example/mcp"}],
)


def _runtime() -> McpRuntime:
    settings = SimpleNamespace(
        tool_safety=POLICY,
        repo_memory=RepoMemorySettings(),
        mcp=SimpleNamespace(public_url="https://mcp.example/mcp"),
        turn=SimpleNamespace(),
        microsoft_accounts=SimpleNamespace(configured=False),
    )
    return cast(
        McpRuntime, SimpleNamespace(client=object(), session_factory=object(), settings=settings)
    )


@pytest.fixture(autouse=True)
def patch_session_gate_collaborators(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_session_gate, "retrieve_agent", AsyncMock(return_value=AGENT))
    monkeypatch.setattr(
        _session_gate, "resolve_hidden_mcp_server_names", AsyncMock(return_value=frozenset[str]())
    )

    def backend_off(_turn: object) -> bool:
        return False

    monkeypatch.setattr(_session_gate, "backend_selection_enabled", backend_off)
    monkeypatch.setattr(
        _session_gate, "confirmation_tools", AsyncMock(return_value=frozenset[str]())
    )
    monkeypatch.setattr(
        _session_gate, "_candidate_toolsets", AsyncMock(return_value=[DEFAULT_TOOLSET])
    )


def _recorded_sha(rule_tools: frozenset[str], confirmed: frozenset[str] = frozenset[str]()) -> str:
    return hash_tools(
        session_tools(
            AGENT,
            frozenset[str](),
            tool_safety=POLICY,
            public_url="https://mcp.example/mcp",
            asks_before_publishing=True,
            daimon_rule_tools=rule_tools,
            confirmed_tools=confirmed,
        )
    )


@pytest.mark.parametrize(
    ("reported", "expected"),
    [("effective-overrides", None), ("saved-agent", None), ("changed-gate", "session_not_gated")],
)
async def test_receiver_mount_preserves_ordinary_confirmation_evidence(
    committing_sessionmaker, monkeypatch, reported, expected
):
    from daimon.core.door_registration import DoorRegistration
    from daimon.core.door_selection import DoorChoice, door_pair
    from daimon.core.session_seal import origin_stamp
    from daimon.core.session_snapshot import DoorMount, DoorSlot, snapshot_from_created_session
    from daimon.core.stores.thread_sessions import create_thread_session
    from daimon.testing.factories import make_account, make_tenant
    from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent

    rule_tools = frozenset({"publish_report"})
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=rule_tools))
    runtime = _runtime()
    runtime.session_factory = committing_sessionmaker
    async with committing_sessionmaker.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    auth = auth_identity(account.id, tenant.id, role=Role.USER)
    parent = "channel-1"
    registration = DoorRegistration(
        "reports",
        "registration-digest",
        "https://mcp.example/mcp-identity/reports",
        "https://service.example/reports",
    )
    receiver_server, receiver_tool = door_pair(DoorChoice(registration, ("read_report",)))
    mount = DoorMount(
        relay_vault_id="vlt_receiver",
        slots=(
            DoorSlot(
                name=registration.name,
                digest=registration.digest,
                local_url=registration.local_url,
                channel_scoped=False,
                credential_id="vcrd_receiver",
                first_jti=str(uuid.UUID(int=3)),
            ),
        ),
    )
    ordinary_tools = session_tools(
        AGENT,
        frozenset(),
        tool_safety=POLICY,
        public_url=runtime.settings.mcp.public_url,
        asks_before_publishing=True,
        daimon_rule_tools=rule_tools,
    )
    assert _session_gate.has_confirmation_gate(
        [tool.model_dump(mode="json") for tool in ordinary_tools], tool_name="publish_report"
    )

    for label, door_mount in (("ordinary", None), ("mounted", mount)):
        thread = f"thread-{label}"
        ordinary = ma_session(
            id=f"sess_{label}",
            agent=AGENT,
            metadata=origin_stamp(channel_id=parent, thread_id=thread),
            vault_ids=["vlt_ordinary"],
        )
        snapshot = snapshot_from_created_session(
            ordinary,
            env_sha256=None,
            env_file_id=None,
            repo_token_issued_at=None,
            vault_id="vlt_ordinary",
            sent_skills=(),
        ).model_copy(
            update={
                "tools_sha256": _recorded_sha(rule_tools),
                "door_mount": door_mount,
                "chat_session_id": str(uuid.UUID(int=4)) if door_mount else None,
            }
        )
        async with committing_sessionmaker.begin() as db:
            await create_thread_session(
                db,
                tenant_id=tenant.id,
                platform="discord",
                thread_id=thread,
                account_id=account.id,
                channel_id=parent,
                ma_session_id=ordinary.id,
                ma_agent_id=AGENT.id,
                effective_config=snapshot,
            )
        reported_tools = list(ordinary_tools if reported == "effective-overrides" else AGENT.tools)
        if reported == "changed-gate":
            changed_tool = reported_tools[0].model_dump(mode="json")
            changed_tool["configs"] = [
                {
                    "name": "publish_report",
                    "enabled": False,
                    "permission_policy": {"type": "always_allow"},
                }
            ]
            reported_tools = [changed_tool]
        reported_servers = list(AGENT.mcp_servers)
        if door_mount is not None and reported != "saved-agent":
            reported_tools.append(receiver_tool)
            reported_servers.append(receiver_server)
        provider_session = ordinary.model_copy(
            update={
                "agent": ma_session_agent(
                    id=AGENT.id, tools=reported_tools, mcp_servers=reported_servers
                ),
                "vault_ids": ["vlt_receiver", "vlt_ordinary"] if door_mount else ["vlt_ordinary"],
            }
        )
        retrieve = AsyncMock(return_value=provider_session)
        monkeypatch.setattr(_session_gate, "retrieve_session", retrieve)
        async with discord_turn_origin(
            committing_sessionmaker,
            tenant,
            account,
            parent_channel_id=parent,
            thread_id=thread,
            responder_ma_agent_id=AGENT.id,
            responder_name=AGENT.name,
        ) as origin:
            assert (
                await _session_gate.session_card_gap(
                    runtime, auth, origin, tool_name="publish_report", require_public_context=True
                )
                == expected
            )
        assert retrieve.await_args.args[1] == ordinary.id


async def _gated(
    monkeypatch: pytest.MonkeyPatch,
    *,
    recorded: frozenset[str],
    now: frozenset[str],
    confirmed: frozenset[str] = frozenset[str](),
    tool_name: str = "publish_report",
) -> bool:
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=now))
    live = cast(Any, SimpleNamespace())
    live.effective_config = SimpleNamespace(
        skills_sha256=NO_SKILLS, tools_sha256=_recorded_sha(recorded, confirmed)
    )
    return await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
        _runtime(),
        AUTH,
        live,
        tool_name=tool_name,
        ma_agent_id="agent",
        reported_tools_sha256=hash_tools(AGENT.tools),
    )


@pytest.mark.parametrize(
    ("recorded", "now"),
    [
        (frozenset[str](), frozenset[str]()),
        (frozenset({"hubspot_update_objects"}), frozenset({"hubspot_update_objects"})),
        (frozenset[str](), frozenset({"hubspot_update_objects"})),
    ],
)
async def test_the_recorded_hash_proves_the_card_with_or_without_daimon_rules(
    monkeypatch: pytest.MonkeyPatch, recorded: frozenset[str], now: frozenset[str]
) -> None:
    assert await _gated(monkeypatch, recorded=recorded, now=now)


SKILLED = ma_agent(
    id="agent",
    tools=[
        *[tool.model_dump(mode="json") for tool in AGENT.tools],
        {
            "type": "agent_toolset_20260401",
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            "configs": [],
        },
    ],
    mcp_servers=[{"name": "daimon-mcp", "type": "url", "url": "https://mcp.example/mcp"}],
    skills=[{"type": "anthropic", "skill_id": "xlsx", "version": "latest"}],
)


@pytest.mark.parametrize("bound_with_read", [True, False])
async def test_a_session_with_skills_proves_its_card_with_read_kept_or_stripped(
    monkeypatch: pytest.MonkeyPatch, bound_with_read: bool
) -> None:
    """Read files Off reaches a session with skills only at `/new`, so its tools keep
    read; a session bound before that rule had read stripped. Both still prove the card."""
    read_off = SessionToolset(builtins={"read": False})
    monkeypatch.setattr(_session_gate, "retrieve_agent", AsyncMock(return_value=SKILLED))
    monkeypatch.setattr(_session_gate, "_candidate_toolsets", AsyncMock(return_value=[read_off]))
    monkeypatch.setattr(
        _session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset[str]())
    )
    bound = session_tools(
        SKILLED,
        frozenset[str](),
        tool_safety=POLICY,
        public_url="https://mcp.example/mcp",
        asks_before_publishing=True,
        toolset=read_off,
        has_skills=bound_with_read,
    )
    live = cast(Any, SimpleNamespace())
    live.effective_config = SimpleNamespace(
        skills_sha256=hash_skills(SKILLED.skills), tools_sha256=hash_tools(bound)
    )
    assert await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
        _runtime(),
        AUTH,
        live,
        tool_name="publish_report",
        ma_agent_id="agent",
        reported_tools_sha256=hash_tools(SKILLED.tools),
    )
    live.effective_config.tools_sha256 = "unrelated"
    assert not await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
        _runtime(),
        AUTH,
        live,
        tool_name="publish_report",
        ma_agent_id="agent",
        reported_tools_sha256=hash_tools(SKILLED.tools),
    )


async def test_a_hash_from_other_rules_than_either_candidate_is_not_proof(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert not await _gated(
        monkeypatch,
        recorded=frozenset({"get_session"}),
        now=frozenset({"hubspot_update_objects"}),
    )


async def test_a_rule_cleared_since_the_bind_reads_as_not_gated_until_the_next_bind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The refusal direction: the recorded hash cannot be matched, so no card is assumed."""
    assert not await _gated(
        monkeypatch, recorded=frozenset({"hubspot_update_objects"}), now=frozenset[str]()
    )


@pytest.mark.parametrize(
    "recorded,current,expected", [(True, True, True), (False, True, False), (True, False, False)]
)
async def test_lead_resolution_requires_recorded_and_current_confirmation_gate(
    monkeypatch: pytest.MonkeyPatch, recorded: bool, current: bool, expected: bool
) -> None:
    tools = frozenset({"lead_intake_resolve"})
    monkeypatch.setattr(
        _session_gate,
        "confirmation_tools",
        AsyncMock(return_value=tools if current else frozenset[str]()),
    )
    assert (
        await _gated(
            monkeypatch,
            recorded=frozenset[str](),
            now=frozenset[str](),
            confirmed=tools if recorded else frozenset[str](),
            tool_name="lead_intake_resolve",
        )
        is expected
    )


@pytest.mark.parametrize(
    "tool", ["create_watch", "resume_watch", "rotate_watch_key", "update_watch"]
)
async def test_recorded_watch_card_is_proven_with_tool_safety_off(monkeypatch, tool):
    from daimon.core.tool_safety import OPEN_TOOL_SAFETY, WATCH_CONFIRMED_TOOLS

    runtime = _runtime()
    runtime.settings.tool_safety = OPEN_TOOL_SAFETY
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    recorded = session_tools(
        AGENT,
        frozenset(),
        tool_safety=OPEN_TOOL_SAFETY,
        public_url="https://mcp.example/mcp",
        confirmed_tools=WATCH_CONFIRMED_TOOLS,
    )
    live = SimpleNamespace(
        effective_config=SimpleNamespace(skills_sha256=NO_SKILLS, tools_sha256=hash_tools(recorded))
    )
    assert await _session_gate._recorded_as_gated(
        runtime,
        AUTH,
        live,
        tool_name=tool,
        ma_agent_id=AGENT.id,
        reported_tools_sha256=hash_tools(AGENT.tools),
    )


@pytest.mark.parametrize(
    ("tool", "proven"),
    [("create_watch", True), ("resume_watch", True), ("update_watch", False)],
)
async def test_a_session_bound_before_edits_were_gated_never_proves_an_edit(
    monkeypatch, tool, proven
):
    from daimon.core.tool_safety import OPEN_TOOL_SAFETY, WATCH_CONFIRMED_TOOLS

    runtime = _runtime()
    runtime.settings.tool_safety = OPEN_TOOL_SAFETY
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    recorded = session_tools(
        AGENT,
        frozenset(),
        tool_safety=OPEN_TOOL_SAFETY,
        public_url="https://mcp.example/mcp",
        confirmed_tools=WATCH_CONFIRMED_TOOLS - {"update_watch"},
    )
    live = SimpleNamespace(
        effective_config=SimpleNamespace(skills_sha256=NO_SKILLS, tools_sha256=hash_tools(recorded))
    )
    assert (
        await _session_gate._recorded_as_gated(
            runtime,
            AUTH,
            live,
            tool_name=tool,
            ma_agent_id=AGENT.id,
            reported_tools_sha256=hash_tools(AGENT.tools),
        )
        is proven
    )


@pytest.mark.parametrize("policy_enabled", [False, True])
@pytest.mark.parametrize(
    "requested",
    ["request_agent_backend_switch", "create_watch", "resume_watch", "rotate_watch_key"],
)
@pytest.mark.parametrize("modern", [False, True])
async def test_recorded_pre_watch_cards_preserve_non_watch_actions_only(
    monkeypatch, policy_enabled, requested, modern
):
    """An old switch card remains proof for switching, never for watch enrollment."""
    from daimon.core.tool_safety import WATCH_CONFIRMED_TOOLS

    runtime = _runtime()
    runtime.settings.tool_safety = ToolSafetyPolicy(enabled=policy_enabled)
    monkeypatch.setattr(_session_gate, "backend_selection_enabled", lambda _: True)
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    # A literal historical bind, independent of today's session_tools builder.
    names = ["add_skill"] if policy_enabled else []
    if modern:
        names.extend(sorted(WATCH_CONFIRMED_TOOLS))
    names.append("request_agent_backend_switch")
    if modern and not policy_enabled:
        names.sort()
    recorded_agent = ma_agent(
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
                "configs": [
                    {"name": name, "enabled": True, "permission_policy": {"type": "always_ask"}}
                    for name in names
                ],
            }
        ],
    )
    live = SimpleNamespace(
        effective_config=SimpleNamespace(
            skills_sha256=NO_SKILLS, tools_sha256=hash_tools(recorded_agent.tools)
        )
    )
    assert await _session_gate._recorded_as_gated(
        runtime,
        AUTH,
        live,
        tool_name=requested,
        ma_agent_id=AGENT.id,
        reported_tools_sha256=hash_tools(AGENT.tools),
    ) is (modern or requested == "request_agent_backend_switch")


_SERVER_SKILL_CARDS = {"add_server_skill", "approve_server_skill_update"}
_SKILL_IMPORT_CARDS = {
    "sync_skills",
    "save_agent_skill_files",
    "resync_agent_skills",
    "save_library_skill_files",
}


@pytest.mark.parametrize(
    ("before", "tool", "proven"),
    [
        (CONNECTION_CARD_TOOLS, "add_skill", True),
        (CONNECTION_CARD_TOOLS, "add_server_skill", True),
        (CONNECTION_CARD_TOOLS, "make_change", False),
        (CONNECTION_CARD_TOOLS, "change_connection", False),
        (CONNECTION_CARD_TOOLS | _SERVER_SKILL_CARDS, "add_skill", True),
        (CONNECTION_CARD_TOOLS | _SERVER_SKILL_CARDS, "add_server_skill", False),
        (CONNECTION_CARD_TOOLS | _SERVER_SKILL_CARDS, "approve_server_skill_update", False),
        (CONNECTION_CARD_TOOLS | _SERVER_SKILL_CARDS, "make_change", False),
        (_SKILL_IMPORT_CARDS, "add_skill", True),
        (_SKILL_IMPORT_CARDS, "sync_skills", False),
        (_SKILL_IMPORT_CARDS, "save_library_skill_files", False),
        (_SKILL_IMPORT_CARDS | CONNECTION_CARD_TOOLS, "resync_agent_skills", False),
        (_SKILL_IMPORT_CARDS | CONNECTION_CARD_TOOLS, "add_skill", True),
    ],
)
async def test_a_bind_from_before_new_carded_tools_proves_other_cards_never_theirs(
    monkeypatch, before, tool, proven
):
    """Claim 3: a session bound before a card existed never proves that card's press."""
    from daimon.core.tool_safety import CARDED_TOOLS, CONFIRMED_DAIMON_TOOLS, WATCH_CONFIRMED_TOOLS

    policy = ToolSafetyPolicy(enabled=True)
    runtime = _runtime()
    runtime.settings.tool_safety = policy
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    recorded = session_tools(
        AGENT,
        frozenset(),
        tool_safety=policy,
        public_url="https://mcp.example/mcp",
        confirmed_tools=(WATCH_CONFIRMED_TOOLS | set(CARDED_TOOLS) | {"approve_reach"}) - before,
    )
    # Policy on asks on every confirmed tool; the older bind held all but the new ones.
    older = _session_gate._without_configs(recorded, frozenset(before))  # pyright: ignore[reportPrivateUsage]
    assert before <= set(CONFIRMED_DAIMON_TOOLS)
    live = SimpleNamespace(
        effective_config=SimpleNamespace(skills_sha256=NO_SKILLS, tools_sha256=hash_tools(older))
    )
    assert (
        await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
            runtime,
            AUTH,
            live,
            tool_name=tool,
            ma_agent_id=AGENT.id,
            reported_tools_sha256=hash_tools(AGENT.tools),
        )
        is proven
    )


@pytest.mark.parametrize(
    ("named", "tool", "proven"),
    [
        ((), "add_skill", True),
        ((), "make_change", False),
        (("make_change",), "add_skill", True),
        (("make_change",), "make_change", True),
        (("make_change",), "use_my_connections", False),
    ],
)
async def test_a_bind_from_before_a_named_list_got_the_connection_asks_proves_other_cards(
    monkeypatch: pytest.MonkeyPatch, named: tuple[str, ...], tool: str, proven: bool
) -> None:
    """A card shown before the upgrade still works when pressed after it. The bind held a
    connection tool its list did not name turned off, so it proves no call to that one."""
    allow = {"type": "always_allow"}
    agent = ma_agent(
        id="agent",
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "configs": [
                    {"name": name, "enabled": True, "permission_policy": allow}
                    for name in ("add_skill", "call_tool", *named)
                ],
                "default_config": {"enabled": False, "permission_policy": allow},
            }
        ],
        mcp_servers=[{"name": "daimon-mcp", "type": "url", "url": "https://mcp.example/mcp"}],
    )
    monkeypatch.setattr(_session_gate, "retrieve_agent", AsyncMock(return_value=agent))
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    now = session_tools(
        agent, frozenset(), tool_safety=POLICY, public_url="https://mcp.example/mcp",
        confirmed_tools=frozenset(CARDED_TOOLS),
    )  # fmt: skip
    [toolset] = [tool.model_dump(mode="json") for tool in now]
    for config in toolset["configs"]:
        if config["name"] in {"make_change", "use_my_connections"} - set(named):
            config["enabled"] = False
    older = [type(now[0]).model_validate(toolset)]
    live = cast(Any, SimpleNamespace())
    live.effective_config = SimpleNamespace(skills_sha256=NO_SKILLS, tools_sha256=hash_tools(older))
    assert (
        await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
            _runtime(),
            AUTH,
            live,
            tool_name=tool,
            ma_agent_id="agent",
            reported_tools_sha256=hash_tools(agent.tools),
        )
        is proven
    )


@pytest.mark.parametrize("tamper", ["recorded_hash", "reported_tools", "missing_target_gate"])
async def test_pre_watch_card_compatibility_requires_the_exact_scoped_target_gate(
    monkeypatch, tamper
):
    runtime = _runtime()
    runtime.settings.tool_safety = ToolSafetyPolicy(enabled=False)
    monkeypatch.setattr(_session_gate, "backend_selection_enabled", lambda _: True)
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    recorded_agent = ma_agent(
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
                "configs": []
                if tamper == "missing_target_gate"
                else [
                    {
                        "name": "request_agent_backend_switch",
                        "enabled": True,
                        "permission_policy": {"type": "always_ask"},
                    }
                ],
            }
        ]
    )
    live = SimpleNamespace(
        effective_config=SimpleNamespace(
            skills_sha256=NO_SKILLS,
            tools_sha256="unrelated"
            if tamper == "recorded_hash"
            else hash_tools(recorded_agent.tools),
        )
    )
    assert not await _session_gate._recorded_as_gated(
        runtime,
        AUTH,
        live,
        tool_name="request_agent_backend_switch",
        ma_agent_id=AGENT.id,
        reported_tools_sha256="out-of-band"
        if tamper == "reported_tools"
        else hash_tools(AGENT.tools),
    )


async def test_recorded_suppression_still_proves_confirmation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent = ma_agent(
        id="agent",
        tools=[
            *AGENT.tools,
            {
                "type": "mcp_toolset",
                "mcp_server_name": "legacy",
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
                "configs": [],
            },
        ],
        mcp_servers=[
            *AGENT.mcp_servers,
            {
                "name": "legacy",
                "type": "url",
                "url": "https://mcp.example/legacy",
            },
        ],
    )
    monkeypatch.setattr(_session_gate, "retrieve_agent", AsyncMock(return_value=agent))
    monkeypatch.setattr(
        _session_gate,
        "daimon_rule_tools_for",
        AsyncMock(return_value=frozenset()),
    )
    runtime = _runtime()
    runtime.settings.repo_memory = RepoMemorySettings(
        enabled=True, legacy_mcp_server_names=("legacy",)
    )
    recorded = hash_tools(
        session_tools(
            agent,
            frozenset(),
            tool_safety=POLICY,
            public_url="https://mcp.example/mcp",
            asks_before_publishing=True,
            legacy_memory_servers=("legacy",),
        )
    )
    assert await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
        runtime,
        AUTH,
        cast(
            Any,
            SimpleNamespace(
                effective_config=SimpleNamespace(skills_sha256=NO_SKILLS, tools_sha256=recorded)
            ),
        ),
        tool_name="publish_report",
        ma_agent_id="agent",
        reported_tools_sha256=hash_tools(agent.tools),
    )


def _without_carded(tools: list[Any]) -> list[Any]:
    """The tools a session bound before the carded tools existed was sent."""
    from daimon.core.tool_safety import CARDED_TOOLS

    return [
        tool.model_copy(
            update={"configs": [c for c in tool.configs or [] if c.name not in CARDED_TOOLS]}
        )
        if tool.type == "mcp_toolset" and tool.mcp_server_name == "daimon-mcp"
        else tool
        for tool in tools
    ]


@pytest.mark.parametrize(
    ("tool_name", "proven"),
    [("add_skill", True), ("publish_report", True), ("remove_my_data", False)],
)
async def test_a_session_bound_before_the_carded_tools_proves_other_cards_never_a_carded_one(
    monkeypatch: pytest.MonkeyPatch, tool_name: str, proven: bool
) -> None:
    """The old hash still proves add_skill and publish, but no old hash authorizes a carded tool."""
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    recorded = _without_carded(
        session_tools(
            AGENT,
            frozenset[str](),
            tool_safety=POLICY,
            public_url="https://mcp.example/mcp",
            asks_before_publishing=True,
        )
    )
    live = cast(
        Any,
        SimpleNamespace(
            effective_config=SimpleNamespace(
                skills_sha256=NO_SKILLS, tools_sha256=hash_tools(recorded)
            )
        ),
    )
    assert (
        await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
            _runtime(),
            AUTH,
            live,
            tool_name=tool_name,
            ma_agent_id="agent",
            reported_tools_sha256=hash_tools(AGENT.tools),
        )
        is proven
    ), f"{tool_name} should{'' if proven else ' not'} be proven by a pre-carded bind"


@pytest.mark.parametrize("policy_enabled", [False, True])
@pytest.mark.parametrize("generation", ["pre-reach", "pre-delete", "current"])
@pytest.mark.parametrize(
    "requested", ["request_agent_backend_switch", "approve_reach", "delete_post"]
)
async def test_recorded_cards_with_or_before_the_reach_gate(
    monkeypatch, policy_enabled, generation, requested
):
    """Today's binds carry the reach and delete gates; an older one proves every card it
    gated, never one it lacked."""
    from daimon.core.tool_safety import (
        DELETE_APPROVAL_TOOLS,
        REACH_APPROVAL_TOOLS,
        WATCH_CONFIRMED_TOOLS,
    )

    runtime = _runtime()
    runtime.settings.tool_safety = ToolSafetyPolicy(enabled=policy_enabled)
    monkeypatch.setattr(_session_gate, "backend_selection_enabled", lambda _: True)
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    names = {"request_agent_backend_switch", *WATCH_CONFIRMED_TOOLS}
    if policy_enabled:
        names.add("add_skill")
    if generation != "pre-reach":
        names |= REACH_APPROVAL_TOOLS
    if generation == "current":
        names |= DELETE_APPROVAL_TOOLS
    ordered = (
        ["add_skill", *sorted(names - {"add_skill", "request_agent_backend_switch"})]
        + ["request_agent_backend_switch"]
        if policy_enabled
        else sorted(names)
    )
    recorded_agent = ma_agent(
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
                "configs": [
                    {"name": name, "enabled": True, "permission_policy": {"type": "always_ask"}}
                    for name in ordered
                ],
            }
        ],
    )
    live = SimpleNamespace(
        effective_config=SimpleNamespace(
            skills_sha256=NO_SKILLS, tools_sha256=hash_tools(recorded_agent.tools)
        )
    )

    proven = await _session_gate._recorded_as_gated(
        runtime,
        AUTH,
        live,
        tool_name=requested,
        ma_agent_id=AGENT.id,
        reported_tools_sha256=hash_tools(AGENT.tools),
    )

    expected = {
        "approve_reach": generation != "pre-reach",
        "delete_post": generation == "current",
    }.get(requested, True)
    assert proven is expected, (
        "a bind proves the cards it gated, and only one made with a card proves its call"
    )


@pytest.mark.parametrize(
    "requested", ["add_skill", "remove_my_data", "approve_reach", "delete_post"]
)
async def test_a_session_bound_before_both_the_carded_and_reach_gates_proves_only_other_cards(
    monkeypatch: pytest.MonkeyPatch, requested: str
) -> None:
    """The two older formats are independent: a bind lacking both proves neither new kind.
    A bind from before the reach card is from before the delete card too."""
    from daimon.core.tool_safety import CARDED_TOOLS, DELETE_APPROVAL_TOOLS, REACH_APPROVAL_TOOLS

    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    newer = frozenset(CARDED_TOOLS) | REACH_APPROVAL_TOOLS | DELETE_APPROVAL_TOOLS
    recorded = session_tools(
        AGENT,
        frozenset[str](),
        tool_safety=POLICY,
        public_url="https://mcp.example/mcp",
        asks_before_publishing=True,
    )
    recorded = [
        tool.model_copy(update={"configs": [c for c in tool.configs or [] if c.name not in newer]})
        if tool.type == "mcp_toolset" and tool.mcp_server_name == "daimon-mcp"
        else tool
        for tool in recorded
    ]
    live = cast(
        Any,
        SimpleNamespace(
            effective_config=SimpleNamespace(
                skills_sha256=NO_SKILLS, tools_sha256=hash_tools(recorded)
            )
        ),
    )

    proven = await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
        _runtime(),
        AUTH,
        live,
        tool_name=requested,
        ma_agent_id="agent",
        reported_tools_sha256=hash_tools(AGENT.tools),
    )

    assert proven is (requested == "add_skill"), (
        f"{requested} should{'' if requested == 'add_skill' else ' not'} be proven by an older bind"
    )


async def test_a_bind_made_with_the_places_toolset_proves_the_card(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A session bound with a place's tool features still proves its recorded card."""
    toolset = SessionToolset(daimon_tools=True, builtins={"bash": False})
    monkeypatch.setattr(
        _session_gate, "_candidate_toolsets", AsyncMock(return_value=[DEFAULT_TOOLSET, toolset])
    )
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    recorded = session_tools(
        AGENT,
        frozenset[str](),
        tool_safety=POLICY,
        public_url="https://mcp.example/mcp",
        asks_before_publishing=True,
        toolset=toolset,
    )
    live = cast(
        Any,
        SimpleNamespace(
            effective_config=SimpleNamespace(
                skills_sha256=NO_SKILLS, tools_sha256=hash_tools(recorded)
            )
        ),
    )
    assert await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
        _runtime(),
        AUTH,
        live,
        tool_name="publish_report",
        ma_agent_id="agent",
        reported_tools_sha256=hash_tools(AGENT.tools),
    ), "a bind made with the place's toolset must prove the publish card"


@pytest.mark.parametrize("moves_asked", [False, True])
@pytest.mark.parametrize("tool", ["request_channel_pin", "request_selfhosted_models", "add_skill"])
async def test_a_bind_from_either_era_of_provider_moves_still_proves_every_other_card(
    monkeypatch, moves_asked, tool
):
    """A session bound while provider moves asked, or while they didn't, proves its other cards."""
    from daimon.core.confirmation import backend_switch_tools
    from daimon.core.tool_safety import CARDED_TOOLS, PROVIDER_MOVE_TOOLS, WATCH_CONFIRMED_TOOLS

    policy = ToolSafetyPolicy(enabled=True)
    runtime = _runtime()
    runtime.settings.tool_safety = policy
    monkeypatch.setattr(_session_gate, "backend_selection_enabled", lambda _: True)
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    today = WATCH_CONFIRMED_TOOLS | set(CARDED_TOOLS) | {"approve_reach"}
    switches = backend_switch_tools(enabled=True) - (set() if moves_asked else PROVIDER_MOVE_TOOLS)
    recorded = session_tools(
        AGENT,
        frozenset(),
        tool_safety=policy,
        public_url="https://mcp.example/mcp",
        confirmed_tools=today | switches,
    )
    live = SimpleNamespace(
        effective_config=SimpleNamespace(skills_sha256=NO_SKILLS, tools_sha256=hash_tools(recorded))
    )
    proven = await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
        runtime,
        AUTH,
        live,
        tool_name=tool,
        ma_agent_id=AGENT.id,
        reported_tools_sha256=hash_tools(AGENT.tools),
    )
    assert proven, f"the old bind's {tool} card must still count"


@pytest.mark.parametrize(
    ("tool", "proven"),
    [
        ("add_skill", True),
        ("request_channel_pin", True),
        ("request_agent_backend_switch", True),
        ("request_selfhosted_models", False),  # that bind asked for the old name, not this tool
    ],
)
async def test_a_bind_that_named_the_retired_allowlist_tool_still_proves_its_other_cards(
    monkeypatch, tool, proven
):
    """A session set up before `request_provider_allowlist` became `request_selfhosted_models`."""
    from daimon.core.confirmation import backend_switch_tools
    from daimon.core.tool_safety import CARDED_TOOLS, WATCH_CONFIRMED_TOOLS

    policy = ToolSafetyPolicy(enabled=True)
    runtime = _runtime()
    runtime.settings.tool_safety = policy
    monkeypatch.setattr(_session_gate, "backend_selection_enabled", lambda _: True)
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    today = WATCH_CONFIRMED_TOOLS | set(CARDED_TOOLS) | {"approve_reach"}
    previous = backend_switch_tools(enabled=True) - {"request_selfhosted_models"}
    recorded = session_tools(
        AGENT,
        frozenset(),
        tool_safety=policy,
        public_url="https://mcp.example/mcp",
        confirmed_tools=today | previous | {"request_provider_allowlist"},
    )
    live = SimpleNamespace(
        effective_config=SimpleNamespace(skills_sha256=NO_SKILLS, tools_sha256=hash_tools(recorded))
    )
    assert (
        await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
            runtime,
            AUTH,
            live,
            tool_name=tool,
            ma_agent_id=AGENT.id,
            reported_tools_sha256=hash_tools(AGENT.tools),
        )
        is proven
    )


class _NoSession:
    async def __aenter__(self) -> object:
        return object()

    async def __aexit__(self, *_: object) -> None:
        return None


@pytest.mark.parametrize(
    ("responder", "private", "place", "expected"),
    [
        ("agent", False, ("c", "t"), None),
        ("other", False, ("c", "t"), "other_agents_session"),
        ("agent", True, ("c", "t"), "source_context_unavailable"),
        ("agent", False, ("elsewhere", "t"), "source_context_unavailable"),
        ("agent", False, ("c", "elsewhere"), "source_context_unavailable"),
        ("agent", False, ("c", None), None),
        ("agent", False, ("elsewhere", None), "source_context_unavailable"),
        ("agent", False, (None, None), "source_context_unavailable"),
    ],
)
async def test_an_ungated_read_checks_place_and_responder_but_never_a_card(
    monkeypatch, responder, private, place, expected
):
    """`gated=False` needs no card or gate, yet still needs this thread's own public session."""
    from daimon.adapters.mcp.tools._session_gate import session_card_gap

    runtime = _runtime()
    runtime.session_factory = _NoSession  # type: ignore[misc]
    live = SimpleNamespace(ma_session_id="session", effective_config=None)
    monkeypatch.setattr(_session_gate, "get_live_thread_session", AsyncMock(return_value=live))
    monkeypatch.setattr(_session_gate, "card_satisfied", lambda _auth: True)
    agent = SimpleNamespace(id="agent", tools=[])
    monkeypatch.setattr(
        _session_gate,
        "retrieve_session",
        AsyncMock(return_value=SimpleNamespace(agent=agent, metadata={})),
    )
    facts = SimpleNamespace(private=private, channel=place[0], thread=place[1])
    monkeypatch.setattr(_session_gate, "session_facts", lambda *_a, **_k: facts)
    monkeypatch.setattr(_session_gate, "has_confirmation_gate", lambda *_a, **_k: False)
    monkeypatch.setattr(_session_gate, "_recorded_as_gated", AsyncMock(return_value=False))
    origin = cast(
        Any,
        SimpleNamespace(
            attended=True,
            platform="discord",
            session_thread_id="t",
            parent_channel_id="c",
            responder_ma_agent_id=responder,
        ),
    )
    gap = await session_card_gap(
        runtime,
        AUTH,
        origin,
        tool_name="request_agent_backend_switch",
        require_public_context=True,
        gated=False,
    )
    assert gap == expected, f"responder={responder} private={private} place={place}: {gap}"


async def test_a_session_bound_without_the_identity_servers_still_proves_its_card(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A contained room's session runs the agent without its signed-identity servers."""
    from daimon.core.relay_scope import without_identity_relays

    agent = ma_agent(
        id="agent",
        tools=[
            *AGENT.tools,
            *(
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": n,
                    "configs": [],
                    "default_config": {
                        "enabled": True,
                        "permission_policy": {"type": "always_allow"},
                    },
                }
                for n in ("old-records", "tools")
            ),
        ],
        mcp_servers=[
            *AGENT.mcp_servers,
            {
                "name": "old-records",
                "type": "url",
                "url": "https://mcp.example/mcp-identity/old-records",
            },
            {"name": "tools", "type": "url", "url": "https://mcp.example/mcp-identity/tools"},
        ],
    )
    stripped, names = without_identity_relays(agent, public_url="https://mcp.example/mcp")
    assert names == {"old-records", "tools"}, "both identity servers are stripped"
    assert [s.name for s in stripped.mcp_servers] == ["daimon-mcp"], "only daimon-mcp is kept"
    monkeypatch.setattr(_session_gate, "retrieve_agent", AsyncMock(return_value=agent))
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))

    async def proven(bound: Any) -> bool:
        recorded = hash_tools(
            session_tools(
                bound,
                frozenset[str](),
                tool_safety=POLICY,
                public_url="https://mcp.example/mcp",
                asks_before_publishing=True,
            )
        )
        return await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
            _runtime(),
            AUTH,
            cast(
                Any,
                SimpleNamespace(
                    effective_config=SimpleNamespace(skills_sha256=NO_SKILLS, tools_sha256=recorded)
                ),
            ),
            tool_name="publish_report",
            ma_agent_id="agent",
            reported_tools_sha256=hash_tools(agent.tools),
        )

    assert await proven(stripped), "bound without the identity servers"
    assert await proven(agent), "bound with them, as before"


@pytest.mark.parametrize(("off_in", "expected"), [("ran", ["bash"]), ("billed", [])])
async def test_the_tools_of_a_session_are_those_of_the_channel_it_ran_in(
    db_session_factory: async_sessionmaker[AsyncSession], off_in: str, expected: list[str]
) -> None:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        await set_feature_value(
            session, tenant_id=tenant.id, target=FeatureTarget("channel", channel_id=off_in),
            key="tool.bash", value="off", set_by=None, surface="chat",
        )  # fmt: skip
        live = await new_thread_session(
            session, tenant_id=tenant.id, thread_id="300", ma_session_id="sesn",
            ma_agent_id="agent", channel_id="billed", budget_channel_id="billed",
            place=SessionPlace("discord", "ran", "300"),
        )  # fmt: skip
    runtime = cast(McpRuntime, SimpleNamespace(session_factory=db_session_factory, settings=None))
    caller = auth_identity(uuid.UUID(int=2), tenant.id, role=Role.USER)

    found = await _candidate_toolsets(runtime, caller, live, AGENT)

    assert [name for tools in found for name, on in tools.builtins.items() if not on] == expected
