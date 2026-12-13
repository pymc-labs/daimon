"""A session bound with daimon agent rules still proves its card from the recorded hash."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import _session_gate
from daimon.core import agent_mcp_credentials
from daimon.core.config import RepoMemorySettings
from daimon.core.features.model_input import DEFAULT_TOOLSET, SessionToolset
from daimon.core.session_snapshot import hash_skills, hash_tools, session_tools
from daimon.core.space_reads import Switch
from daimon.core.stores.domain import Role
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.testing.ma_models import ma_agent

from .harness import auth_identity

NO_SKILLS = hash_skills(())


TENANT = uuid.UUID(int=1)
# Spaces Off, as the request's middleware sets it (`AuthIdentity.spaces`): the session's
# servers are hidden as before Spaces, read with no database.
AUTH = auth_identity(uuid.UUID(int=2), TENANT, role=Role.USER, spaces=Switch(False))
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
    # The gate reads the hidden servers through `space_reads.vault_hidden_names`, which reads
    # this name from its module when the call runs.
    monkeypatch.setattr(
        agent_mcp_credentials,
        "resolve_hidden_mcp_server_names",
        AsyncMock(return_value=frozenset[str]()),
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


NOTION = ma_agent(
    id="agent",
    tools=[
        *[tool.model_dump(mode="json") for tool in AGENT.tools],
        {
            "type": "mcp_toolset",
            "mcp_server_name": "notion",
            "configs": [],
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
        },
    ],
    mcp_servers=[
        {"name": "daimon-mcp", "type": "url", "url": "https://mcp.example/mcp"},
        {"name": "notion", "type": "url", "url": "https://notion.example/mcp"},
    ],
)


@pytest.mark.parametrize("hidden", [frozenset({"notion"}), frozenset[str]()])
async def test_a_session_bound_without_a_hidden_server_is_proven_by_what_the_gate_hides(
    monkeypatch: pytest.MonkeyPatch, hidden: frozenset[str]
) -> None:
    """A session bound with a server left off (no key for this caller) proves its card only
    when the gate leaves the same server off: the hidden names reach the comparison, read
    as before Spaces below On (`space_reads.vault_hidden_names`, no shared keys)."""
    from daimon.core.ma_identity import derive_agent_uuid

    monkeypatch.setattr(_session_gate, "retrieve_agent", AsyncMock(return_value=NOTION))
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    resolved = AsyncMock(return_value=hidden)
    monkeypatch.setattr(agent_mcp_credentials, "resolve_hidden_mcp_server_names", resolved)
    bound = session_tools(
        NOTION,
        frozenset({"notion"}),
        tool_safety=POLICY,
        public_url="https://mcp.example/mcp",
        asks_before_publishing=True,
        daimon_rule_tools=frozenset[str](),
    )
    live = SimpleNamespace(
        effective_config=SimpleNamespace(skills_sha256=NO_SKILLS, tools_sha256=hash_tools(bound))
    )
    proven = await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
        _runtime(),
        AUTH,
        cast(Any, live),
        tool_name="publish_report",
        ma_agent_id="agent",
        reported_tools_sha256=hash_tools(NOTION.tools),
    )
    assert proven is bool(hidden), "the card is proven only with the server hidden as bound"
    assert resolved.await_args is not None
    assert resolved.await_args.kwargs == dict(
        tenant_id=TENANT,
        agent_id=derive_agent_uuid(tenant_id=TENANT, ma_agent_id="agent"),
        account_id=AUTH.account_id,
        server_urls={server.name: server.url for server in NOTION.mcp_servers},
        shared_urls=None,
    ), "below On: the agent's own keys, no shared ones"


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


@pytest.mark.parametrize(
    ("tool", "proven"),
    [("add_skill", True), ("add_server_skill", False), ("approve_server_skill_update", False)],
)
async def test_a_bind_from_before_server_skills_proves_other_cards_never_theirs(
    monkeypatch, tool, proven
):
    from daimon.core.tool_safety import CARDED_TOOLS, CONFIRMED_DAIMON_TOOLS, WATCH_CONFIRMED_TOOLS

    policy = ToolSafetyPolicy(enabled=True)
    runtime = _runtime()
    runtime.settings.tool_safety = policy
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    before = {"add_server_skill", "approve_server_skill_update"}
    recorded = session_tools(
        AGENT,
        frozenset(),
        tool_safety=policy,
        public_url="https://mcp.example/mcp",
        confirmed_tools=(WATCH_CONFIRMED_TOOLS | set(CARDED_TOOLS) | {"approve_reach"}) - before,
    )
    # Policy on asks on every confirmed tool; the older bind held all but the new two.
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
@pytest.mark.parametrize("tool", ["request_channel_pin", "request_provider_allowlist", "add_skill"])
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
                for n in ("grove", "tools")
            ),
        ],
        mcp_servers=[
            *AGENT.mcp_servers,
            {"name": "grove", "type": "url", "url": "https://mcp.example/mcp-identity/grove"},
            {"name": "tools", "type": "url", "url": "https://mcp.example/mcp-identity/tools"},
        ],
    )
    stripped, names = without_identity_relays(agent, public_url="https://mcp.example/mcp")
    assert names == {"grove", "tools"} and [s.name for s in stripped.mcp_servers] == ["daimon-mcp"]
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


_OFF_HERE = SessionToolset(off_capabilities=frozenset({"builtin_integrations"}))


def _turn_template(
    policy: ToolSafetyPolicy, toolset: SessionToolset, *, publishing: bool = False
) -> list[dict[str, Any]]:
    """The tools a chat turn binds today: the turn's own confirmed set, at `toolset`."""
    from daimon.core.confirmation import confirmed_tools_for_turn

    deps = SimpleNamespace(
        backend_selection_enabled=False, microsoft_send=False, tool_safety=policy
    )
    tools = session_tools(
        AGENT,
        frozenset[str](),
        tool_safety=policy,
        public_url="https://mcp.example/mcp",
        asks_before_publishing=publishing,
        confirmed_tools=confirmed_tools_for_turn(cast(Any, deps)),
        toolset=toolset,
    )
    return [tool.model_dump(mode="json") for tool in tools]


def _named_none_of(tools: list[dict[str, Any]], names: frozenset[str]) -> list[dict[str, Any]]:
    """`tools` with no Daimon config naming any of `names`: a template from before they existed."""
    return [
        {**tool, "configs": [c for c in tool.get("configs") or [] if c["name"] not in names]}
        if tool.get("mcp_server_name") == "daimon-mcp"
        else tool
        for tool in tools
    ]


@pytest.mark.parametrize("policy_enabled", [False, True], ids=["safety-off", "safety-on"])
@pytest.mark.parametrize("switch", ["off", "on"])
@pytest.mark.parametrize(
    ("shape", "asked", "proven"),
    [
        # Today's bind, at the switch's value: every card it holds is proven. Below On the
        # write is off and still asking; the server refuses its call before any card.
        ("today", "delete_post", True),
        ("today", "dub_create", True),
        # Bound before the built-in integrations existed: every other card, never theirs.
        ("before integrations", "delete_post", True),
        ("before integrations", "dub_create", False),
        # A template no release ever sent: nothing.
        ("unknown: a card missing", "delete_post", False),
        ("unknown: an extra tool asking", "delete_post", False),
    ],
)
async def test_a_bind_before_the_integrations_proves_every_card_but_theirs(
    monkeypatch: pytest.MonkeyPatch,
    policy_enabled: bool,
    switch: str,
    shape: str,
    asked: str,
    proven: bool,
) -> None:
    """Through `_recorded_as_gated` with the place's toolsets as a live session has them: a
    switch below On hides the integrations' tools (`hidden_daimon_tools`), On asks on their
    writes as a new conversation does. The older shapes combined with this one are the
    literal templates above, none of which names an integration's tool."""
    from daimon.core.integration_registry import TOOLS

    policy = ToolSafetyPolicy(enabled=policy_enabled)
    runtime = _runtime()
    runtime.settings.tool_safety = policy
    monkeypatch.setattr(_session_gate, "daimon_rule_tools_for", AsyncMock(return_value=frozenset()))
    here = _OFF_HERE if switch == "off" else DEFAULT_TOOLSET
    monkeypatch.setattr(
        _session_gate, "_candidate_toolsets", AsyncMock(return_value=[DEFAULT_TOOLSET, here])
    )
    today = _turn_template(policy, here)
    recorded = {
        "today": today,
        "before integrations": _named_none_of(today, TOOLS),
        "unknown: a card missing": _named_none_of(today, frozenset({"delete_post"})),
        "unknown: an extra tool asking": [
            {
                **tool,
                "configs": [
                    *(tool.get("configs") or []),
                    {
                        "name": "list_agents",
                        "enabled": True,
                        "permission_policy": {"type": "always_ask"},
                    },
                ],
            }
            if tool.get("mcp_server_name") == "daimon-mcp"
            else tool
            for tool in _named_none_of(today, TOOLS)
        ],
    }[shape]
    if switch == "off" and shape == "today":
        assert {c["name"]: c["enabled"] for t in today for c in t.get("configs") or [] if c["name"] in TOOLS} == dict.fromkeys(TOOLS, False), "Off offers none of them"  # fmt: skip
    live = SimpleNamespace(
        effective_config=SimpleNamespace(
            skills_sha256=NO_SKILLS, tools_sha256=hash_tools(ma_agent(tools=recorded).tools)
        )
    )
    assert (
        await _session_gate._recorded_as_gated(  # pyright: ignore[reportPrivateUsage]
            runtime,
            AUTH,
            cast(Any, live),
            tool_name=asked,
            ma_agent_id="agent",
            reported_tools_sha256=hash_tools(AGENT.tools),
        )
        is proven
    ), f"{shape} asking {asked}"
