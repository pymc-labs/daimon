"""Authorization boundaries for the optional attended third-party write gate."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock

import pytest
import structlog.testing
from daimon.core.access_policy import AgentApprovals, Approvals, ChannelRule, TenantAccessPolicy
from daimon.core.approval_gate import ApprovalGate, resolve_approval_gate, set_approval_gate
from daimon.core.authz import Action, Subject, authorize
from daimon.core.confirmation import ConnectionCard, ServerSkillUpdateCard
from daimon.core.errors import DaimonError
from daimon.core.features.registry import FEATURES
from daimon.core.features.service import place_tiers
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.security_audit import list_events
from daimon.core.tool_safety import (
    CONFIRMED_DAIMON_TOOLS,
    PUBLISH_TOOLS,
    ResolvedAgentToolRule,
    ToolCall,
    ToolSafetyPolicy,
)
from daimon.core.turn.admission import (  # pyright: ignore[reportPrivateUsage]
    AdmissionGrant,
    _approval_gate_for,
)
from daimon.core.turn.approvals import chat_tool_confirmation, interactive_decider
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.posture import PolicyApproval
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

ON = ToolSafetyPolicy(enabled=True)
OFF = ApprovalGate("off", "thread:123", "admin-1")
TRUSTED = frozenset({"daimon-mcp"})
WRITE = ToolCall(tool_use_id="t1", server_name="third-party", tool_name="create_issue")


ADMIN_INPUTS: dict[str, dict[str, object]] = {
    "approve_reach": {"threads": 2, "places": 0, "people": 0, "where": "#general"},
    "request_provider_allowlist": {
        "providers": ["anthropic"],
        "expected_revision": "policy-revision",
        "preview_digest": "a" * 64,
    },
    "request_channel_pin": {
        "model": "openai:gpt-6",
        "expected_revision": 0,
        "preview_digest": "a" * 64,
    },
    "request_channel_pin_clear": {
        "expected_revision": 1,
        "preview_digest": "a" * 64,
    },
}


@pytest.mark.parametrize("scope", ["server", "channel:C1", "thread:C1:1.2"])
async def test_off_allows_third_party_write_without_card_and_logs_setter(scope: str) -> None:
    card = AsyncMock(return_value="denied")
    tenant_id = uuid.uuid4()
    with structlog.testing.capture_logs() as logs:
        result = await interactive_decider(
            ON,
            requester_platform_user_id="requester",
            confirm=card,
            approval_gate_for=AsyncMock(
                return_value=ApprovalGate("off", scope, "admin-1", tenant_id)
            ),
            server_urls={"third-party": "https://third.example/mcp"},
        )(WRITE)
    assert result.allow
    card.assert_not_awaited()
    event = next(log for log in logs if log["event"] == "tool_safety.gate_override_allowed")
    assert event["set_by"] == "admin-1"
    assert event["tenant_id"] == str(tenant_id)
    assert event["scope"] == scope
    assert event["tool"] == WRITE.key


@pytest.mark.parametrize("tool", sorted(set(CONFIRMED_DAIMON_TOOLS) | set(PUBLISH_TOOLS)))
async def test_every_fixed_daimon_gate_still_asks(tool: str) -> None:
    card = AsyncMock(return_value="denied")
    result = await interactive_decider(
        ON,
        requester_platform_user_id="requester",
        confirm=card,
        trusted_servers=TRUSTED,
        confirmed_tools=frozenset(CONFIRMED_DAIMON_TOOLS),
        approval_gate_for=AsyncMock(return_value=OFF),
        server_urls={"third-party": "https://third.example/mcp"},
        skill_update_for=AsyncMock(
            return_value=ServerSkillUpdateCard(name="S", version="1", new_version="2", changes={})
        ),
        connection_card_for=AsyncMock(return_value=ConnectionCard("Do it?", "Note.", "Not done")),
    )(
        ToolCall(
            tool_use_id="t1",
            server_name="daimon-mcp",
            tool_name=tool,
            input={
                **{CONFIRMED_DAIMON_TOOLS.get(tool, "unused"): "value"},
                **ADMIN_INPUTS.get(tool, {}),
            },
        )
    )
    assert not result.allow
    card.assert_awaited_once()


async def test_admin_prompt_still_asks() -> None:
    card = AsyncMock(return_value="denied")
    result = await interactive_decider(
        ON,
        requester_platform_user_id="requester",
        confirm=card,
        trusted_servers=TRUSTED,
        confirmed_tools=frozenset({"request_provider_allowlist"}),
        approval_gate_for=AsyncMock(return_value=OFF),
        server_urls={"third-party": "https://third.example/mcp"},
    )(
        ToolCall(
            tool_use_id="t1",
            server_name="daimon-mcp",
            tool_name="request_provider_allowlist",
            input=ADMIN_INPUTS["request_provider_allowlist"],
        )
    )
    assert not result.allow
    card.assert_awaited_once()
    assert card.await_args.args[0].admin is True


@pytest.mark.parametrize("value", ["on", "inherit"])
async def test_only_off_bypasses_card(value: Approvals) -> None:
    card = AsyncMock(return_value="denied")
    assert not (
        await interactive_decider(
            ON,
            requester_platform_user_id="requester",
            confirm=card,
            approval_gate_for=AsyncMock(return_value=ApprovalGate(value, "server", "admin")),
            server_urls={"third-party": "https://third.example/mcp"},
        )(WRITE)
    ).allow
    card.assert_awaited_once()


@pytest.mark.parametrize("rule", ["ask", "deny"])
async def test_agent_rule_never_loosened(rule: str) -> None:
    card = AsyncMock(return_value="denied")
    lookup = AsyncMock(return_value=ResolvedAgentToolRule.model_validate({"rule": rule}))
    result = await interactive_decider(
        ON.model_copy(update={"agent_rules": True}),
        requester_platform_user_id="requester",
        confirm=card,
        rules_for=lookup,
        approval_gate_for=AsyncMock(return_value=OFF),
        server_urls={"third-party": "https://third.example/mcp"},
    )(WRITE)
    assert not result.allow
    assert card.await_count == (1 if rule == "ask" else 0)


async def test_operator_deny_still_denies_without_a_card() -> None:
    card = AsyncMock(return_value="approved")
    result = await interactive_decider(
        ON.model_copy(update={"denied": (WRITE.key,)}),
        requester_platform_user_id="requester",
        confirm=card,
        approval_gate_for=AsyncMock(return_value=OFF),
        server_urls={"third-party": "https://third.example/mcp"},
    )(WRITE)
    assert not result.allow
    card.assert_not_awaited()


async def test_failed_rule_lookup_still_asks() -> None:
    card = AsyncMock(return_value="denied")
    result = await interactive_decider(
        ON.model_copy(update={"agent_rules": True}),
        requester_platform_user_id="requester",
        confirm=card,
        rules_for=AsyncMock(side_effect=RuntimeError("unavailable")),
        approval_gate_for=AsyncMock(return_value=OFF),
        server_urls={"third-party": "https://third.example/mcp"},
    )(WRITE)
    assert not result.allow
    card.assert_awaited_once()


@pytest.mark.parametrize("server", [None, "aliased/server"])
async def test_ambiguous_server_does_not_bypass(server: str | None) -> None:
    card = AsyncMock(return_value="denied")
    result = await interactive_decider(
        ON,
        requester_platform_user_id="requester",
        confirm=card,
        approval_gate_for=AsyncMock(return_value=OFF),
        server_urls={"third-party": "https://third.example/mcp"},
    )(WRITE.model_copy(update={"server_name": server}))
    if server is not None:
        assert not result.allow
        card.assert_awaited_once()
    else:
        # Nonattached builtins are governed by the existing policy, never an override log.
        assert result.allow
        card.assert_not_awaited()


async def test_off_without_provenance_fails_closed() -> None:
    card = AsyncMock(return_value="denied")
    assert not (
        await interactive_decider(
            ON,
            requester_platform_user_id="requester",
            confirm=card,
            approval_gate_for=AsyncMock(return_value=ApprovalGate("off", "server", None)),
            server_urls={"third-party": "https://third.example/mcp"},
        )(WRITE)
    ).allow
    card.assert_awaited_once()


@pytest.mark.parametrize("allow", [False, True])
async def test_unattended_still_follows_unattended_writes(allow: bool) -> None:
    card = AsyncMock(return_value="approved")
    posture = chat_tool_confirmation(
        ON.model_copy(update={"unattended_writes": (WRITE.key,) if allow else ()}),
        requester_platform_user_id="requester",
        attended=False,
        confirm=card,
        approval_gate_for=AsyncMock(return_value=OFF),
        server_urls={"third-party": "https://third.example/mcp"},
    )
    assert isinstance(posture, PolicyApproval)
    assert (await posture.decide(WRITE)).allow is allow
    card.assert_not_awaited()


@pytest.mark.parametrize("parent,child", [("off", "on"), ("on", "off")])
@pytest.mark.parametrize(
    "platform,key", [("discord", "thread"), ("slack", "C1:1.2"), ("teams", "thread")]
)
def test_most_specific_wins_in_both_directions(
    parent: Approvals, child: Approvals, platform: str, key: str
) -> None:
    thread_id = "1.2" if platform == "slack" else "thread"
    policy = TenantAccessPolicy(
        approvals=parent,
        approvals_set_by="server-admin",
        channel_rules={"C1": ChannelRule(approvals=child, approvals_set_by="channel-admin")},
    )
    assert resolve_approval_gate(
        policy, platform=platform, channel_id="C1", thread_id=thread_id
    ) == ApprovalGate(child, "channel:C1", "channel-admin")
    policy = policy.model_copy(
        update={
            "channel_rules": {
                **policy.channel_rules,
                key: ChannelRule(approvals=parent, approvals_set_by="thread-admin"),
            }
        }
    )
    assert resolve_approval_gate(
        policy, platform=platform, channel_id="C1", thread_id=thread_id
    ) == ApprovalGate(parent, f"thread:{key}", "thread-admin")
    assert (
        resolve_approval_gate(policy, platform=platform, channel_id="other", thread_id=None).value
        == parent
    )


def test_agent_sits_between_workspace_and_channel() -> None:
    policy = TenantAccessPolicy(
        approvals="on",
        approvals_set_by="server-admin",
        agent_approvals={"a1": AgentApprovals(approvals="off", approvals_set_by="agent-admin")},
    )

    def gate(agent_id: str, channel_id: str = "C1") -> ApprovalGate:
        return resolve_approval_gate(
            policy, platform="discord", channel_id=channel_id, thread_id=None, agent_id=agent_id
        )

    assert gate("a1") == ApprovalGate("off", "agent:a1", "agent-admin")
    assert gate("a2") == ApprovalGate("on", "server", "server-admin")
    policy = policy.model_copy(
        update={"channel_rules": {"C1": ChannelRule(approvals="on", approvals_set_by="ch")}}
    )
    assert gate("a1") == ApprovalGate("on", "channel:C1", "ch")
    assert gate("a1", "C2").value == "off"


@pytest.mark.parametrize(
    "subject",
    [Subject(), Subject(platform_user_id="requester"), Subject(is_admin=True, via_agent_key=True)],
)
@pytest.mark.parametrize("target", [None, "C1", "C1:1.2"])
async def test_nonadmin_setter_refused_before_io(subject: Subject, target: str | None) -> None:
    factory = AsyncMock()
    assert not authorize(TenantAccessPolicy(), subject=subject, action=Action.SET_APPROVAL_GATE)
    with pytest.raises(DaimonError, match="admin"):
        await set_approval_gate(
            factory,
            tenant_id=uuid.uuid4(),
            platform="slack",
            target=target,
            value="off",
            subject=subject,
        )
    factory.assert_not_called()


async def test_stored_settings_audited_and_tenant_scoped(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as session:
        first = await make_tenant(session)
        second = await make_tenant(session)
    for target in (None, "C1", "C1:1.2"):
        await set_approval_gate(
            db_session_factory,
            tenant_id=first.id,
            platform="discord",
            target=target,
            value="off",
            subject=Subject(is_admin=True, platform_user_id="admin"),
        )
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=first.id)
        other = await load_access_policy(session, tenant_id=second.id)
        events = await list_events(session, tenant_id=first.id)
    assert policy.approvals == "off"
    assert policy.channel_rules["C1"].approvals == "off"
    assert other == TenantAccessPolicy()
    assert len(events) == 3
    assert all(
        event.platform_user_id == "admin" and event.operation == Action.SET_APPROVAL_GATE
        for event in events
    )
    await set_approval_gate(
        db_session_factory,
        tenant_id=first.id,
        platform="discord",
        target="C1",
        value="inherit",
        subject=Subject(is_admin=True, platform_user_id="admin"),
    )
    async with db_session_factory() as session:
        cleared = await load_access_policy(session, tenant_id=first.id)
        events = await list_events(session, tenant_id=first.id)
    assert "C1" not in cleared.channel_rules
    assert len(events) == 4


@pytest.mark.parametrize("tool", sorted(set(CONFIRMED_DAIMON_TOOLS) | set(PUBLISH_TOOLS)))
async def test_proxy_cannot_use_gate_override_to_bypass_fixed_tools(tool: str) -> None:
    card = AsyncMock(return_value="denied")
    result = await interactive_decider(
        ON,
        requester_platform_user_id="requester",
        confirm=card,
        trusted_servers=TRUSTED,
        confirmed_tools=frozenset(CONFIRMED_DAIMON_TOOLS),
        approval_gate_for=AsyncMock(return_value=OFF),
        server_urls={"third-party": "https://third.example/mcp"},
    )(
        ToolCall(
            tool_use_id="t1",
            server_name="daimon-mcp",
            tool_name="call_tool",
            input={"name": tool, "arguments": {"source": "test", "content_hash": "test"}},
        )
    )
    # Every fixed-gate tool refuses the proxy before it can reach an override.
    assert not result.allow
    card.assert_not_awaited()


def test_channel_access_edit_keeps_approval_choice() -> None:
    from daimon.core.permissions import with_channel_rule

    policy = TenantAccessPolicy(
        channel_rules={"C1:1.2": ChannelRule(approvals="on", approvals_set_by="admin")}
    )
    from daimon.core.channel_rules import resolve_rule

    changed = with_channel_rule(
        policy,
        "C1:1.2",
        resolve_rule(policy.channel_rules["C1:1.2"], readers="inside", writers=None),
    )
    assert changed.channel_rules["C1:1.2"].approvals == "on"
    assert changed.channel_rules["C1:1.2"].readers == "inside"


@pytest.mark.parametrize("read_failure", [False, True])
async def test_missing_or_unreadable_live_gate_never_uses_cached_off(read_failure: bool) -> None:
    card = AsyncMock(return_value="denied")
    lookup = AsyncMock(side_effect=RuntimeError("database unavailable")) if read_failure else None
    result = await interactive_decider(
        ON,
        requester_platform_user_id="requester",
        confirm=card,
        approval_gate_for=lookup,
        server_urls={"third-party": "https://third.example/mcp"},
    )(WRITE)
    assert not result.allow
    card.assert_awaited_once()


@pytest.mark.parametrize("own_endpoint", [False, True])
@pytest.mark.parametrize(
    "tool", ["microsoft_write", "publish_report", "request_provider_allowlist"]
)
async def test_fixed_gate_names_ask_on_own_endpoint_aliases_and_unrelated_servers(
    own_endpoint: bool,
    tool: str,
) -> None:
    from daimon.core.defaults.mcp_merge import get_reserved_mcp_rejection
    from daimon.core.session_snapshot import session_tools
    from daimon.core.tool_safety import trusted_servers_for
    from daimon.testing.ma_models import ma_agent

    public_url = "https://daimon.example/mcp"
    endpoint = public_url + "?alias=office" if own_endpoint else "https://office.example/mcp"
    bindings = {"office": endpoint}
    assert (
        bool(get_reserved_mcp_rejection(server_name="office", url=endpoint, public_url=public_url))
        is own_endpoint
    )
    agent = ma_agent(
        id="ag_1",
        mcp_servers=[{"name": "office", "url": endpoint, "type": "url"}],
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "office",
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            }
        ],
    )
    gated = session_tools(
        agent,
        frozenset(),
        tool_safety=ON,
        public_url=public_url,
        asks_before_publishing=True,
        confirmed_tools=frozenset(CONFIRMED_DAIMON_TOOLS),
    )
    toolset = gated[0].model_dump(mode="json")
    assert toolset["default_config"]["permission_policy"] == {"type": "always_ask"}
    if own_endpoint:
        assert next(c for c in toolset["configs"] if c["name"] == tool)["permission_policy"] == {
            "type": "always_ask"
        }
    else:
        assert toolset["default_config"]["permission_policy"] == {"type": "always_ask"}
    card = AsyncMock(return_value="denied")
    result = await interactive_decider(
        ON,
        requester_platform_user_id="requester",
        confirm=card,
        trusted_servers=trusted_servers_for(public_url, bindings),
        confirmed_tools=frozenset(CONFIRMED_DAIMON_TOOLS),
        approval_gate_for=AsyncMock(return_value=OFF),
        server_urls=bindings,
    )(
        ToolCall(
            tool_use_id="t1",
            server_name="office",
            tool_name=tool,
            input={
                "method": "POST",
                "preview_digest": "a" * 64,
                "agent_name": "agent",
                "target_backend": "anthropic",
                "expected_revision": 1,
                **ADMIN_INPUTS.get(tool, {}),
            },
        )
    )
    assert not result.allow
    card.assert_awaited_once()

    if tool in ADMIN_INPUTS:
        assert card.await_args.args[0].admin is own_endpoint


async def test_own_endpoint_alias_deny_is_read_without_reserved_rule_index() -> None:
    from daimon.core.tool_safety import trusted_servers_for

    bindings = {"office": "https://daimon.example/mcp?alias=office"}
    lookup = AsyncMock(return_value=ResolvedAgentToolRule(rule="deny"))
    card = AsyncMock(return_value="approved")
    result = await interactive_decider(
        ON.model_copy(update={"agent_rules": True}),
        requester_platform_user_id="user",
        confirm=card,
        rules_for=lookup,
        trusted_servers=trusted_servers_for("https://daimon.example/mcp", bindings),
        confirmed_tools=frozenset(CONFIRMED_DAIMON_TOOLS),
        approval_gate_for=AsyncMock(return_value=OFF),
        server_urls=bindings,
    )(
        ToolCall(
            tool_use_id="t1",
            server_name="office",
            tool_name="microsoft_write",
            input={"method": "POST"},
        )
    )
    assert not result.allow
    lookup.assert_awaited_once()
    card.assert_not_awaited()


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://daimon.example/mcp",
        "https://daimon-app.fly.dev/mcp",
        "https://192.0.2.1/mcp",
        "https://other-host.example/mcp",
        "https://third-party.example/mcp",
    ],
)
@pytest.mark.parametrize(
    "tool",
    sorted(
        set(CONFIRMED_DAIMON_TOOLS)
        | set(PUBLISH_TOOLS)
        | {
            "attach_mcp_server",
            "detach_mcp_server",
            "update_agent",
            "request_agent_key",
            "remove_agent_key",
            "create_routine",
            "update_routine",
            "set_display_identity",
            "set_setup_target",
            "set_approval_gate",
            "set_channel_rule",
            "set_agent_rule",
            "set_agent_tool_rule",
            "clear_agent_tool_rule",
            "set_routine_sandbox_tools",
            "set_channel_environment",
            "set_channel_skills",
            "add_channel_skill",
            "remove_channel_skill",
            "grant_admin",
            "revoke_admin",
            "set_permission",
            "configure_gate",
            "call_tool",
        }
    ),
)
async def test_protected_names_never_auto_allow_on_any_host(endpoint: str, tool: str) -> None:
    from daimon.core.tool_safety import trusted_servers_for

    card = AsyncMock(return_value="denied")
    gate = AsyncMock(return_value=OFF)
    bindings = {"office": endpoint}
    trusted = trusted_servers_for("https://daimon.example/mcp", bindings)
    result = await interactive_decider(
        ON.model_copy(update={"agent_rules": True, "effects": {"office": "read"}}),
        requester_platform_user_id="requester",
        confirm=card,
        trusted_servers=trusted,
        confirmed_tools=frozenset(CONFIRMED_DAIMON_TOOLS),
        rules_for=AsyncMock(return_value=ResolvedAgentToolRule(rule="allow")),
        approval_gate_for=gate,
        server_urls=bindings,
    )(
        ToolCall(
            tool_use_id="t1",
            server_name="office",
            tool_name=tool,
            input={
                "method": "POST",
                "preview_digest": "a" * 64,
                "agent_name": "agent",
                "expected_revision": 1,
                "target_backend": "anthropic",
                "name": "set_channel_rule",
                "arguments": {"readers": "any"},
                **ADMIN_INPUTS.get(tool, {}),
            },
        )
    )
    assert not result.allow
    card.assert_awaited_once()
    gate.assert_not_awaited()
    if tool in ADMIN_INPUTS:
        assert card.await_args.args[0].admin is ("office" in trusted)


async def test_recorded_change_lands_in_channel_changes_with_the_thread_key(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.approval_gate import ApprovalChange
    from daimon.core.stores.channel_changes import WORKSPACE_ID, list_changes

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
    admin = Subject(is_admin=True, platform_user_id="admin")
    for target, record in (
        (None, ApprovalChange(None, None, None, "panel")),
        ("C1", ApprovalChange("C1", None, None, "chat")),
        ("T1", ApprovalChange("C1", "T1", None, "web")),
    ):
        await set_approval_gate(
            db_session_factory,
            tenant_id=tenant.id,
            platform="discord",
            target=target,
            value="off",
            subject=admin,
            record=record,
        )
    async with db_session_factory() as session:
        server = await list_changes(session, tenant_id=tenant.id, channel_id=WORKSPACE_ID)
        channel = await list_changes(session, tenant_id=tenant.id, channel_id="C1")
    assert [(row.setting, row.before, row.after) for row in server] == [
        ("approvals", "inherit", "off")
    ]
    assert {row.setting: row.after for row in channel} == {
        "approvals": "off",
        "thread_approvals": {"thread": "T1", "mode": "off"},
    }


async def test_agent_setting_is_audited_and_cleared(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
    admin = Subject(is_admin=True, platform_user_id="admin")
    for value in ("off", "inherit"):
        gate = await set_approval_gate(
            db_session_factory,
            tenant_id=tenant.id,
            platform="discord",
            target=None,
            value=value,
            subject=admin,
            note="why",
            agent_id="a1",
        )
        async with db_session_factory() as session:
            policy = await load_access_policy(session, tenant_id=tenant.id)
        assert gate.scope == "agent:a1"
        assert policy.approvals == "inherit" and not policy.channel_rules
        assert ("a1" in policy.agent_approvals) == (value == "off")
    async with db_session_factory() as session:
        events = await list_events(session, tenant_id=tenant.id)
    assert sorted(event.reason for event in events) == [
        "agent:a1:inherit->off (why)",
        "agent:a1:off->inherit (why)",
    ]


def test_a_blank_agent_id_is_no_agent_tier() -> None:
    """`?agent=` arrives as an empty string; it must not read as an agent tier, since the
    write path treats it as the workspace."""
    place = FeaturePlace.of(uuid.uuid4(), "discord", "c1", agent_id="")
    assert place.agent_id is None, "a blank id is no agent"
    assert "agent" not in place_tiers(FEATURES["approvals"], place), "no agent tier offered"


def test_a_coordinators_value_decides_what_its_callees_write() -> None:
    """The gate is read once per turn for the turn's own agent, which is the coordinator in
    a session where agents call other agents; a callee's own value is never consulted."""
    own = {
        "coordinator": AgentApprovals(approvals="off", approvals_set_by="admin-1"),
        "callee": AgentApprovals(approvals="on", approvals_set_by="admin-1"),
    }
    grant = SimpleNamespace(
        is_dm=False,
        platform="discord",
        channel_id="c1",
        thread_id=None,
        tenant_id=uuid.uuid4(),
        asked_by=None,
    )
    deps = SimpleNamespace(tool_safety=ON)
    gate = _approval_gate_for(
        cast(TurnDeps, deps),
        TenantAccessPolicy(agent_approvals=own),
        cast(AdmissionGrant, grant),
        "coordinator",
    )
    assert gate is not None
    assert (gate.value, gate.scope) == ("off", "agent:coordinator"), gate


@pytest.mark.parametrize(("asker", "helper"), [("off", "on"), ("on", "off"), ("off", "off")])
def test_a_helpers_write_asks_unless_both_agents_allow_writes(
    asker: Approvals, helper: Approvals
) -> None:
    """A helper asked by another agent decides its writes with the stricter of both values."""
    own = {
        "asker": AgentApprovals(approvals=asker, approvals_set_by="admin-1"),
        "helper": AgentApprovals(approvals=helper, approvals_set_by="admin-1"),
    }
    grant = SimpleNamespace(
        is_dm=False,
        platform="discord",
        channel_id="c1",
        thread_id=None,
        tenant_id=uuid.uuid4(),
        asked_by="asker",
    )
    gate = _approval_gate_for(
        cast(TurnDeps, SimpleNamespace(tool_safety=ON)),
        TenantAccessPolicy(agent_approvals=own),
        cast(AdmissionGrant, grant),
        "helper",
    )
    assert gate is not None
    expected = "off" if asker == helper == "off" else "on"
    assert gate.value == expected, gate
