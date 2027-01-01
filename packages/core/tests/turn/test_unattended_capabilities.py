"""Unattended capability limits, exercised through a fake MA transport."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable
from copy import deepcopy
from dataclasses import replace
from datetime import datetime
from functools import partial
from types import UnionType
from typing import Annotated, Any, Literal, Union, cast, get_args, get_origin
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from anthropic._models import construct_type  # pyright: ignore[reportPrivateImportUsage]
from anthropic.types.beta import BetaManagedAgentsSession
from anthropic.types.beta.beta_managed_agents_model_config import BetaManagedAgentsModelConfig
from daimon.core.features.model_input import SessionToolset, builtin_enabled
from daimon.core.mux_backend import platform_scope
from daimon.core.private_job import private_tool_names, private_tools
from daimon.core.session_snapshot import session_tools
from daimon.core.tool_safety import (
    CARDED_TOOLS,
    ToolCall,
    ToolSafetyPolicy,
    has_confirmation_gate,
)
from daimon.core.turn import unattended_capabilities as caps
from daimon.core.turn.approvals import chat_tool_confirmation
from daimon.core.turn.driver import run_turn, unattended_sends
from daimon.core.turn.errors import SHELL_UNATTENDED, AdmissionDenied
from daimon.core.turn.posture import BillingExempt, PolicyApproval, ToolConfirmationResult
from daimon.core.turn.unattended import gate_session_snapshot, session_gate, unattended_posture
from daimon.core.turn.unattended_capabilities import (
    ENTRY_POINT_POLICY,
    SKILL_READER,
    ServerTool,
    StepTools,
    UnattendedEntryPoint,
    capability_posture,
    constrain_capabilities,
    require_allowed_capabilities,
    restore_capabilities,
    unattended_entry_point,
)
from daimon.testing import ma_agent
from daimon.testing.ma_sessions import (
    FakeSessionsState,
    make_fake_sessions_handler,
    session_turn_sse,
)
from daimon.testing.private_job_grid import TOOL_ROWS, ToolRow
from daimon.testing.turn_fakes import RecordingLifecycle
from daimon.testing.turn_leg import LEG_SCOPE
from mux.contracts.ids import Scope
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    build_fake_anthropic,
    combine_handlers,
    json_body,
    make_fake_ma_handler,
    send_events_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import BaseModel
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import make_status_idle

_constrain_capabilities = partial(
    constrain_capabilities, public_url=None, session_factory=None, tenant_id=None
)


ENTRY_POINTS: tuple[UnattendedEntryPoint, ...] = tuple(
    entry for entry in get_args(UnattendedEntryPoint) if entry != "long_job"
)
ALLOW = {"enabled": True, "permission_policy": {"type": "always_allow"}}
BUILTINS = ("bash", "write", "edit")


def _tools() -> list[dict[str, Any]]:
    return [
        {
            "type": "agent_toolset_20260401",
            "default_config": ALLOW,
            "configs": [{"name": name, **ALLOW} for name in BUILTINS],
        },
        {
            "type": "mcp_toolset",
            "mcp_server_name": "linear",
            "default_config": ALLOW,
            "configs": [{"name": "create_issue", **ALLOW}],
        },
    ]


SERVERS = [{"name": "linear", "type": "url", "url": "https://linear.example/mcp"}]


def _root_session(**agent: Any) -> BetaManagedAgentsSession:
    agent.setdefault("tools", _tools())
    agent.setdefault("mcp_servers", deepcopy(SERVERS))
    return ma_session(id="ses_coordinator", agent=ma_agent(id="agent_coordinator", **agent))


def _coordinator_session() -> BetaManagedAgentsSession:
    session = _root_session().model_dump(mode="json")
    child = ma_session(
        agent=ma_agent(id="agent_worker", tools=_tools(), mcp_servers=deepcopy(SERVERS))
    ).agent.model_dump(mode="json", exclude={"multiagent"})
    session["agent"]["multiagent"] = {"type": "coordinator", "agents": [child]}
    # Validate the full provider shape: the roster contains definitions, not IDs.
    return BetaManagedAgentsSession.model_validate(session)


def _with_agent_field(**fields: Any) -> BetaManagedAgentsSession:
    """A snapshot as the SDK parses a provider response: unvalidated, extras kept."""
    session = _root_session().model_dump(mode="json")
    session["agent"].update(fields)
    return cast(
        BetaManagedAgentsSession, construct_type(type_=BetaManagedAgentsSession, value=session)
    )


_FILE: dict[str, Any] = {
    "id": "sesrsc_1",
    "type": "file",
    "file_id": "file_1",
    "mount_path": "/mnt/session/uploads/a.txt",
    "created_at": "2026-10-01T00:00:00Z",
    "updated_at": "2026-10-01T00:00:00Z",
}


def _mutated(change: Callable[[dict[str, Any]], object]) -> BetaManagedAgentsSession:
    """A root snapshot changed in its raw provider form, then parsed as the SDK does."""
    session = _root_session().model_dump(mode="json")
    change(session)
    return cast(
        BetaManagedAgentsSession, construct_type(type_=BetaManagedAgentsSession, value=session)
    )


def _set(path: str, value: object) -> Callable[[dict[str, Any]], object]:
    """Set a dotted path (list indices as numbers) in a raw snapshot."""

    def change(session: dict[str, Any]) -> None:
        *parents, leaf = path.split(".")
        node: Any = session
        for key in parents:
            node = node[int(key)] if key.isdigit() else node[key]
        node[int(leaf) if leaf.isdigit() else leaf] = value

    return change


_HIDDEN = {"future_capability": True}
_ASKING = {"enabled": True, "permission_policy": {"type": "always_ask"}}

# A reviewed scalar that became an object or a list, at each kind of node.
_HIDDEN_SHAPES: dict[str, Callable[[dict[str, Any]], object]] = {
    "agent_version_object": _set("agent.version", _HIDDEN),
    "system_list": _set("agent.system", [_HIDDEN]),
    "server_url_object": _set("agent.mcp_servers.0.url", _HIDDEN),
    "builtin_enabled_object": _set("agent.tools.0.default_config.enabled", _HIDDEN),
    "builtin_config_enabled_list": _set("agent.tools.0.configs.0.enabled", [_HIDDEN]),
    "mcp_config_name_object": _set("agent.tools.1.configs.0.name", _HIDDEN),
    "policy_type_object": _set("agent.tools.1.default_config.permission_policy.type", _HIDDEN),
    "policy_list": _set("agent.tools.1.default_config.permission_policy", [_HIDDEN]),
    "tool_null": _set("agent.tools.1", None),
    "tool_list": _set("agent.tools.1", [_HIDDEN]),
    "environment_id_object": _set("environment_id", _HIDDEN),
    "vault_id_object": _set("vault_ids", [_HIDDEN]),
    "resource_mount_object": lambda s: s["resources"].append({**_FILE, "mount_path": _HIDDEN}),
    "checkout_name_list": lambda s: s["resources"].append(
        {
            "id": "sesrsc_2",
            "type": "github_repository",
            "url": "https://github.com/o/r",
            "mount_path": "/workspace/r",
            "checkout": {"type": "branch", "name": [_HIDDEN]},
            "created_at": "2026-10-01T00:00:00Z",
            "updated_at": "2026-10-01T00:00:00Z",
        }
    ),
    # Nothing to rewrite (already asking, no built-ins): no update would
    # run the native schema, so admission alone must catch it.
    "no_change_enabled_object": lambda s: s["agent"].update(
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "linear",
                "default_config": {**_ASKING, "enabled": _HIDDEN},
                "configs": [{"name": "create_issue", **_ASKING}],
            }
        ]
    ),
}


class _FutureModelConfig(BetaManagedAgentsModelConfig):
    """An SDK upgrade that starts parsing a field this release never reviewed."""

    budget: dict[str, Any] | None = None


def _sdk_recognized_field() -> BetaManagedAgentsSession:
    session = _root_session()
    model = _FutureModelConfig.model_validate({"id": session.agent.model.id})
    return session.model_copy(update={"agent": session.agent.model_copy(update={"model": model})})


def _can_run_without_decider(toolset: dict[str, Any], name: str) -> bool:
    config = next((c for c in toolset["configs"] if c["name"] == name), None)
    effective: dict[str, Any] = {**toolset["default_config"], **(config or {})}
    return effective["enabled"] and effective["permission_policy"]["type"] != "always_ask"


def _builtins_runnable(tools: list[dict[str, Any]]) -> bool:
    return any(
        _can_run_without_decider(t, name)
        for t in tools
        if t["type"] == "agent_toolset_20260401"
        for name in BUILTINS
    )


def _scope() -> Scope:
    return Scope(
        tenant_id=str(uuid.uuid4()),
        account_id=str(uuid.uuid4()),
        principal_id="owner",
        authorization_id="grant",
    )


class _Provider:
    """A fake MA session that applies only supplied update fields, as MA does."""

    def __init__(self, snapshot: BetaManagedAgentsSession) -> None:
        self.state = snapshot.model_dump(mode="json")
        self.updates: list[dict[str, Any]] = []
        self.at_send: list[dict[str, Any]] = []
        router = MARouter()
        router.add(
            "GET",
            rf"/v1/sessions/{snapshot.id}$",
            lambda _r, _m: httpx.Response(200, json=self.state),
        )
        router.add("POST", rf"/v1/sessions/{snapshot.id}$", self._update)
        router.add("POST", rf"/v1/sessions/{snapshot.id}/events$", self._send)
        router.add(
            "GET",
            rf"/v1/sessions/{snapshot.id}/events/stream$",
            lambda _r, _m: session_turn_sse(make_status_idle(event_id="sevt_done")),
        )
        self.client = build_fake_anthropic(router.dispatch)

    def _update(self, request: httpx.Request, _match: Any) -> httpx.Response:
        agent = json_body(request)["agent"]
        self.updates.append(agent)
        self.state["agent"].update(agent)
        return httpx.Response(200, json=self.state)

    def _send(self, request: httpx.Request, _match: Any) -> httpx.Response:
        assert json_body(request)["events"][0]["type"] == "user.message"
        self.at_send.append(deepcopy(self.state["agent"]))
        return send_events_response([])


async def _drive(
    snapshot: BetaManagedAgentsSession,
    entry_point: UnattendedEntryPoint | None,
    *,
    policy: ToolSafetyPolicy | None = None,
    public_url: str | None = None,
    routine_sandbox_tools: bool = False,
    step_tools: StepTools | None = None,
) -> tuple[_Provider, Any]:
    provider = _Provider(snapshot)
    policy = policy or ToolSafetyPolicy(enabled=True)
    try:
        with unattended_sends(
            session_gate(
                provider.client,
                snapshot.id,
                policy,
                scope=platform_scope("unattended capability regression"),
                public_url=public_url,
                session_factory=None,
                tenant_id=None,
                entry_point=entry_point,
                routine_sandbox_tools=routine_sandbox_tools,
                step_tools=step_tools,
            )
        ):
            result = await run_turn(
                anthropic=provider.client,
                session_id=snapshot.id,
                user_message="nightly work",
                lifecycle=RecordingLifecycle(),
                cancel=asyncio.Event(),
                billing=BillingExempt(reason="cli-operator-run"),
                scope=LEG_SCOPE,
                tool_confirmation=unattended_posture(
                    policy,
                    session=snapshot,
                    public_url=public_url,
                    session_factory=None,
                    tenant_id=None,
                    entry_point=entry_point,
                    routine_sandbox_tools=routine_sandbox_tools,
                ),
            )
    except AdmissionDenied as err:
        result = err
    finally:
        await provider.client.close()
    return provider, result


@pytest.mark.parametrize("entry_point", [None, *ENTRY_POINTS])
async def test_coordinator_session_is_refused_before_any_send(
    entry_point: UnattendedEntryPoint | None,
) -> None:
    """MA cannot drop `multiagent` from a live session, so the turn never starts.

    The roster's children carry always_allow built-ins and MCP writes; neither
    the root update nor the message is sent.
    """
    provider, result = await _drive(_coordinator_session(), entry_point)

    error = result if isinstance(result, AdmissionDenied) else result.error
    assert isinstance(error, AdmissionDenied)
    assert error.reason == "backend_unsupported"
    assert provider.updates == []
    assert provider.at_send == []


@pytest.mark.parametrize("entry_point", [None, *ENTRY_POINTS])
async def test_unattended_send_always_disables_builtins(
    entry_point: UnattendedEntryPoint | None,
) -> None:
    """A real driver send observes the provider's post-gate effective snapshot."""
    provider, result = await _drive(_root_session(), entry_point)

    assert result.error is None
    [agent] = provider.at_send
    assert provider.updates, "the unattended gate must run before the message"
    root_mcp = next(t for t in agent["tools"] if t["type"] == "mcp_toolset")
    assert not _can_run_without_decider(root_mcp, "create_issue")
    assert not _builtins_runnable(agent["tools"])
    [builtin] = [t for t in agent["tools"] if t["type"] == "agent_toolset_20260401"]
    assert builtin["default_config"]["enabled"] is False
    assert all(config["enabled"] is False for config in builtin["configs"])


def test_entry_point_policy_table() -> None:
    """Every unattended entry point disables the sandbox; watches also deny skills."""
    assert set(ENTRY_POINT_POLICY) == {*ENTRY_POINTS, "long_job"}
    off = {name for name, policy in ENTRY_POINT_POLICY.items() if not policy.allow_builtins}
    assert off == set(ENTRY_POINTS)
    assert not ENTRY_POINT_POLICY["watch"].allow_skills
    assert caps.capability_policy(None) == caps.CapabilityPolicy(
        allow_builtins=False, allow_skills=False
    )


@pytest.mark.parametrize("entry_point", [None, *ENTRY_POINTS])
def test_only_a_routine_takes_the_sandbox_opt_in(entry_point: UnattendedEntryPoint | None) -> None:
    """Watches, wakes, chat, workers, `daimon run` and checkpoints ignore the flag."""
    opted = caps.capability_policy(entry_point, routine_sandbox_tools=True)
    assert opted.allow_builtins is (entry_point == "routine")
    assert not caps.capability_policy(entry_point).allow_builtins
    if entry_point is not None:
        assert opted.allow_skills == ENTRY_POINT_POLICY[entry_point].allow_skills


def _with_custom_tool() -> BetaManagedAgentsSession:
    return _root_session(
        tools=[
            *_tools(),
            {
                "type": "custom",
                "name": "local_fn",
                "description": "d",
                "input_schema": {"type": "object"},
            },
        ]
    )


@pytest.mark.parametrize("entry_point", ENTRY_POINTS)
async def test_routine_opt_in_keeps_builtins_on_the_wire(entry_point: UnattendedEntryPoint) -> None:
    """An opted-in routine sends its built-ins as authored; every other entry point
    still disables them, and custom tools are removed either way."""
    provider, result = await _drive(_with_custom_tool(), entry_point, routine_sandbox_tools=True)

    assert result.error is None
    [agent] = provider.at_send
    assert _builtins_runnable(agent["tools"]) is (entry_point == "routine")
    assert all(t["type"] != "custom" for t in agent["tools"])
    root_mcp = next(t for t in agent["tools"] if t["type"] == "mcp_toolset")
    assert not _can_run_without_decider(root_mcp, "create_issue")


@pytest.mark.parametrize("private", [False, True], ids=["routine", "private_job"])
@pytest.mark.parametrize("policy", ["always_allow", "always_ask", "auto"])
async def test_custom_tool_session_runs_without_its_tool(private: bool, policy: str) -> None:
    ma = FakeMAState()
    client = build_fake_anthropic(
        combine_handlers(
            make_fake_sessions_handler(FakeSessionsState(ma=ma)), make_fake_ma_handler(ma)
        )
    )
    try:
        agent = await client.beta.agents.create(
            name="custom-tool-agent",
            model="claude-sonnet-4-6",
            tools=cast(
                Any,
                [
                    {
                        "type": "custom",
                        "name": "local_fn",
                        "description": "local",
                        "input_schema": {"type": "object"},
                        "permission_policy": {"type": policy},
                    }
                ],
            ),
        )
        session = await client.beta.sessions.create(agent=agent.id, environment_id="env_test")
        assert session.agent.tools[0].model_dump(mode="json")["permission_policy"] == {
            "type": policy
        }
        provider, result = await _drive(
            session, "routine", step_tools=private_tools(builtins=False) if private else None
        )
        assert not isinstance(result, AdmissionDenied)
        assert result.error is None
        assert provider.at_send
        assert all(tool["type"] != "custom" for tool in provider.at_send[0]["tools"])
    finally:
        await client.close()


@pytest.mark.parametrize("field", ["tool", "policy", "policy_type"])
def test_unknown_custom_tool_field_is_refused(field: str) -> None:
    tool: dict[str, Any] = {
        "type": "custom",
        "name": "local_fn",
        "description": "local",
        "input_schema": {"type": "object"},
        "permission_policy": {"type": "always_allow"},
    }
    if field == "tool":
        tool["future_field"] = True
        path = r"session\.agent\.tools\.2\.future_field"
    else:
        if field == "policy":
            tool["permission_policy"]["future_field"] = True
            path = r"session\.agent\.tools\.2\.permission_policy\.future_field"
        else:
            tool["permission_policy"]["type"] = "future"
            path = r"session\.agent\.tools\.2\.permission_policy\.type"
    session = _mutated(lambda raw: raw["agent"]["tools"].append(tool))
    with pytest.raises(AdmissionDenied, match=path):
        require_allowed_capabilities(session)


@pytest.mark.parametrize("policy", [None, "absent"])
def test_custom_tool_without_a_policy_is_reviewed(policy: str | None) -> None:
    tool: dict[str, Any] = {
        "type": "custom",
        "name": "local_fn",
        "description": "local",
        "input_schema": {"type": "object"},
    }
    if policy is None:
        tool["permission_policy"] = None
    session = _mutated(lambda raw: raw["agent"]["tools"].append(tool))
    require_allowed_capabilities(session)


def test_custom_tool_policy_requires_a_type() -> None:
    session = _mutated(
        lambda raw: raw["agent"]["tools"].append(
            {
                "type": "custom",
                "name": "local_fn",
                "description": "local",
                "input_schema": {"type": "object"},
                "permission_policy": {},
            }
        )
    )
    with pytest.raises(AdmissionDenied, match=r"session\.agent\.tools\.2\.permission_policy\.type"):
        require_allowed_capabilities(session)


@pytest.mark.parametrize("path", ["narrowed_by_wake", "narrowed_by_private_job"])
async def test_a_narrowed_custom_tool_session_can_be_given_its_tools_back(path: str) -> None:
    ma = FakeMAState()
    client = build_fake_anthropic(
        combine_handlers(
            make_fake_sessions_handler(FakeSessionsState(ma=ma)), make_fake_ma_handler(ma)
        )
    )
    try:
        agent = await client.beta.agents.create(
            name="custom-tool-agent",
            model="claude-sonnet-4-6",
            tools=[
                {
                    "type": "custom",
                    "name": "local_fn",
                    "description": "local",
                    "input_schema": {"type": "object"},
                }
            ],
        )
        made = await client.beta.sessions.create(agent=agent.id, environment_id="env_test")
        await client.beta.sessions.events.send(
            made.id, events=[{"type": "user.message", "content": [{"type": "text", "text": "hi"}]}]
        )
        original_session = await client.beta.sessions.retrieve(made.id)
        original = caps.SessionToolConfig.of(original_session)
        assert original.tools[0]["permission_policy"] == {"type": "always_allow"}
        await gate_session_snapshot(
            client,
            original_session,
            ToolSafetyPolicy(enabled=True),
            scope=platform_scope("test"),
            public_url=None,
            session_factory=None,
            tenant_id=None,
            entry_point="wake" if path == "narrowed_by_wake" else "routine",
            step_tools=private_tools(builtins=False) if path == "narrowed_by_private_job" else None,
        )
        await client.beta.sessions.events.send(
            made.id, events=[{"type": "user.message", "content": [{"type": "text", "text": "run"}]}]
        )
        narrowed = await client.beta.sessions.retrieve(made.id)
        assert all(tool.type != "custom" for tool in narrowed.agent.tools)
        await restore_capabilities(client, original_session, original, scope=platform_scope("test"))
        await client.beta.sessions.events.send(
            made.id,
            events=[{"type": "user.message", "content": [{"type": "text", "text": "next"}]}],
        )
        restored = await client.beta.sessions.retrieve(made.id)
        assert caps.SessionToolConfig.of(restored) == original
    finally:
        await client.close()


@pytest.mark.parametrize("entry_point", [None, *ENTRY_POINTS])
async def test_decider_lets_builtins_through_only_for_an_opted_in_routine(
    entry_point: UnattendedEntryPoint | None,
) -> None:
    inner = AsyncMock(return_value=caps.ToolConfirmationResult(allow=True))
    opted_in = entry_point == "routine"
    posture = caps.capability_posture(
        PolicyApproval(decide=inner),
        allow_builtins=caps.capability_policy(
            entry_point, routine_sandbox_tools=True
        ).allow_builtins,
    )
    decision = await posture.decide(
        ToolCall(tool_use_id="tu_builtin", server_name=None, tool_name="bash")
    )
    assert decision.allow is opted_in
    assert inner.await_count == (1 if opted_in else 0)


@pytest.mark.parametrize(
    ("origin", "entry_point"),
    [("routine", "routine"), ("chat", "wake"), ("relay", "wake")],
)
def test_prepared_origin_maps_to_entry_point(origin: Any, entry_point: str) -> None:
    assert unattended_entry_point(origin) == entry_point


@pytest.mark.parametrize("entry_point", [None, *ENTRY_POINTS])
@pytest.mark.parametrize("name", BUILTINS)
async def test_unattended_decider_always_refuses_builtins(
    entry_point: UnattendedEntryPoint | None, name: str
) -> None:
    """Asking is not enough: with built-ins off the decider refuses them too."""
    posture = unattended_posture(
        ToolSafetyPolicy(enabled=True),
        session=_root_session(),
        public_url=None,
        session_factory=None,
        tenant_id=None,
        entry_point=entry_point,
    )
    decision = await posture.decide(
        ToolCall(tool_use_id="tu_builtin", server_name=None, tool_name=name)
    )
    assert decision.allow is False


async def test_attended_chat_posture_is_unchanged() -> None:
    """Only unattended turns go through the capability limits."""
    posture = chat_tool_confirmation(
        ToolSafetyPolicy(enabled=True),
        requester_platform_user_id="U1",
        confirm=None,
    )
    assert isinstance(posture, PolicyApproval)
    decision = await posture.decide(ToolCall(tool_use_id="tu", server_name=None, tool_name="bash"))
    assert decision.allow


@pytest.mark.parametrize(
    "snapshot",
    [
        pytest.param(lambda: _with_agent_field(sandbox_policy={"network": "open"}), id="extra"),
        pytest.param(
            lambda: _with_agent_field(
                tools=[{"type": "computer_use_20270101", "default_config": ALLOW}]
            ),
            id="tool_type",
        ),
        pytest.param(
            lambda: _with_agent_field(
                tools=[{**_tools()[1], "grants": ["everything"]}],
            ),
            id="tool_field",
        ),
        pytest.param(
            lambda: _with_agent_field(
                mcp_servers=[{**SERVERS[0], "headers": {"x": "y"}}],
            ),
            id="server_field",
        ),
        pytest.param(_coordinator_session, id="multiagent"),
        pytest.param(lambda: _with_agent_field(sandbox_policy={}), id="empty_agent_field"),
        pytest.param(lambda: _with_agent_field(sandbox_policy=None), id="null_agent_field"),
        pytest.param(
            lambda: _mutated(lambda s: s["agent"]["tools"][0]["default_config"].update(net=1)),
            id="builtin_default_config_field",
        ),
        pytest.param(
            lambda: _mutated(lambda s: s["agent"]["tools"][0]["configs"][0].update(net={})),
            id="builtin_config_field",
        ),
        pytest.param(
            lambda: _mutated(lambda s: s["agent"]["tools"][0]["configs"][0].update(type="write")),
            id="builtin_config_foreign_type",
        ),
        pytest.param(
            lambda: _mutated(
                lambda s: s["agent"]["tools"][0]["configs"][0].update(url_sources={"type": "any"})
            ),
            id="url_sources_off_a_url_tool",
        ),
        pytest.param(
            lambda: _mutated(
                lambda s: s["agent"]["tools"][0]["configs"].append(
                    {"name": "web_fetch", **ALLOW, "url_sources": {"type": "rules", "x": 1}}
                )
            ),
            id="url_sources_unknown_shape",
        ),
        pytest.param(
            lambda: _mutated(lambda s: s["agent"]["tools"][1]["configs"][0].update(scope="*")),
            id="mcp_config_field",
        ),
        pytest.param(
            lambda: _mutated(
                lambda s: s["agent"]["tools"][1]["default_config"]["permission_policy"].update(
                    budget=5
                )
            ),
            id="permission_policy_field",
        ),
        pytest.param(
            lambda: _mutated(
                lambda s: s["agent"]["tools"][1]["configs"][0].update(
                    permission_policy={"type": "allow_within_budget"}
                )
            ),
            id="permission_policy_type",
        ),
        pytest.param(
            lambda: _mutated(
                lambda s: s["agent"]["tools"][1]["configs"][0].update(
                    permission_policy={"type": "auto"}
                )
            ),
            id="toolset_auto_policy_type",
        ),
        pytest.param(
            lambda: _mutated(
                lambda s: s["agent"]["tools"][1]["configs"].append(
                    {"name": "create_issue", **ALLOW}
                )
            ),
            id="duplicate_config",
        ),
        pytest.param(
            lambda: _mutated(lambda s: s["agent"]["mcp_servers"].append(dict(SERVERS[0]))),
            id="duplicate_server",
        ),
        pytest.param(
            lambda: _mutated(lambda s: s["resources"].append({**_FILE, "exec": True})),
            id="resource_field",
        ),
        pytest.param(
            lambda: _mutated(lambda s: s["resources"].append({**_FILE, "type": "shell"})),
            id="resource_type",
        ),
        *(
            pytest.param(partial(_mutated, change), id=f"shape_{name}")
            for name, change in _HIDDEN_SHAPES.items()
        ),
    ],
)
@pytest.mark.parametrize("entry_point", ENTRY_POINTS)
async def test_unknown_capability_is_refused_before_mutation(
    snapshot: Any, entry_point: UnattendedEntryPoint, monkeypatch: pytest.MonkeyPatch
) -> None:
    update = AsyncMock()
    monkeypatch.setattr(caps, "update_session_record", update)
    session = snapshot()
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        require_allowed_capabilities(session, allow_skills=True)
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await gate_session_snapshot(
            MagicMock(),
            session,
            ToolSafetyPolicy(enabled=True),
            scope=_scope(),
            public_url=None,
            session_factory=None,
            tenant_id=None,
            entry_point=entry_point,
        )
    update.assert_not_awaited()


@pytest.mark.parametrize("entry_point", ENTRY_POINTS)
async def test_skills_follow_the_entry_point_policy(
    entry_point: UnattendedEntryPoint, monkeypatch: pytest.MonkeyPatch
) -> None:
    update = AsyncMock()
    monkeypatch.setattr(caps, "update_session_record", update)
    session = _root_session(skills=[{"type": "custom", "skill_id": "skill_x", "version": "1"}])
    gate = gate_session_snapshot(
        MagicMock(),
        session,
        ToolSafetyPolicy(enabled=True),
        scope=_scope(),
        public_url=None,
        session_factory=None,
        tenant_id=None,
        entry_point=entry_point,
    )
    if ENTRY_POINT_POLICY[entry_point].allow_skills:
        await gate
        update.assert_awaited_once()
        # Skills need read; Managed Agents refuses an update that removes it from them.
        sent = update.await_args.kwargs["agent"]["tools"]
        assert builtin_enabled(sent, SKILL_READER) is True, sent
        assert builtin_enabled(sent, "bash") is False, "the other built-ins stay off"
    else:
        with pytest.raises(AdmissionDenied, match="backend_unsupported"):
            await gate
        update.assert_not_awaited()


_SKILL = {"type": "custom", "skill_id": "skill_x", "version": "1"}
ASK = {"enabled": True, "permission_policy": {"type": "always_ask"}}


async def test_a_session_with_skills_keeps_read_as_set_and_is_restored_with_it() -> None:
    """Read stays on with its own policy; a session stripped before is restored with read."""
    stripped = _tools()
    stripped[0] = {**stripped[0], "configs": [{"name": "read", **ALLOW, "enabled": False}]}
    constrained = await _constrain_capabilities(
        _root_session(tools=stripped, skills=[_SKILL]),
        ToolSafetyPolicy(enabled=True),
        allow_skills=True,
    )
    assert builtin_enabled(constrained.original.tools, SKILL_READER) is True, "restore keeps read"
    assert builtin_enabled(constrained.send.tools, SKILL_READER) is True

    # Already in the unattended shape but for read: read alone is still sent.
    gated = _root_session(tools=constrained.send.tools, skills=[_SKILL])
    stripped_send = deepcopy(constrained.send.tools)
    stripped_send[0]["configs"] = [
        {**c, "enabled": c["name"] != SKILL_READER and c["enabled"]}
        for c in stripped_send[0]["configs"]
    ]
    legacy = _root_session(tools=stripped_send, skills=[_SKILL])
    assert gated != legacy
    again = await _constrain_capabilities(legacy, ToolSafetyPolicy(enabled=True), allow_skills=True)
    assert again.changed, "a session lacking only read is updated"
    assert builtin_enabled(again.send.tools, SKILL_READER) is True

    asking = _tools()
    asking[0] = {**asking[0], "configs": [{"name": "read", **ASK}]}
    constrained = await _constrain_capabilities(
        _root_session(tools=asking, skills=[_SKILL]),
        ToolSafetyPolicy(enabled=True),
        allow_skills=True,
    )
    (read,) = [c for c in constrained.send.tools[0]["configs"] if c["name"] == SKILL_READER]
    assert read == {"name": "read", **ASK}, "an asking read keeps asking"
    # Nobody can answer it unattended: the posture refuses it like any built-in.
    posture = capability_posture(PolicyApproval(decide=AsyncMock()))
    refused = await posture.decide(
        ToolCall(tool_use_id="tu_read", server_name=None, tool_name=SKILL_READER)
    )
    assert not refused.allow


async def test_allowlist_keeps_only_named_tools_and_asks() -> None:
    session = _root_session(
        tools=[
            *_tools(),
            {
                "type": "custom",
                "name": "local",
                "description": "d",
                "input_schema": {"type": "object"},
            },
            {
                "type": "mcp_toolset",
                "mcp_server_name": "github",
                "default_config": ALLOW,
                "configs": [],
            },
        ],
        mcp_servers=[*SERVERS, {"name": "github", "type": "url", "url": "https://gh.example"}],
    )
    constrained = await _constrain_capabilities(
        session,
        ToolSafetyPolicy(enabled=True),
        tool_allowlist=frozenset({ServerTool("linear", "get_issue")}),
    )
    tools = constrained.send.tools
    assert [t["type"] for t in tools] == ["agent_toolset_20260401", "mcp_toolset"]
    assert not _builtins_runnable(tools)
    [linear] = [t for t in tools if t["type"] == "mcp_toolset"]
    assert linear["default_config"]["enabled"] is False
    assert [(c["name"], c["enabled"], c["permission_policy"]) for c in linear["configs"]] == [
        ("get_issue", True, {"type": "always_ask"})
    ]
    assert [s["name"] for s in constrained.send.mcp_servers] == ["linear"]
    assert constrained.original.tools == [t.model_dump(mode="json") for t in session.agent.tools]

    posture = capability_posture(
        PolicyApproval(decide=AsyncMock()),
        tool_allowlist=frozenset({ServerTool("linear", "get_issue")}),
    )
    refused = await posture.decide(
        ToolCall(tool_use_id="x", server_name="linear", tool_name="create_issue")
    )
    assert not refused.allow


@pytest.mark.parametrize(
    "query",
    [
        "?extra=1",
        "?daimon_session=one&daimon_session=two",
        "?daimon_session=invalid",
        "?daimon_session=00000000-0000-0000-0000-000000000001&extra=1",
        "/",
        "/../mcp",
        "/%2e/",
    ],
)
async def test_allowlist_drops_management_endpoint_aliases(query: str) -> None:
    """Ported from the watches review: a renamed Daimon endpoint never survives."""
    session = ma_session(
        agent=ma_agent(
            tools=[
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": name,
                    "configs": [],
                    "default_config": ALLOW,
                }
                for name in ("renamed", "daimon-mcp")
            ],
            mcp_servers=[
                {"name": "renamed", "type": "url", "url": "https://daimon.invalid/mcp" + query},
                {"name": "daimon-mcp", "type": "url", "url": "https://daimon.invalid/mcp"},
            ],
        )
    )
    constrained = await _constrain_capabilities(
        session,
        ToolSafetyPolicy(),
        public_url="https://daimon.invalid/mcp",
        tool_allowlist=frozenset(
            {ServerTool("renamed", "get_agent"), ServerTool("daimon-mcp", "get_agent")}
        ),
    )
    assert constrained.send.tools == []
    assert constrained.send.mcp_servers == []


def _bridged_session() -> BetaManagedAgentsSession:
    """Ported from the watches review: `linear/bridge` beside `linear`, both with get_issue.

    `linear` lists get_issue disabled; the second server enables it. Split at
    the first `/`, the allowlist key `linear/bridge/get_issue` enabled an
    absent `bridge/get_issue` config on `linear`.
    """
    off = {"enabled": False, "permission_policy": {"type": "always_ask"}}
    return _mutated(
        lambda s: s["agent"].update(
            tools=[
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": "linear",
                    "default_config": _ASKING,
                    "configs": [{"name": "get_issue", **off}],
                },
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": "linear/bridge",
                    "default_config": _ASKING,
                    "configs": [{"name": "get_issue", **_ASKING}],
                },
            ],
            mcp_servers=[
                *deepcopy(SERVERS),
                {"name": "linear/bridge", "type": "url", "url": "https://bridge.invalid/mcp"},
            ],
        )
    )


@pytest.mark.parametrize(
    "allowlist",
    [
        None,
        frozenset({ServerTool("linear/bridge", "get_issue")}),
        frozenset({ServerTool("linear", "bridge/get_issue")}),
    ],
    ids=["no_allowlist", "bridge_pair", "split_pair"],
)
async def test_a_server_name_with_a_slash_is_refused_before_mutation(
    allowlist: frozenset[ServerTool] | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    update = AsyncMock()
    monkeypatch.setattr(caps, "update_session_record", update)
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await _constrain_capabilities(
            _bridged_session(), ToolSafetyPolicy(), tool_allowlist=allowlist
        )
    update.assert_not_awaited()


@pytest.mark.parametrize("where", ["server", "toolset"])
def test_a_slash_in_either_server_name_is_refused(where: str) -> None:
    session = _mutated(
        lambda s: (
            s["agent"]["mcp_servers"][0] if where == "server" else s["agent"]["tools"][1]
        ).update(**{"name" if where == "server" else "mcp_server_name": "linear/bridge"})
    )
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        require_allowed_capabilities(session)


async def test_an_allowlist_pair_never_reaches_another_server() -> None:
    """A tool name may hold `/`; it stays that tool on that server."""
    session = _root_session()
    constrained = await _constrain_capabilities(
        session,
        ToolSafetyPolicy(),
        tool_allowlist=frozenset({ServerTool("linear", "bridge/get_issue")}),
    )
    [linear] = [t for t in constrained.send.tools if t["type"] == "mcp_toolset"]
    assert linear["mcp_server_name"] == "linear"
    assert [c["name"] for c in linear["configs"]] == ["bridge/get_issue"]
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await _constrain_capabilities(
            session,
            ToolSafetyPolicy(),
            tool_allowlist=frozenset({ServerTool("linear/bridge", "get_issue")}),
        )
    posture = capability_posture(
        PolicyApproval(decide=AsyncMock(return_value=ToolConfirmationResult(allow=True))),
        tool_allowlist=frozenset({ServerTool("linear", "bridge/get_issue")}),
    )
    aliased = await posture.decide(
        ToolCall(tool_use_id="a", server_name="linear/bridge", tool_name="get_issue")
    )
    listed = await posture.decide(
        ToolCall(tool_use_id="l", server_name="linear", tool_name="bridge/get_issue")
    )
    assert not aliased.allow
    assert listed.allow


async def test_apply_invalidates_cached_tools_before_mutating(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order: list[str] = []

    async def invalidate(_db: Any, *, ma_session_id: str) -> None:
        order.append(f"invalidate:{ma_session_id}")

    async def update(*_args: Any, **_kwargs: Any) -> None:
        order.append("update")

    class _Begin:
        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, *_exc: object) -> None:
            order.append("commit")

    factory = MagicMock()
    factory.begin = _Begin
    monkeypatch.setattr(caps, "invalidate_session_tools", invalidate)
    monkeypatch.setattr(caps, "update_session_record", update)
    await gate_session_snapshot(
        MagicMock(),
        _root_session(),
        ToolSafetyPolicy(enabled=True),
        scope=_scope(),
        public_url=None,
        session_factory=None,
        tenant_id=None,
        entry_point="watch",
    )
    assert order == ["update"]
    order.clear()
    session = _root_session()
    constrained = await _constrain_capabilities(session, ToolSafetyPolicy(enabled=True))
    await caps.apply_capabilities(
        MagicMock(), session, constrained, scope=_scope(), session_factory=factory
    )
    assert order == [f"invalidate:{session.id}", "commit", "update"]


async def test_a_restore_registered_between_invalidation_and_send_survives_a_failed_send(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The watches flow: invalidate, register the restore, then send."""
    order: list[str] = []

    async def invalidate(_db: Any, *, ma_session_id: str) -> None:
        order.append("invalidate")

    class _Begin:
        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, *_exc: object) -> None:
            order.append("commit")

    async def update(*_args: Any, **kwargs: Any) -> None:
        if kwargs["agent"]["tools"] == original.tools:
            order.append("restore")
            return
        order.append("send")
        raise RuntimeError("provider down")

    factory = MagicMock()
    factory.begin = _Begin
    monkeypatch.setattr(caps, "invalidate_session_tools", invalidate)
    monkeypatch.setattr(caps, "update_session_record", update)
    session = _root_session()
    original = caps.SessionToolConfig.of(session)
    constrained = await _constrain_capabilities(session, ToolSafetyPolicy(enabled=True))
    await caps.invalidate_cached_tools(session, constrained, session_factory=factory)
    order.append("register_restore")
    try:
        with pytest.raises(RuntimeError, match="provider down"):
            await caps.send_capabilities(MagicMock(), session, constrained, scope=_scope())
    finally:
        await restore_capabilities(MagicMock(), session, constrained.original, scope=_scope())
    assert order == ["invalidate", "commit", "register_restore", "send", "restore"]


async def test_split_apply_does_nothing_when_nothing_changes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    invalidate = AsyncMock()
    update = AsyncMock()
    monkeypatch.setattr(caps, "invalidate_session_tools", invalidate)
    monkeypatch.setattr(caps, "update_session_record", update)
    session = _root_session()
    unchanged = caps.ConstrainedSession(
        send=caps.SessionToolConfig.of(session),
        original=caps.SessionToolConfig.of(session),
        changed=False,
    )
    await caps.invalidate_cached_tools(session, unchanged, session_factory=MagicMock())
    await caps.send_capabilities(MagicMock(), session, unchanged, scope=_scope())
    invalidate.assert_not_awaited()
    update.assert_not_awaited()


async def test_restore_finishes_through_repeated_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ported from the watches turn: the original tools are back before release."""
    started = asyncio.Event()
    finish = asyncio.Event()
    restored = asyncio.Event()
    snapshot = _root_session()
    original = caps.SessionToolConfig.of(snapshot)

    async def update(*_args: Any, **kwargs: Any) -> None:
        started.set()
        await finish.wait()
        assert kwargs["agent"]["tools"] == original.tools
        restored.set()

    monkeypatch.setattr(caps, "update_session_record", update)
    task = asyncio.create_task(
        restore_capabilities(MagicMock(), snapshot, original, scope=_scope())
    )
    await started.wait()
    for _ in range(3):
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
    finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert restored.is_set()


@pytest.mark.parametrize(
    "sources",
    [{"type": "any"}, ["https://example.com"], {"allowed": [], "blocked": None}],
    ids=["any", "list", "empty_lists"],
)
@pytest.mark.parametrize("tool", ["web_fetch", "web_search"])
def test_a_url_tool_passes_with_its_echoed_sources(tool: str, sources: object) -> None:
    session = _mutated(
        lambda s: s["agent"]["tools"][0]["configs"].append(
            {"name": tool, **ALLOW, "url_sources": sources}
        )
    )
    require_allowed_capabilities(session, allow_skills=True)


class _AnySources(BaseModel):
    type: str
    allowed: list[str] | None = None
    blocked: list[str] | None = None


def test_a_later_sdk_url_sources_model_is_read_like_its_dict() -> None:
    """A model-typed echo of any URL passes; a model with a rule is still refused."""
    assert caps._url_sources(_AnySources(type="any"), "p") is None  # pyright: ignore[reportPrivateUsage]
    assert caps._url_sources(_AnySources(type="rules"), "p") is not None, "other types refused"  # pyright: ignore[reportPrivateUsage]
    split = _AnySources(type="any", allowed=["https://example.com"])
    assert caps._url_sources(split, "p") is not None, "a model with a list is not any"  # pyright: ignore[reportPrivateUsage]


def test_a_reviewed_session_with_every_known_capability_passes() -> None:
    """No false refusal: skills, resources of each kind and a custom tool are known."""
    session = _mutated(
        lambda s: (
            s["agent"]["skills"].append({"type": "custom", "skill_id": "skill_1", "version": "1"}),
            s["agent"]["tools"].append(
                {
                    "type": "custom",
                    "name": "local",
                    "description": "d",
                    "input_schema": {"type": "object", "anything": {"goes": True}},
                }
            ),
            s["resources"].extend(
                [
                    _FILE,
                    {
                        "id": "sesrsc_2",
                        "type": "github_repository",
                        "url": "https://github.com/o/r",
                        "mount_path": "/workspace/r",
                        "checkout": {"type": "branch", "name": "main"},
                        "created_at": "2026-10-01T00:00:00Z",
                        "updated_at": "2026-10-01T00:00:00Z",
                    },
                    {
                        "type": "memory_store",
                        "memory_store_id": "memstore_1",
                        "access": "read_write",
                        "description": None,
                        "instructions": None,
                        "mount_path": "/mnt/memory",
                        "name": "notes",
                    },
                ]
            ),
        )
    )
    require_allowed_capabilities(session, allow_skills=True)
    with pytest.raises(AdmissionDenied):
        require_allowed_capabilities(session, allow_skills=False)


def _daimon_and_foreign(public_url: str) -> BetaManagedAgentsSession:
    return _root_session(
        tools=[
            *_tools(),
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": ALLOW,
                "configs": [{"name": "list_agents", **ALLOW}],
            },
        ],
        mcp_servers=[*deepcopy(SERVERS), {"name": "daimon-mcp", "type": "url", "url": public_url}],
    )


@pytest.mark.parametrize("enabled", [True, False], ids=["safety_on", "safety_off"])
@pytest.mark.parametrize("entry_point", [None, *ENTRY_POINTS])
async def test_every_retained_mcp_call_pauses_for_the_decider(
    entry_point: UnattendedEntryPoint | None, enabled: bool
) -> None:
    """Trusted Daimon tools and, with safety off, foreign writes ask too.

    Nothing an MCP server offers runs on its own in an unattended session; the
    decider then answers as before (Daimon's ordinary tools and, with safety
    off, foreign calls are allowed).
    """
    public_url = "https://daimon.example/mcp"
    policy = ToolSafetyPolicy(enabled=enabled)
    snapshot = _daimon_and_foreign(public_url)
    provider, result = await _drive(snapshot, entry_point, policy=policy, public_url=public_url)

    assert result.error is None
    [agent] = provider.at_send
    toolsets = [t for t in agent["tools"] if t["type"] == "mcp_toolset"]
    assert {t["mcp_server_name"] for t in toolsets} == {"linear", "daimon-mcp"}
    for toolset in toolsets:
        assert toolset["default_config"]["permission_policy"] == {"type": "always_ask"}
        assert all(c["permission_policy"] == {"type": "always_ask"} for c in toolset["configs"]), (
            toolset
        )
    posture = unattended_posture(
        policy,
        session=snapshot,
        public_url=public_url,
        session_factory=None,
        tenant_id=None,
        entry_point=entry_point,
    )
    daimon = await posture.decide(
        ToolCall(tool_use_id="d", server_name="daimon-mcp", tool_name="list_agents")
    )
    foreign = await posture.decide(
        ToolCall(tool_use_id="f", server_name="linear", tool_name="create_issue")
    )
    assert daimon.allow
    assert foreign.allow is not enabled


@pytest.mark.parametrize("enabled", [True, False], ids=["safety_on", "safety_off"])
@pytest.mark.parametrize("entry_point", [None, *ENTRY_POINTS])
async def test_carded_tools_are_not_offered_to_an_unattended_session(
    entry_point: UnattendedEntryPoint | None, enabled: bool
) -> None:
    """No card can be shown unattended, so Daimon's carded tools are disabled, yet still asking."""
    public_url = "https://daimon.example/mcp"
    snapshot = _daimon_and_foreign(public_url)
    provider, result = await _drive(
        snapshot, entry_point, policy=ToolSafetyPolicy(enabled=enabled), public_url=public_url
    )

    assert result.error is None
    [agent] = provider.at_send
    [daimon] = [t for t in agent["tools"] if t.get("mcp_server_name") == "daimon-mcp"]
    configs = {c["name"]: c for c in daimon["configs"]}
    assert set(CARDED_TOOLS) <= set(configs), "every carded tool is named, so none is offered"
    for name in CARDED_TOOLS:
        assert configs[name]["enabled"] is False, f"{name} is not listed to the model"
        assert configs[name]["permission_policy"] == {"type": "always_ask"}, f"{name} still asks"
        assert has_confirmation_gate(agent["tools"], tool_name=name), (
            f"{name} still proves the session's gate"
        )
    assert configs["list_agents"].get("enabled", True) is True, "an ordinary tool stays listed"


@pytest.mark.parametrize("effort", ["medium", {"type": "medium"}])
def test_model_inference_settings_daimon_writes_pass(effort: object) -> None:
    """`inference_geo` and `effort`, which Daimon's driver sets and the SDK does not parse."""
    session = _mutated(
        lambda s: s["agent"]["model"].update(inference_geo="us", effort=effort, speed="fast")
    )
    require_allowed_capabilities(session)


def test_a_builtin_config_may_echo_its_own_name_as_type() -> None:
    session = _mutated(lambda s: s["agent"]["tools"][0]["configs"][0].update(type="bash"))
    require_allowed_capabilities(session)


def test_a_hidden_field_in_a_session_needing_no_update_is_still_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The no-change fast path never reaches the native update schema."""
    clean = _mutated(
        lambda s: s["agent"].update(
            tools=[
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": "linear",
                    "default_config": _ASKING,
                    "configs": [{"name": "create_issue", **_ASKING}],
                }
            ]
        )
    )
    require_allowed_capabilities(clean)
    with pytest.raises(AdmissionDenied):
        require_allowed_capabilities(_mutated(_HIDDEN_SHAPES["no_change_enabled_object"]))


_OUTCOME: dict[str, Any] = {
    "type": "outcome_evaluation",
    "outcome_id": "outc_1",
    "description": "d",
    "result": "satisfied",
    "iteration": 1,
    "explanation": None,
    "completed_at": "2026-10-01T00:00:00Z",
}


def _with_telemetry(session: dict[str, Any]) -> None:
    session["stats"] = {"active_seconds": 1.5, "duration_seconds": 3}
    session["usage"] = {
        "cache_creation": {"ephemeral_1h_input_tokens": 1, "ephemeral_5m_input_tokens": 2},
        "cache_read_input_tokens": 3,
        "input_tokens": 4,
        "output_tokens": 5,
    }
    session["outcome_evaluations"] = [dict(_OUTCOME)]


def test_reviewed_telemetry_passes() -> None:
    require_allowed_capabilities(_mutated(_with_telemetry))


@pytest.mark.parametrize(
    ("path", "value"),
    [
        ("agent.model.inference_geo", "eu"),
        ("usage.input_tokens", 1.5),
        ("budget", {"type": "future_limit"}),
        ("agent.model.effort", [_HIDDEN]),
        ("agent.model.effort", {"type": _HIDDEN}),
        ("agent.model.effort", "unbounded"),
        ("agent.model.inference_geo", _HIDDEN),
        ("agent.model.speed", ["fast", _HIDDEN]),
        ("agent.model.id", _HIDDEN),
        ("stats.active_seconds", _HIDDEN),
        ("usage.input_tokens", [_HIDDEN]),
        ("usage.cache_creation", [_HIDDEN]),
        ("usage.cache_creation.ephemeral_1h_input_tokens", _HIDDEN),
        ("outcome_evaluations.0.iteration", _HIDDEN),
        ("outcome_evaluations.0", [_HIDDEN]),
        ("budget", {}),
        ("budget", {"max_list_cost": {"amount": "1.5", "currency": "USD"}}),
        *(
            (node, value)
            for node in (
                "budget",
                "outcome_evaluations",
                "stats",
                "usage",
                "metadata",
                "agent.model",
            )
            for value in (None, "future", 1.5, [_HIDDEN], _HIDDEN)
        ),
    ],
)
def test_non_capability_values_are_opaque(path: str, value: object) -> None:
    change = _set(path, value)
    session = _mutated(lambda s: (_with_telemetry(s), change(s)))
    require_allowed_capabilities(session)


@pytest.mark.parametrize(
    "path",
    [
        "usage.server_tool_use.code_execution_requests",
        "usage.cache_creation.new_counter",
        "stats.new_counter",
        "outcome_evaluations.0.new_result",
        "metadata.new_label",
        "budget.new_ceiling",
        "agent.model.new_inference_setting",
        "agent.model.effort.new_inference_setting",
        "usage.new_counter",
    ],
)
def test_additive_non_capability_fields_are_ignored(path: str) -> None:
    def change(session: dict[str, Any]) -> None:
        _with_telemetry(session)
        session["usage"]["server_tool_use"] = {}
        session["budget"] = {"type": "limit"}
        session["agent"]["model"]["effort"] = {"type": "medium"}
        _set(path, {"future": True})(session)

    require_allowed_capabilities(_mutated(change))
    require_allowed_capabilities(_sdk_recognized_field())


@pytest.mark.parametrize(
    "field",
    [
        "new_bookkeeping",
        "sandbox",
        "tools",
        "mcp_servers",
        "credential_ids",
        "network_access",
        "callable_agents",
        "environment",
    ],
)
async def test_new_session_field_is_ignored_and_logged_once(
    field: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    logger = MagicMock()
    monkeypatch.setattr(caps, "log", logger)
    monkeypatch.setattr(caps, "_IGNORED_SESSION_FIELDS", set[str](), raising=False)
    snapshot = _mutated(_set(field, {"future": True}))
    provider, result = await _drive(snapshot, "wake")
    assert not isinstance(result, AdmissionDenied)
    assert result.error is None
    assert provider.at_send
    require_allowed_capabilities(snapshot)
    logger.info.assert_called_once_with("unattended.session_field_ignored", field=field)


@pytest.mark.parametrize(
    ("settings", "allowed"),
    [
        ({}, True),
        ({"access": None}, True),
        ({"access": "read_only"}, True),
        ({"access": "read_write"}, True),
        ({"access": "admin"}, False),
        ({"access": "execute"}, False),
        ({"access": ""}, False),
        ({"access": {"future": True}}, False),
    ],
)
def test_memory_store_access_is_reviewed(settings: dict[str, object], allowed: bool) -> None:
    resource = {"type": "memory_store", "memory_store_id": "memstore_test", **settings}
    snapshot = _mutated(lambda session: session["resources"].append(resource))
    if allowed:
        require_allowed_capabilities(snapshot)
    else:
        with pytest.raises(AdmissionDenied) as refused:
            require_allowed_capabilities(snapshot)
        assert "session.resources.0.access" in str(refused.value.detail)


@pytest.mark.parametrize(
    "path",
    [
        "agent.tools.1.new_field",
        "agent.tools.1.default_config.new_field",
        "agent.tools.1.configs.0.permission_policy.new_field",
        "agent.mcp_servers.0.new_field",
        "agent.skills.0.new_field",
        "resources.0.new_field",
    ],
)
def test_additive_capability_fields_are_refused_with_a_reason(path: str) -> None:
    def change(session: dict[str, Any]) -> None:
        session["agent"]["skills"] = [{"type": "custom", "skill_id": "skill_1", "version": "1"}]
        session["resources"] = [dict(_FILE)]
        _set(path, None)(session)

    with pytest.raises(AdmissionDenied) as refused:
        require_allowed_capabilities(_mutated(change), allow_skills=True)
    assert refused.value.detail == (
        f"unreviewed provider field session.{path}: capability behavior has not been reviewed"
    )


# --- Real provider shapes -------------------------------------------------
#
# Built from the installed SDK's own types, not hand-written dicts: every
# field the SDK declares is populated, recursively, so a new SDK field shows
# up here without anyone listing it. On top come the fields Managed Agents
# sends that the pinned SDK does not parse yet, as Preview returned them.


def _models_in(annotation: Any) -> list[type[BaseModel]]:
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return [annotation]
    return [model for arg in get_args(annotation) for model in _models_in(arg)]


# Realistic leaves where a placeholder string would not read as a real one.
_LEAVES: dict[str, object] = {
    "url": "https://linear.example/mcp",
    "name": "linear",
    "mcp_server_name": "linear",
    "mount_path": "/workspace/r",
    "amount": "2500",
    "currency": "USD",
    "version": "1",
}
_INPUT_SCHEMA = {"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}


def _sdk_value(annotation: Any, field: str) -> object:
    """A realistic value for one SDK annotation; a list holds every union member."""
    origin = get_origin(annotation)
    if origin is Annotated:
        return _sdk_value(get_args(annotation)[0], field)
    if origin is Literal:
        return get_args(annotation)[0]
    if origin is list:
        [item] = get_args(annotation)
        if len(members := _models_in(item)) > 1:
            return [_sdk_payload(member) for member in members]
        return [_sdk_value(item, field)]
    if origin is dict:
        return {"daimon_tenant": "6f1c2a3e-0d4b-4e8a-9c7f-2b5d8e1a4c90"}
    if origin in (Union, UnionType):
        options = [arg for arg in get_args(annotation) if arg is not type(None)]
        if models := _models_in(annotation):
            return _sdk_payload(models[-1])  # policies: the last is always_ask
        return _sdk_value(options[0], field)
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return _sdk_payload(annotation)
    if annotation is datetime:
        return "2026-10-20T09:07:08Z"
    if annotation is bool:
        return True
    if annotation is int:
        return 3
    if annotation is float:
        return 1.5
    if annotation is str:
        return _LEAVES.get(field, f"{field}_01")
    raise AssertionError(f"no realistic value for {field}: {annotation!r}")


def _sdk_payload(model: type[BaseModel]) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    for field, info in model.model_fields.items():
        if field == "multiagent":
            payload[field] = None  # A coordinator is refused; see its own tests.
        elif field == "input_schema":
            payload[field] = deepcopy(_INPUT_SCHEMA)
        else:
            payload[field] = _sdk_value(info.annotation, field)
    return payload


# Seen on Preview (2026-10-20) on every session and agent, and absent from the
# pinned SDK: the outage this section guards against.
_PREVIEW_SESSION_EXTRAS: dict[str, Any] = {"budget": None}
_PREVIEW_AGENT_EXTRAS: dict[str, Any] = {"execution_identity": {"type": "service_account"}}
# What a later SDK declares on the same nodes (the session budget as a limit,
# the agent model's inference settings, usage counters).
_LATER_SDK_SESSION_EXTRAS: dict[str, Any] = {
    "budget": {"type": "limit", "max_list_cost": {"amount": "2500", "currency": "USD"}},
}
_LATER_SDK_MODEL_EXTRAS: dict[str, Any] = {"inference_geo": "us", "effort": {"type": "high"}}
_LATER_SDK_USAGE_EXTRAS: dict[str, Any] = {
    "active_seconds": 2.5,
    "list_cost": {"amount": "31", "currency": "USD"},
    "server_tool_use": {"web_fetch_requests": 0, "web_search_requests": 1},
}


def _provider_payload(*, later_sdk: bool = False, skills: bool = True) -> dict[str, Any]:
    payload = _sdk_payload(BetaManagedAgentsSession)
    if not skills:
        payload["agent"]["skills"] = []
    payload.update(deepcopy(_PREVIEW_SESSION_EXTRAS))
    payload["agent"].update(deepcopy(_PREVIEW_AGENT_EXTRAS))
    if later_sdk:
        payload.update(deepcopy(_LATER_SDK_SESSION_EXTRAS))
        payload["agent"]["model"].update(deepcopy(_LATER_SDK_MODEL_EXTRAS))
        payload["usage"].update(deepcopy(_LATER_SDK_USAGE_EXTRAS))
    return payload


def _parsed(payload: dict[str, Any]) -> BetaManagedAgentsSession:
    """Parsed as the SDK parses a response: validated declared fields, extras kept."""
    BetaManagedAgentsSession.model_validate(payload)  # Every declared field is well formed.
    return cast(
        BetaManagedAgentsSession, construct_type(type_=BetaManagedAgentsSession, value=payload)
    )


def test_the_provider_payload_populates_every_declared_field() -> None:
    session = BetaManagedAgentsSession.model_validate(_provider_payload())
    assert session.model_fields_set >= set(BetaManagedAgentsSession.model_fields)
    assert {tool.type for tool in session.agent.tools} == {
        "agent_toolset_20260401",
        "mcp_toolset",
        "custom",
    }
    assert {resource.type for resource in session.resources} == {
        "file",
        "github_repository",
        "memory_store",
    }
    assert session.usage.cache_creation is not None
    assert session.model_extra == _PREVIEW_SESSION_EXTRAS
    assert session.agent.model_extra == _PREVIEW_AGENT_EXTRAS


@pytest.mark.parametrize("later_sdk", [False, True], ids=["preview", "later_sdk"])
def test_a_real_shaped_session_is_admitted(later_sdk: bool) -> None:
    """The 2026-10-20 Preview outage: `budget` and `execution_identity` were refused."""
    session = _parsed(_provider_payload(later_sdk=later_sdk))
    require_allowed_capabilities(session, allow_skills=True)
    require_allowed_capabilities(_parsed(_provider_payload(later_sdk=later_sdk, skills=False)))


@pytest.mark.parametrize("later_sdk", [False, True], ids=["preview", "later_sdk"])
@pytest.mark.parametrize("entry_point", ENTRY_POINTS)
async def test_every_unattended_entry_point_runs_a_real_shaped_session(
    entry_point: UnattendedEntryPoint, later_sdk: bool
) -> None:
    """Read back through the SDK, gated, and sent: the model call happens."""
    skills = ENTRY_POINT_POLICY[entry_point].allow_skills
    snapshot = _parsed(_provider_payload(later_sdk=later_sdk, skills=skills))
    provider, result = await _drive(snapshot, entry_point)

    assert not isinstance(result, AdmissionDenied), result.detail
    assert result.error is None
    [agent] = provider.at_send
    assert agent["execution_identity"] == {"type": "service_account"}
    assert not _builtins_runnable(agent["tools"])


@pytest.mark.parametrize(
    ("change", "detail"),
    [
        pytest.param(
            _set("agent.execution_identity", {"type": "user", "user_id": "u_1"}),
            "unreviewed provider field session.agent.execution_identity.user_id: "
            "capability behavior has not been reviewed",
            id="identity_with_a_principal",
        ),
        pytest.param(
            _set("agent.execution_identity", {"type": "user"}),
            "unreviewed provider type at session.agent.execution_identity.type: "
            "capability behavior has not been reviewed",
            id="identity_of_another_kind",
        ),
        pytest.param(
            _set("agent.execution_identity", "service_account"),
            "unreviewed value at session.agent.execution_identity",
            id="identity_as_a_string",
        ),
        pytest.param(
            _set("agent.execution_identity", {}),
            "missing provider field session.agent.execution_identity.type",
            id="identity_empty",
        ),
        *(
            pytest.param(
                _set(path, "future_type"),
                f"unreviewed provider type at session.{path}: "
                "capability behavior has not been reviewed",
                id=path,
            )
            for path in ("agent.tools.0.type", "agent.tools.1.configs.0.permission_policy.type")
        ),
        pytest.param(
            _set("agent.tools.1.configs.0.scope", "all"),
            "unreviewed provider field session.agent.tools.1.configs.0.scope: "
            "capability behavior has not been reviewed",
            id="config_field",
        ),
    ],
)
def test_the_refusal_names_the_unreviewed_path(
    change: Callable[[dict[str, Any]], object], detail: str
) -> None:
    session = _mutated(lambda s: (s.update(deepcopy(_PREVIEW_SESSION_EXTRAS)), change(s)))
    with pytest.raises(AdmissionDenied, match="backend_unsupported") as refused:
        require_allowed_capabilities(session)
    assert refused.value.reason == "backend_unsupported"
    assert refused.value.detail == detail
    assert str(refused.value) == f"backend_unsupported: {detail}"


def test_only_a_coordinator_is_refused_as_delegation() -> None:
    with pytest.raises(AdmissionDenied) as refused:
        require_allowed_capabilities(_coordinator_session(), allow_skills=True)
    assert refused.value.detail == caps.COORDINATOR_DETAIL
    with pytest.raises(AdmissionDenied) as refused:
        require_allowed_capabilities(_mutated(_set("agent.execution_identity", {"type": "user"})))
    assert "delegat" not in str(refused.value.detail)


class _Money(BaseModel):
    amount: str
    currency: str


class _BudgetLimit(BaseModel):
    """`BetaManagedAgentsBudgetLimit`, as anthropic 1.11 declares it."""

    max_list_cost: _Money
    type: Literal["limit"]


class _Identity(BaseModel):
    type: str


def _later_sdk_session(identity: str = "service_account") -> BetaManagedAgentsSession:
    """`budget` and `execution_identity` parsed as models, not kept as extras."""
    session = _root_session()
    budget = _BudgetLimit.model_validate(_LATER_SDK_SESSION_EXTRAS["budget"])
    agent = session.agent.model_copy(update={"execution_identity": _Identity(type=identity)})
    return session.model_copy(update={"budget": budget, "agent": agent})


def test_a_later_sdk_parsing_the_reviewed_fields_is_admitted() -> None:
    require_allowed_capabilities(_later_sdk_session())
    with pytest.raises(AdmissionDenied) as refused:
        require_allowed_capabilities(_later_sdk_session(identity="user"))
    assert refused.value.detail == (
        "unreviewed provider type at session.agent.execution_identity.type: "
        "capability behavior has not been reviewed"
    )


def test_builtin_tool_names_match_the_sdk_toolset() -> None:
    """Tripwire: a built-in the SDK adds stays refused until it is reviewed here."""
    from anthropic.types.beta.beta_managed_agents_agent_tool_config import (
        BetaManagedAgentsAgentToolConfig,
    )

    sdk = set(get_args(BetaManagedAgentsAgentToolConfig.model_fields["name"].annotation))
    assert sdk == caps.BUILTIN_TOOL_NAMES


@pytest.mark.parametrize("name", ["local_fn", "custom_writer", "bash2"])
async def test_an_opted_in_routine_still_refuses_a_call_that_is_not_a_builtin(name: str) -> None:
    """The second lock: with built-ins on, a custom tool's call is still refused."""
    inner = AsyncMock(return_value=caps.ToolConfirmationResult(allow=True))
    posture = caps.capability_posture(PolicyApproval(decide=inner), allow_builtins=True)

    decision = await posture.decide(
        ToolCall(tool_use_id="tu_custom", server_name=None, tool_name=name)
    )

    assert decision.allow is False
    inner.assert_not_awaited()


@pytest.mark.parametrize(
    "kind,permission,refusal",
    [
        ("builtin", "auto", "Automatic sandbox or custom tools"),
        ("custom", "auto", "Automatic sandbox or custom tools"),
        ("mcp_toolset", "auto", "cannot inspect these tools"),
        ("builtin", "ask", None),
        ("custom", "ask", None),
        (None, None, None),
    ],
)
def test_native_unattended_tools_cannot_bypass_host_inspection(
    kind: Literal["builtin", "custom", "mcp_toolset"] | None,
    permission: Literal["auto", "ask"] | None,
    refusal: str | None,
) -> None:
    from daimon.core.turn.unattended import require_native_unattended_capabilities
    from mux.contracts.ids import ModelRef
    from mux.contracts.resources import AgentSpec, ToolSpec

    spec = AgentSpec(
        name="native-worker",
        model=ModelRef(provider="openai", id="gpt-6-astra"),
        tools=()
        if kind is None
        else (ToolSpec(name="bash", kind=kind, permission=permission or "auto"),),
    )
    if refusal is not None:
        with pytest.raises(AdmissionDenied, match=refusal):
            require_native_unattended_capabilities(spec, profile_id="openai.conversation_only")
    else:
        require_native_unattended_capabilities(spec, profile_id="openai.conversation_only")
    with pytest.raises(AdmissionDenied, match="tool configuration cannot be checked"):
        require_native_unattended_capabilities(None, profile_id="openai.conversation_only")


@pytest.mark.parametrize("capability", ["mcp", "provider_options"])
def test_native_unattended_refuses_ungated_connections_and_provider_options(
    capability: str,
) -> None:
    from daimon.core.turn.unattended import require_native_unattended_capabilities
    from mux.contracts.ids import ModelRef
    from mux.contracts.resources import AgentSpec, MCPConnection

    spec = AgentSpec(
        name="native-worker",
        model=ModelRef(
            provider="openai",
            id="gpt-6-astra",
            options={"future_execution": True} if capability == "provider_options" else {},
        ),
        mcp_servers=(MCPConnection(name="remote", url="https://example.invalid/mcp"),)
        if capability == "mcp"
        else (),
    )
    with pytest.raises(AdmissionDenied, match="cannot inspect these tools"):
        require_native_unattended_capabilities(spec, profile_id="openai.conversation_only")


def test_native_hosted_bash_refuses_even_with_an_empty_agent_tool_readback():
    from daimon.core.turn.unattended import require_native_unattended_capabilities
    from mux.contracts.ids import ModelRef
    from mux.contracts.resources import AgentSpec

    spec = AgentSpec(name="hosted", model=ModelRef(provider="openai", id="gpt-6-astra"), tools=())
    with pytest.raises(AdmissionDenied, match=SHELL_UNATTENDED):
        require_native_unattended_capabilities(spec, profile_id="openai.persistent_workspace")


async def test_long_job_policy_keeps_builtins_and_removes_all_mcp():
    session = _root_session()
    policy = caps.capability_policy("long_job")
    assert policy.allow_builtins and not policy.allow_skills
    provider, result = await _drive(session, "long_job")
    assert result.error is None
    [sent] = provider.at_send
    assert sent["mcp_servers"] == []
    assert all(t.get("type") != "mcp_toolset" for t in sent["tools"])
    assert _builtins_runnable(sent["tools"])
    posture = unattended_posture(
        ToolSafetyPolicy(),
        session=session,
        public_url=None,
        session_factory=None,
        tenant_id=None,
        entry_point="long_job",
    )
    assert (
        await posture.decide(ToolCall(tool_use_id="shell", server_name=None, tool_name="bash"))
    ).allow
    assert not (
        await posture.decide(
            ToolCall(tool_use_id="read", server_name="linear", tool_name="get_issue")
        )
    ).allow


async def test_job_completion_posture_allows_only_get_long_job():
    allowlist = frozenset({ServerTool("daimon-mcp", "get_long_job")})
    posture = capability_posture(
        PolicyApproval(decide=AsyncMock(return_value=ToolConfirmationResult(allow=True))),
        tool_allowlist=allowlist,
    )
    for server, tool, expected in [
        ("daimon-mcp", "get_long_job", True),
        ("daimon-mcp", "start_long_job", False),
        ("linear", "get_issue", False),
        (None, "bash", False),
    ]:
        result = await posture.decide(
            ToolCall(tool_use_id="call", server_name=server, tool_name=tool)
        )
        assert result.allow is expected


def test_a_daimon_tool_counts_as_offered_only_when_every_entry_for_it_is_on():
    def daimon(default: bool, *configs: dict[str, Any]) -> dict[str, Any]:
        return {
            "type": "mcp_toolset",
            "mcp_server_name": "daimon-mcp",
            "default_config": {"enabled": default},
            "configs": list(configs),
        }

    on, off = {"name": "x", "enabled": True}, {"name": "x", "enabled": False}
    assert caps.daimon_offers([daimon(False, on)], "x")
    assert caps.daimon_offers([daimon(True)], "x")
    assert not caps.daimon_offers([daimon(False)], "x")
    assert not caps.daimon_offers([daimon(True, off)], "x")
    assert not caps.daimon_offers([daimon(False, on, off)], "x"), "a repeat that turns it off"
    assert not caps.daimon_offers([daimon(False, on), daimon(True, off)], "x")
    assert not caps.daimon_offers([], "x"), "no Daimon toolset offers nothing"


def test_a_step_keeps_its_own_daimon_tools_and_the_offered_ones_it_lists():
    """The one rule the session gate enables and Daimon's server lists by."""

    def listing(*names: str, own: frozenset[str] = frozenset()) -> caps.StepTools:
        keys = frozenset(ServerTool(*name.split("/", 1)) for name in names)
        return caps.StepTools(tool_allowlist=keys, own_tools=own)

    offered = caps.recorded_offers(frozenset({"a"}))
    carded = next(iter(CARDED_TOOLS))
    step = listing("daimon-mcp/a", "daimon-mcp/b", "crm/c", f"daimon-mcp/{carded}")
    assert caps.step_daimon_names(step, offered) == {"a"}, "listed, offered, not carded"
    assert caps.step_daimon_names(listing(own=frozenset({"done"})), offered) == {"done"}
    assert caps.step_daimon_names(listing("daimon-mcp/get_long_job"), offered) == {
        "get_long_job"
    }, "the long job read, wherever it is listed"
    assert caps.step_daimon_names(caps.StepTools(own_tools=frozenset({"done"})), offered) is None
    assert caps.recorded_offers(None)("anything"), "a default-on toolset offers every tool"


async def test_completion_allowlist_keeps_verified_daimon_reader_only():
    session = _root_session(
        tools=[
            *_tools(),
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": ALLOW,
                "configs": [{"name": "start_long_job", **ALLOW}],
            },
        ],
        mcp_servers=[
            *SERVERS,
            {"name": "daimon-mcp", "type": "url", "url": "https://daimon.example/mcp"},
        ],
    )
    constrained = await caps.constrain_capabilities(
        session,
        ToolSafetyPolicy(),
        public_url="https://daimon.example/mcp",
        session_factory=None,
        tenant_id=None,
        allow_builtins=False,
        allow_skills=True,
        tool_allowlist=frozenset({ServerTool("daimon-mcp", "get_long_job")}),
    )
    assert [s["name"] for s in constrained.send.mcp_servers] == ["daimon-mcp"]
    [mcp] = [t for t in constrained.send.tools if t["type"] == "mcp_toolset"]
    assert not mcp["default_config"]["enabled"]
    assert [c["name"] for c in mcp["configs"]] == ["get_long_job"]
    assert not _builtins_runnable(list(constrained.send.tools))


_STEP = StepTools(
    frozenset({"bash", "edit"}),
    frozenset({ServerTool("daimon-mcp", "read_channel")}),
    frozenset({"now"}),
)
_LOG_READER = frozenset({ServerTool("linear", "create_issue")})


_BUILTIN, _LINEAR, _DAIMON = "agent_toolset_20260401", "linear", "daimon-mcp"


@pytest.mark.parametrize("enabled", [False, True], ids=["safety-off", "safety-on"])
@pytest.mark.parametrize(
    ("limits", "left"),
    [
        # Each toolset left: whether a tool it does not name is on, and the tools it names on.
        (
            {},
            {
                _BUILTIN: (False, set[str]()),
                _LINEAR: (True, {"create_issue"}),
                _DAIMON: (False, {"read_channel", "now"}),
            },
        ),
        (
            {"allow_builtins": True},
            {
                _BUILTIN: (True, {"bash", "write"}),
                _LINEAR: (True, {"create_issue"}),
                _DAIMON: (False, {"read_channel", "now"}),
            },
        ),
        (
            {"tool_allowlist": _LOG_READER},
            {_BUILTIN: (False, set[str]()), _LINEAR: (False, {"create_issue"})},
        ),
        (
            {"step_tools": _STEP},
            {_BUILTIN: (False, {"bash", "edit"}), _DAIMON: (False, {"read_channel", "now"})},
        ),
        # The session has `edit` off: an ordinary step turns it on, a bare one does not.
        (
            {"step_tools": replace(_STEP, bare=True)},
            {_BUILTIN: (False, {"bash"}), _DAIMON: (False, {"read_channel", "now"})},
        ),
    ],
    ids=["nothing-extra", "its-built-ins", "one-tool-allowed", "a-step", "a-bare-step"],
)
async def test_a_sessions_constraint_and_an_agent_alone_keep_the_same_tools(
    limits: dict[str, Any], left: dict[str, tuple[bool, set[str]]], enabled: bool
) -> None:
    policy, own = ToolSafetyPolicy(enabled=enabled), "https://daimon.example/mcp"
    off = {"enabled": False, "permission_policy": {"type": "always_allow"}}
    offered = [{"name": name, **ALLOW} for name in ("read_channel", "now")]
    daimon = {"type": "mcp_toolset", "mcp_server_name": "daimon-mcp"}
    builtins, outside = _tools()
    builtins["configs"] = [
        {"name": name, **(off if name == "edit" else ALLOW)} for name in BUILTINS
    ]
    session = _root_session(
        tools=[builtins, outside, {**daimon, "default_config": off, "configs": offered}],
        mcp_servers=[*SERVERS, {"name": "daimon-mcp", "type": "url", "url": own}],
    )
    constrained = await constrain_capabilities(
        session, policy, public_url=own, session_factory=None, tenant_id=None, **limits
    )
    config = caps.SessionToolConfig.of(session)
    assert constrained.send == caps.unattended_tools(config, policy, public_url=own, **limits)
    assert {
        toolset.get("mcp_server_name") or toolset["type"]: (
            toolset["default_config"]["enabled"],
            {tool["name"] for tool in toolset["configs"] if tool["enabled"]},
        )
        for toolset in constrained.send.tools
    } == left


async def test_the_agents_rules_are_read_only_after_the_tools_are_filtered(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    statements: list[str] = []

    def record(_conn: Any, _cursor: Any, statement: str, *_rest: Any) -> None:
        statements.append(statement)

    async def constrain(allowed: ServerTool) -> None:
        await constrain_capabilities(
            _root_session(),
            ToolSafetyPolicy(enabled=True, agent_rules=True),
            public_url=None,
            session_factory=db_session_factory,
            tenant_id=uuid.uuid4(),
            tool_allowlist=frozenset({allowed}),
        )

    def rule_reads() -> int:
        return sum("FROM agent_tool_rules" in statement for statement in statements)

    connection = db_session_factory.kw["bind"].sync_connection
    event.listen(connection, "before_cursor_execute", record)
    try:
        with pytest.raises(AdmissionDenied, match="backend_unsupported"):
            await constrain(ServerTool("linear/bridge", "get_issue"))
        assert rule_reads() == 0
        await constrain(ServerTool("linear", "create_issue"))
        assert rule_reads() == 1
    finally:
        event.remove(connection, "before_cursor_execute", record)


@pytest.mark.parametrize("enabled", [False, True], ids=["rules-off", "rules-on"])
@pytest.mark.parametrize("row", TOOL_ROWS.values(), ids=list(TOOL_ROWS))
async def test_a_private_jobs_tools_are_decided_once_with_and_without_a_session(
    row: ToolRow, enabled: bool
) -> None:
    """A session's stand as its constraint leaves them. A run whose provider makes no session
    first is named the same ones from its agent alone."""
    policy, own = ToolSafetyPolicy(enabled=enabled), "https://daimon.example/mcp"
    server = {"name": "daimon-mcp", "type": "url", "url": own}
    agent = ma_agent(
        id="agent_one", tools=[*_tools(), row.tools], mcp_servers=[*SERVERS, server], skills=[]
    )
    off = frozenset(key for key, value in row.features.items() if value == "off")
    place = SessionToolset(
        daimon_tools=not row.isolated, connections=row.isolated, off_capabilities=off
    )
    made = session_tools(
        agent, frozenset(), tool_safety=policy, public_url=own, toolset=place, has_skills=False
    )
    session = _root_session(
        tools=[tool.model_dump(mode="json", exclude_none=True) for tool in made],
        mcp_servers=[*SERVERS, server],
    )
    step = private_tools(builtins=False)
    constrained = await constrain_capabilities(
        session, policy, public_url=own, session_factory=None, tenant_id=None, step_tools=step,
        reads_windows=True,
    )  # fmt: skip
    config = caps.SessionToolConfig.of(session)
    assert constrained.send == caps.unattended_tools(
        config, policy, public_url=own, step_tools=step, reads_windows=True
    )
    sent = {
        tool["name"]
        for toolset in constrained.send.tools
        if toolset["type"] == "mcp_toolset"
        for tool in toolset["configs"]
        if tool["enabled"]
    }
    denied = {row.denied} if row.denied else set[str]()
    assert sent == row.used | denied
    run = private_tool_names(
        agent, policy, public_url=own, toolset=place, loads_skills=True, saved=None
    )
    assert run == row.named | denied
