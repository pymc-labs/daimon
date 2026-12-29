"""The session toolset reaches every session path: MA tools and servers, the drift hash,
self-hosted turn tools, and the agent tier written through the agent's own config."""

from __future__ import annotations

import uuid
from dataclasses import replace
from typing import Any

import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.capability_tools import CAPABILITY_KEYS, CAPABILITY_TOOLS, ISOLATED_AGENT_TOOLS
from daimon.core.channel_changes import Expected
from daimon.core.config import (
    AnthropicSettings,
    ComputeProfile,
    ComputeSettings,
    DatabaseSettings,
    DiscordSettings,
    Settings,
)
from daimon.core.errors import StaleChannelValue
from daimon.core.features import tool_gate
from daimon.core.features.model_input import (
    DEFAULT_TOOLSET,
    SessionToolset,
    agent_builtins,
    agent_toolset,
    builtin_enabled,
    with_builtin,
)
from daimon.core.features.registry import DEFAULT, FEATURES, Tier
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.service import (
    FeatureActor,
    change_feature,
    read_features,
)
from daimon.core.features.snapshot import (
    CACHE,
    SERVER_SETUP,
    FeaturePlace,
    FeatureSnapshot,
    place_feature,
    resolve_one,
)
from daimon.core.features.tool_gate import SESSION_KEPT_TOOLS, gated_tools
from daimon.core.features.toolset import place_session, place_toolset
from daimon.core.repo_memory_tools import REPO_MEMORY_TOOLS
from daimon.core.session_snapshot import (
    desired_snapshot,
    hash_tools,
    needs_chat_session,
    session_mcp_servers,
    session_tools,
)
from daimon.core.stores.agent_daimon_tools import enabled_daimon_tools
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import place_values, set_feature_value
from daimon.core.tool_safety import OPEN_TOOL_SAFETY, RENAMED_DAIMON_TOOLS, ToolSafetyPolicy
from daimon.core.turn.selfhosted_tools import build_turn_tools
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

SETTINGS = Settings.model_validate(
    {
        "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
        "anthropic": AnthropicSettings(api_key=SecretStr("test")),
        "discord": DiscordSettings(bot_token=SecretStr("test")),
    }
)
PUBLIC = "https://daimon.example/mcp"
#: Cloud computers set up, so their Off comes from the default and not from a missing setup.
_COMPUTE_READY = ComputeSettings(
    enabled=True,
    deployment_id="test-deployment",
    cloud_run_project="test-project",
    cloud_run_service_account="session@test-project.iam.gserviceaccount.com",
    session_auth_key=SecretStr("session-secret-test-only"),
    profiles={
        "mmm": ComputeProfile(image="registry.example/mmm@sha256:abc", regions=["us-central1"])
    },
)


def _agent(*, isolated: bool = False) -> BetaManagedAgentsAgent:
    allow = {"enabled": True, "permission_policy": {"type": "always_allow"}}
    tools: list[Any] = [
        {
            "type": "agent_toolset_20260401",
            "default_config": allow,
            "configs": [{"name": "bash", **allow}],
        },
        {
            "type": "mcp_toolset",
            "mcp_server_name": "daimon-mcp",
            "default_config": allow,
            "configs": [],
        },
    ]
    return ma_agent(
        id="agent_tools",
        tools=tools,
        mcp_servers=[{"name": "daimon-mcp", "type": "url", "url": PUBLIC}],
        metadata={"daimon_isolated": "true"} if isolated else None,
    )


def _dicts(tools: Any) -> list[Any]:
    return [tool.model_dump(mode="json") for tool in tools]


#: The capabilities Off until a server admin turns them on, which a web place offers.
_STAGED = ("github_user_access", "spaces")
"""The staged switches: Off, Report only, On."""
_OFF_BY_DEFAULT = ("compute", "long_jobs", "artifacts", *_STAGED)


def _snapshot(*, plain: bool = False, platform: str = "web", **values: str) -> FeatureSnapshot:
    """A place with nothing set but the default-Off capabilities turned On, so the
    baseline hides nothing; `plain` leaves them at their default (Off)."""
    place = FeaturePlace(uuid.uuid4(), platform, agent_id="agent_tools", backend="anthropic")
    features = {key: resolve_one(spec, None, place, []) for key, spec in FEATURES.items()}
    if not plain:
        for key in _OFF_BY_DEFAULT:
            features[key] = ResolvedFeature(key, "on", "workspace")
    for key, value in values.items():
        name = key.replace("__", ".")
        features[name] = features[name].__class__(name, value, "channel")
    return FeatureSnapshot(place, 1, features)


def test_daimon_tools_off_drops_the_server_and_its_toolset() -> None:
    """Off leaves `daimon-mcp` out of both arrays, as a hidden server is."""
    agent, off = _agent(), SessionToolset(daimon_tools=False)
    tools = session_tools(
        agent, frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=PUBLIC, toolset=off
    )
    servers = session_mcp_servers(
        agent, frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=PUBLIC, toolset=off
    )
    assert all(t.get("mcp_server_name") != "daimon-mcp" for t in _dicts(tools)), "toolset dropped"
    assert [s.name for s in servers] == [], "the Daimon server is dropped"


def test_a_place_override_rewrites_the_builtin_config() -> None:
    """A channel turning bash off reaches the session's toolset config."""
    agent = _agent()
    toolset = agent_toolset(_snapshot(tool__bash="off"), agent)
    assert toolset == SessionToolset(builtins={"bash": False}), "the channel decides bash"
    tools = session_tools(
        agent, frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=PUBLIC, toolset=toolset
    )
    assert builtin_enabled(_dicts(tools), "bash") is False, "bash is off in the session"  # type: ignore[arg-type]
    grep_off = SessionToolset(builtins={"grep": False})
    tools = session_tools(
        agent, frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=PUBLIC, toolset=grep_off
    )
    assert builtin_enabled(_dicts(tools), "grep") is False, "an unlisted tool gains a config"  # type: ignore[arg-type]


def test_turning_off_a_tool_the_agent_lacks_adds_nothing() -> None:
    """An agent with no toolset keeps none when a place turns a builtin off."""
    assert SessionToolset(builtins={"bash": False}).apply_builtins([]) == [], "nothing added"


def test_isolated_agents_never_get_daimon_tools() -> None:
    """Isolation is fixed: Daimon tools stay off whatever the places say."""
    assert not agent_toolset(_snapshot(), _agent(isolated=True)).daimon_tools, "isolated: none"
    assert agent_toolset(None, _agent(isolated=True)) == DEFAULT_TOOLSET, "hand-built: default"


CONNECTED = {"connections": "on", "agent_connections": "on"}


def _daimon_reach(agent: BetaManagedAgentsAgent, toolset: SessionToolset) -> tuple[int, set[str]]:
    """How many Daimon servers a session has, and the tools of theirs it can call by name."""
    given: Any = {"tool_safety": OPEN_TOOL_SAFETY, "public_url": PUBLIC, "toolset": toolset}
    servers = session_mcp_servers(agent, frozenset(), **given)
    sets = [
        tool
        for tool in _dicts(session_tools(agent, frozenset(), **given))
        if tool.get("mcp_server_name") == "daimon-mcp"
    ]
    names: set[str] = set()
    for tool in sets:
        assert tool["default_config"]["enabled"] is False, "nothing but what is named"
        names |= {config["name"] for config in tool["configs"] if config["enabled"]}
    return sum(server.name == "daimon-mcp" for server in servers), names


@pytest.mark.parametrize("own", ["server and toolset", "nothing"])
def test_an_isolated_agent_gets_the_connection_tools_where_connections_are_open(own: str) -> None:
    """Whether or not its own setup holds Daimon's server: servers no longer sit on an agent."""
    agent = _agent(isolated=True)
    if own == "nothing":
        agent = agent.model_copy(update={"tools": agent.tools[:1], "mcp_servers": []})
    open_ = agent_toolset(_snapshot(**CONNECTED), agent)
    assert _daimon_reach(agent, open_) == (1, ISOLATED_AGENT_TOOLS)
    assert needs_chat_session(agent, uses_receiver_session_credentials=False, toolset=open_), (
        "so it gets a credential of its own"
    )
    assert agent_toolset(_snapshot(), agent) == open_, "a web chat has them with nothing set"
    for closed in (
        {"platform": "cli"},
        CONNECTED | {"connections": "off"},
        CONNECTED | {"agent_connections": "off"},
    ):
        assert _daimon_reach(agent, agent_toolset(_snapshot(**closed), agent)) == (0, set()), closed


def test_what_an_isolated_agent_asks_first_waits_for_the_press_on_claude() -> None:
    """Tool safety wins over the allowed tools its session starts from, so Claude pauses on
    these two for the card and on nothing else it can call."""
    agent = _agent(isolated=True)
    tools = session_tools(
        agent, frozenset(), tool_safety=ToolSafetyPolicy(enabled=True), public_url=PUBLIC,
        toolset=agent_toolset(_snapshot(**CONNECTED), agent),
    )  # fmt: skip
    [toolset] = [t for t in _dicts(tools) if t.get("mcp_server_name") == "daimon-mcp"]
    asks = {
        config["name"]: config["permission_policy"]["type"]
        for config in toolset["configs"]
        if config["enabled"]
    }
    first = {"make_change", "use_my_connections"}
    assert {name for name, policy in asks.items() if policy == "always_ask"} == first
    assert asks.keys() == ISOLATED_AGENT_TOOLS


def test_a_tool_an_isolated_agent_has_turned_off_stays_off() -> None:
    agent = _agent(isolated=True)
    off = {"name": "make_change", "enabled": False, "permission_policy": {"type": "always_allow"}}
    agent = agent.model_validate(
        agent.model_dump()
        | {"tools": [agent.tools[0].model_dump(), agent.tools[1].model_dump() | {"configs": [off]}]}
    )
    toolset = agent_toolset(_snapshot(**CONNECTED), agent)
    assert _daimon_reach(agent, toolset) == (1, ISOLATED_AGENT_TOOLS - {"make_change"})


def test_a_named_list_with_call_tool_gets_the_connection_asks_only_where_connections_are_open() -> (
    None
):
    agent = _agent()
    allow = {"type": "always_allow"}
    listed = {
        "default_config": {"enabled": False, "permission_policy": allow},
        "configs": [{"name": "call_tool", "enabled": True, "permission_policy": allow}],
    }
    agent = agent.model_validate(
        agent.model_dump() | {"tools": [agent.tools[1].model_dump() | listed]}
    )
    for connections, asks in (("on", {"make_change", "use_my_connections"}), ("off", set[str]())):
        tools = session_tools(
            agent, frozenset(), tool_safety=ToolSafetyPolicy(enabled=True), public_url=PUBLIC,
            toolset=agent_toolset(_snapshot(connections=connections), agent),
        )  # fmt: skip
        assert enabled_daimon_tools(_dicts(tools)) == {"call_tool"} | asks, connections


def test_the_drift_hash_follows_the_toolset() -> None:
    """A changed toolset reads as drift, so the session is updated in place next turn."""

    def snapshot(toolset: SessionToolset) -> Any:
        return desired_snapshot(
            _agent(),
            hidden_mcp_server_names=frozenset(),
            environment_id="env",
            env_sha256=None,
            repo_url=None,
            repo_branch=None,
            memory_store_id=None,
            vault_id=None,
            tool_safety=OPEN_TOOL_SAFETY,
            public_url=PUBLIC,
            toolset=toolset,
        )

    before, after = snapshot(DEFAULT_TOOLSET), snapshot(SessionToolset(builtins={"bash": False}))
    assert before.tools_sha256 != after.tools_sha256, "tools drift with the toolset"
    assert before.system_sha256 == after.system_sha256, "the system is untouched"
    off = snapshot(SessionToolset(daimon_tools=False))
    assert before.mcp_servers_sha256 != off.mcp_servers_sha256, "servers drift with Daimon tools"


def test_repo_memory_off_turns_its_tools_off() -> None:
    """A place turning repository memory off turns its four tools off on `daimon-mcp`."""
    agent = _agent()
    toolset = agent_toolset(_snapshot(repo_memory="off"), agent)
    assert toolset.hidden_daimon_tools == REPO_MEMORY_TOOLS, "the place hides the memory tools"
    tools = session_tools(
        agent, frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=PUBLIC, toolset=toolset
    )
    daimon = next(t for t in _dicts(tools) if t.get("mcp_server_name") == "daimon-mcp")
    off = {c["name"] for c in daimon["configs"] if c.get("enabled") is False}
    assert off == REPO_MEMORY_TOOLS, "each memory tool is turned off in the session"


def test_agent_env_file_off_leaves_the_keys_file_out() -> None:
    assert agent_toolset(_snapshot(), _agent()).env_file
    toolset = agent_toolset(_snapshot(agent_env_file="off"), _agent())
    assert not toolset.env_file and toolset.changes


def test_repo_memory_locked_off_at_the_deployment_hides_nothing() -> None:
    """A locked Off registers no memory tools, so the session's tools are unchanged."""
    base = _snapshot()
    locked = ResolvedFeature("repo_memory", "off", "deployment", True)
    toolset = agent_toolset(
        FeatureSnapshot(base.place, 1, {**base.features, "repo_memory": locked}), _agent()
    )
    assert toolset == replace(DEFAULT_TOOLSET, memory_on=False), "nothing to hide"
    assert toolset.legacy_memory_servers(("old",)) == (), "legacy readers stay while memory is off"
    assert DEFAULT_TOOLSET.legacy_memory_servers(("old",)) == ("old",), "and step aside when on"


def test_repo_memory_without_its_setup_hides_nothing() -> None:
    """Without the setup the server registers no memory tools, so the session's tools, and so
    its tool hash, stay as they were, whatever tier turned the feature Off."""
    base = _snapshot()
    for tier in ("default", "workspace", "agent"):
        gap = ResolvedFeature("repo_memory", "off", tier, unavailable="requires")  # pyright: ignore[reportArgumentType]
        toolset = agent_toolset(
            FeatureSnapshot(base.place, 1, {**base.features, "repo_memory": gap}), _agent()
        )
        assert not toolset.hidden_daimon_tools, f"nothing is hidden for a {tier} Off without setup"


def test_repo_memory_unlocked_off_at_the_deployment_hides_its_tools() -> None:
    """An unlocked Off leaves the tools registered, so the session must not be offered them."""
    base = _snapshot()
    off = ResolvedFeature("repo_memory", "off", "deployment")
    toolset = agent_toolset(
        FeatureSnapshot(base.place, 1, {**base.features, "repo_memory": off}), _agent()
    )
    assert toolset.hidden_daimon_tools == REPO_MEMORY_TOOLS, "the memory tools are turned off"


def test_capabilities_change_nothing_at_their_defaults() -> None:
    """No tier set: every capability's tools stay offered, set up or not, except the ones
    that are Off by default."""
    assert agent_toolset(_snapshot(), _agent()) == DEFAULT_TOOLSET, "byte-identical by default"
    assert all(FEATURES[key].default == "off" for key in _OFF_BY_DEFAULT)
    plain = agent_toolset(_snapshot(plain=True), _agent())
    assert plain.hidden_daimon_tools == gated_tools(_OFF_BY_DEFAULT), "they are Off"
    assert FEATURES["self_knowledge"].default == "on", "Knows Daimon is On by default"


@pytest.mark.parametrize("key", CAPABILITY_KEYS)
def test_a_capability_off_turns_exactly_its_tools_off(key: str) -> None:
    agent = _agent()
    toolset = agent_toolset(_snapshot(**{key: "off"}), agent)
    assert toolset.hidden_daimon_tools == CAPABILITY_TOOLS[key] - SESSION_KEPT_TOOLS
    tools = session_tools(
        agent, frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=PUBLIC, toolset=toolset
    )
    daimon = next(t for t in _dicts(tools) if t.get("mcp_server_name") == "daimon-mcp")
    assert {c["name"] for c in daimon["configs"] if c.get("enabled") is False} == (
        CAPABILITY_TOOLS[key] - SESSION_KEPT_TOOLS
    ), "each tool is off in the session"


def test_a_blocked_agent_loses_every_connection_tool() -> None:
    """Claim 10: `agent_connections` takes the same tools as `connections`, whatever they are."""
    tools = CAPABILITY_TOOLS["connections"]
    blocked = agent_toolset(_snapshot(agent_connections="off"), _agent())
    assert tools and blocked.hidden_daimon_tools == tools
    for value in ("on", "ask"):
        allowed = agent_toolset(_snapshot(agent_connections=value), _agent())
        assert not tools & allowed.hidden_daimon_tools, f"{value} keeps them"


def test_compute_off_keeps_the_stop_tools_and_long_jobs_off_hides_its_own() -> None:
    """A deliberate difference: a running sandbox session stays stoppable from chat with
    compute Off, while the long job tools all go with their feature."""
    assert {"compute_stop_session", "compute_list_sessions"} == SESSION_KEPT_TOOLS, "the allow-list"
    assert CAPABILITY_TOOLS["compute"] > SESSION_KEPT_TOOLS, "kept tools belong to compute"
    assert not SESSION_KEPT_TOOLS & CAPABILITY_TOOLS["long_jobs"], "long jobs keep none"
    compute = agent_toolset(_snapshot(compute="off"), _agent())
    assert not SESSION_KEPT_TOOLS & compute.hidden_daimon_tools, "stop tools stay offered"
    assert "compute_launch_session" in compute.hidden_daimon_tools, "the rest still goes"
    jobs = agent_toolset(_snapshot(long_jobs="off"), _agent())
    assert jobs.hidden_daimon_tools == CAPABILITY_TOOLS["long_jobs"], "all long job tools go"


def test_a_capability_off_at_the_deployment_hides_its_tools_too() -> None:
    """The server registers these tools whatever the operator chose, so Off must hide them."""
    base = _snapshot()
    features = {**base.features, "lead_intake": ResolvedFeature("lead_intake", "off", "deployment")}
    toolset = agent_toolset(FeatureSnapshot(base.place, 1, features), _agent())
    assert toolset.hidden_daimon_tools == CAPABILITY_TOOLS["lead_intake"]


def test_a_staged_switch_offers_its_tools_only_at_on(monkeypatch: pytest.MonkeyPatch) -> None:
    """Off and Report only hide a staged switch's tools from the session; only On offers them.
    Later tools join through their switch's own module, so the rule is checked with one added."""
    staged = tuple(key for key in CAPABILITY_KEYS if "shadow" in FEATURES[key].values)
    assert staged == _STAGED, "every staged switch is a capability with Report only"
    for key in staged:
        assert FEATURES[key].default == "off", f"{key} is Off until a server admin turns it on"
        monkeypatch.setitem(tool_gate._TOOLS, key, frozenset({f"{key}_tool"}))  # pyright: ignore[reportPrivateUsage]
    for value, hidden in (("off", True), ("shadow", True), ("on", False)):
        for key in staged:
            toolset = agent_toolset(_snapshot(**{key: value}), _agent())
            assert (f"{key}_tool" in toolset.hidden_daimon_tools) is hidden, (key, value)
    plain = agent_toolset(_snapshot(plain=True), _agent())
    assert {f"{key}_tool" for key in staged} <= plain.hidden_daimon_tools, "hidden by default"


def test_a_capability_without_setup_is_unavailable_with_a_reason() -> None:
    place = FeaturePlace(uuid.uuid4(), "web")
    off = resolve_one(FEATURES["notebooks"], SETTINGS, place, [])
    assert (off.on, off.unavailable) == (False, "requires"), "no notebook host set up"
    on = resolve_one(FEATURES["lead_intake"], SETTINGS, place, [])
    assert on.on, "lead intake needs no setup"
    ready = SETTINGS.model_copy(
        update={
            "notebook": SETTINGS.notebook.model_copy(
                update={"host_url": "http://nb:8001", "admin_secret": SecretStr("s" * 32)}
            )
        }
    )
    assert resolve_one(FEATURES["notebooks"], ready, place, []).on


@pytest.mark.parametrize("server_setup", [True, False])
def test_capabilities_without_setup_hide_their_tools_only_where_the_setup_is_judged(
    server_setup: bool,
) -> None:
    """The MCP server judges `SERVER_SETUP` and hides exactly those tools; a session's toolset
    elsewhere leaves it to that server, so only a capability Off by default leaves."""
    place = FeaturePlace(uuid.uuid4(), "web", agent_id="agent_tools", backend="anthropic")
    features = {
        key: resolve_one(spec, SETTINGS, place, [], server_setup=server_setup)
        for key, spec in FEATURES.items()
    }
    toolset = agent_toolset(FeatureSnapshot(place, 1, features), _agent())
    unset = {"notebooks", "report_publish", "artifacts", "media", "microsoft_365", "compute"}
    expected = (unset if server_setup else set()) | set(_OFF_BY_DEFAULT)
    assert toolset.off_capabilities == expected, "setup missing where judged, or Off by default"
    for key in ("watches", "github", "routines", "lead_intake"):
        assert features[key].on, f"{key} has no setup condition its tools share"


async def test_a_worker_without_the_mcp_servers_setup_keeps_its_tools_in_the_session(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Only the MCP server carries the notebook and report host settings: the worker's session
    keeps their tools for the MCP server to judge, a session that server starts itself (agent
    chat) judges its own settings, and an Off still hides them."""
    tenant = await make_tenant(db_session)
    # Cloud computers and artifacts are Off until turned on, as here.
    for key in ("compute", "artifacts"):
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key=key,
            value="on",
            set_by=None,
            surface="web",
        )
    await db_session.commit()
    CACHE.clear()
    place = FeaturePlace(tenant.id, "web", agent_id="agent_tools")
    toolset = await place_toolset(db_session_factory, SETTINGS, place, _agent())
    server_set_up = {k for k, spec in FEATURES.items() if set(spec.requires) & SERVER_SETUP}
    assert not toolset.off_capabilities & server_set_up, "the worker judged the server's setup"
    kept = CAPABILITY_TOOLS["notebooks"] | CAPABILITY_TOOLS["report_publish"]
    assert not kept & toolset.hidden_daimon_tools, "notebook or report tools left the session"
    own, _ = await place_session(db_session_factory, SETTINGS, place, _agent(), server_setup=True)
    assert kept <= own.hidden_daimon_tools, "the MCP server's own session kept unset tools"
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="notebooks",
        value="off",
        set_by=None,
        surface="web",
    )
    await db_session.commit()
    CACHE.clear()
    toolset = await place_toolset(db_session_factory, SETTINGS, place, _agent())
    assert "notebooks" in toolset.off_capabilities, "a workspace Off still hides the tools"


@pytest.mark.parametrize("tier", ["workspace", "agent"])
@pytest.mark.parametrize("key", _OFF_BY_DEFAULT)
def test_default_off_tools_return_when_a_workspace_or_agent_turns_them_on(
    key: str, tier: Tier
) -> None:
    place = FeaturePlace(uuid.uuid4(), "web", agent_id="agent_tools", backend="anthropic")
    ready = SETTINGS.model_copy(update={"compute": _COMPUTE_READY})
    features = {key: resolve_one(spec, ready, place, []) for key, spec in FEATURES.items()}
    assert not features[key].on and features[key].tier == "default", "Off with nothing set"
    features[key] = ResolvedFeature(key, "on", tier)
    toolset = agent_toolset(FeatureSnapshot(place, 1, features), _agent())
    assert key not in toolset.off_capabilities
    assert not CAPABILITY_TOOLS[key] & toolset.hidden_daimon_tools


def test_support_escalation_needs_the_platforms_own_channel() -> None:
    support = SETTINGS.support.model_copy(
        update={"slack_escalation_channel_id": "C123", "credits_per_user": 5}
    )
    ready = SETTINGS.model_copy(update={"support": support})
    tenant = uuid.uuid4()
    slack = resolve_one(FEATURES["support_escalation"], ready, FeaturePlace(tenant, "slack"), [])
    teams = resolve_one(FEATURES["support_escalation"], ready, FeaturePlace(tenant, "teams"), [])
    assert slack.on, "Slack has its channel"
    assert (teams.on, teams.unavailable) == (False, "requires"), "Teams has none"


async def test_support_escalation_when_off_at_an_agent_or_channel_then_off_only_there(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Ask a person is set where a support plan applies; a workspace lock binds them all."""
    support = SETTINGS.support.model_copy(
        update={"slack_escalation_channel_id": "C123", "credits_per_user": 5}
    )
    ready = SETTINGS.model_copy(update={"support": support})
    tenant = await make_tenant(db_session)
    off = (FeatureTarget("agent", agent_id="a1"), FeatureTarget("channel", channel_id="C1"))
    for target in off:
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=target,
            key="support_escalation",
            value="off",
            set_by=None,
            surface="web",
        )
    await db_session.commit()
    CACHE.clear()

    async def on(channel: str, agent: str) -> bool:
        place = FeaturePlace(tenant.id, "slack", channel_id=channel, agent_id=agent)
        return (await place_feature(db_session_factory, ready, place, "support_escalation")).on

    assert not await on("C1", "a2"), "off in its channel"
    assert not await on("C2", "a1"), "off for its agent"
    assert await on("C2", "a2"), "on everywhere else"
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("channel", channel_id="C2"),
        key="support_escalation",
        value="on",
        set_by=None,
        surface="web",
    )
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="support_escalation",
        value="off",
        locked=True,
        set_by=None,
        surface="web",
    )
    await db_session.commit()
    CACHE.clear()
    assert not await on("C2", "a2"), "a workspace lock beats the channel's On"


def test_the_old_enabled_variables_are_the_deployment_tier() -> None:
    place = FeaturePlace(uuid.uuid4(), "web")
    untouched = resolve_one(FEATURES["watches"], SETTINGS, place, [])
    assert untouched.tier == "default", "an unset variable decides nothing"
    for enabled in (False, True):
        set_to = SETTINGS.model_copy(update={"watches": type(SETTINGS.watches)(enabled=enabled)})
        got = resolve_one(FEATURES["watches"], set_to, place, [])
        assert (got.on, got.tier) == (enabled, "deployment"), "the variable is the deployment tier"


def test_selfhosted_turn_tools_leave_out_the_daimon_server() -> None:
    """Self-hosted turns get no Daimon server while Daimon tools are off."""
    common: dict[str, Any] = {
        "daimon_mcp_url": "https://daimon.example/mcp",
        "tenant_id": uuid.uuid4(),
        "platform": "web",
        "channel_id": "c1",
        "agent_names": ("a",),
        "skill_bundles": {},
    }
    assert [s.name for s in build_turn_tools(**common).mcp_servers] == ["daimon-mcp"], "default"
    assert build_turn_tools(**common, daimon_tools=False).mcp_servers == (), "off: no server"


async def test_agent_tier_tool_writes_the_agent_config_not_a_row(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """`change_feature` routes a `tool.*` agent tier to the agent's own config."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    written: list[tuple[str, bool | None]] = []

    async def write(tool: str, enabled: bool | None) -> bool | None:
        written.append((tool, enabled))
        return True

    async def admin(_: object) -> bool:
        return True

    actor = FeatureActor(tenant.id, None, "web", None, admin, write_builtin=write)
    place = FeaturePlace(tenant.id, "web", agent_id="agent_tools")
    change = await change_feature(
        db_session_factory, SETTINGS, actor, key="tool.bash", tier="agent", value="off", place=place
    )
    assert written == [("bash", False)], "the agent's own config is written"
    assert change.before.value == "on", "before is what the agent had"
    async with db_session_factory() as session:
        rows = await place_values(
            session, tenant_id=tenant.id, agent_id="agent_tools", channel_id=None, thread_key=None
        )
    assert rows == [], "no second copy is stored"
    await change_feature(
        db_session_factory,
        SETTINGS,
        actor,
        key="tool.bash",
        tier="agent",
        value=DEFAULT,
        place=place,
    )
    assert written[-1] == ("bash", None), "Default drops the agent's own entry"
    with pytest.raises(Exception, match="edited"):
        await change_feature(
            db_session_factory,
            SETTINGS,
            FeatureActor(tenant.id, None, "web", None, admin),
            key="tool.bash",
            tier="agent",
            value="off",
            place=place,
        )


async def test_tool_agent_tier_is_read_from_the_agent_and_checks_expected(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """`read_features` shows the agent's own tool config; a stale `expected` writes nothing."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    place = FeaturePlace(tenant.id, "web", agent_id="agent_tools")
    (view,) = await read_features(
        db_session_factory, SETTINGS, place, keys=("tool.bash",), agent_builtins={"bash": False}
    )
    agent_tier = view.own("agent")
    assert agent_tier is not None and agent_tier.value == "off", "agent tier from its config"
    assert (view.resolved.value, view.resolved.tier) == ("off", "agent")
    written: list[tuple[str, bool | None]] = []

    async def write(tool: str, enabled: bool | None) -> bool | None:
        written.append((tool, enabled))
        return False

    async def read() -> dict[str, bool | None]:
        return {"bash": False}

    async def admin(_: object) -> bool:
        return True

    actor = FeatureActor(
        tenant.id, None, "web", None, admin, write_builtin=write, read_builtins=read
    )
    with pytest.raises(StaleChannelValue):
        await change_feature(
            db_session_factory,
            SETTINGS,
            actor,
            key="tool.bash",
            tier="agent",
            value="on",
            place=place,
            expected=Expected("on"),
        )
    assert written == [], "a stale read changes nothing"
    await change_feature(
        db_session_factory,
        SETTINGS,
        actor,
        key="tool.bash",
        tier="agent",
        value="on",
        place=place,
        expected=Expected("off"),
    )
    assert written == [("bash", True)], "a current read writes"


def test_the_agent_tier_of_a_builtin_is_only_what_the_agent_lists() -> None:
    """A listed tool is the agent's; an unlisted one is Default, or Off in a closed toolset."""
    toolset = "agent_toolset_20260401"
    listed: list[Any] = [
        {"type": toolset, "default_config": {"enabled": True}, "configs": [{"name": "bash"}]}
    ]
    got = agent_builtins(listed)
    assert (got["bash"], got["grep"]) == (True, None), "listed: its value; unlisted: Default"
    closed: list[Any] = [{"type": toolset, "default_config": {"enabled": False}, "configs": []}]
    assert agent_builtins(closed)["grep"] is False, "a closed toolset leaves it Off"
    dropped = with_builtin(listed, "bash", None)
    assert agent_builtins(dropped)["bash"] is None, "Default removes the entry"


async def test_a_workspace_value_reaches_tools_the_agent_left_unset(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Workspace Off applies to an unlisted tool; the agent's entry beats it unless locked."""
    tenant = await make_tenant(db_session)
    for tool in ("bash", "grep"):
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key=f"tool.{tool}",
            value="off",
            set_by=None,
            surface="web",
        )
    await db_session.commit()
    CACHE.clear()
    place = FeaturePlace(tenant.id, "web", agent_id="agent_tools")
    toolset = await place_toolset(db_session_factory, SETTINGS, place, _agent())
    assert toolset.builtins == {"grep": False}, "bash is listed by the agent, grep is not"
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="tool.bash",
        value="off",
        locked=True,
        set_by=None,
        surface="web",
    )
    await db_session.commit()
    CACHE.clear()
    toolset = await place_toolset(db_session_factory, SETTINGS, place, _agent())
    assert toolset.builtins == {"bash": False, "grep": False}, "a lock beats the agent's entry"


def _renamed_agent(configs: list[dict[str, Any]], *, default_on: bool) -> BetaManagedAgentsAgent:
    return ma_agent(
        id="agent_tools",
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": {
                    "enabled": default_on,
                    "permission_policy": {"type": "always_allow"},
                },
                "configs": configs,
            },
            {
                "type": "mcp_toolset",
                "mcp_server_name": "internal",
                "default_config": {"enabled": True, "permission_policy": {"type": "always_ask"}},
                "configs": [
                    {
                        "name": "fly_run_bash",
                        "enabled": True,
                        "permission_policy": {"type": "always_ask"},
                    }
                ],
            },
        ],
        mcp_servers=[
            {"name": "daimon-mcp", "type": "url", "url": PUBLIC},
            {"name": "internal", "type": "url", "url": "https://old.example/mcp"},
        ],
    )


def test_an_agent_that_names_a_renamed_tool_keeps_it_in_every_session() -> None:
    """An agent's own tool list is kept by the provider, so no migration reaches it.

    The session builder is the one definition a new session, the drift check and the
    in-place update share: a session that began before the rename is updated on its
    next turn, because its tools no longer hash the same.
    """
    assert set(RENAMED_DAIMON_TOOLS.values()) == CAPABILITY_TOOLS["compute"], "every tool moved"
    assert not set(RENAMED_DAIMON_TOOLS) & set().union(*CAPABILITY_TOOLS.values())
    allow, ask = {"type": "always_allow"}, {"type": "always_ask"}
    agent = _renamed_agent(
        [
            {"name": "fly_run_bash", "enabled": True, "permission_policy": ask},
            {"name": "fly_read_file", "enabled": True, "permission_policy": allow},
            # The author already wrote the new name: it wins over the old entry.
            {"name": "fly_list_files", "enabled": True, "permission_policy": allow},
            {"name": "compute_list_files", "enabled": False, "permission_policy": allow},
            {"name": "search_tools", "enabled": True, "permission_policy": allow},
        ],
        default_on=False,
    )
    tools = session_tools(agent, frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=PUBLIC)
    daimon, relayed = _dicts(tools)
    assert {c["name"]: (c["enabled"], c["permission_policy"]) for c in daimon["configs"]} == {
        "compute_run_bash": (True, ask),
        "compute_read_file": (True, allow),
        "compute_list_files": (False, allow),
        "search_tools": (True, allow),
    }
    assert enabled_daimon_tools(_dicts(tools)) == {
        "compute_run_bash",
        "compute_read_file",
        "search_tools",
    }
    # Another server's tool of the same name is not Daimon's to rename.
    assert [c["name"] for c in relayed["configs"]] == ["fly_run_bash"]
    assert hash_tools(tools) != hash_tools(agent.tools), "an earlier session reads as drifted"
    # An agent that names no renamed tool gets back the very tools it had.
    plain = _agent()
    assert session_tools(
        plain, frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=PUBLIC
    ) == list(plain.tools)
