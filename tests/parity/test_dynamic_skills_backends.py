"""Executable record: which backends load Dynamic skills, and why each other runs them as On.

A backend loads when its conversation records its loadable skills where the loader reads them
(`caller_loadable_skills`: a Claude session's `loadable_skills`, a Gemini or OpenAI binding's
`loader_refs`) and its model can call the loader. Every other backend resolves Dynamic as On
(`registry.loads_skills_on`, `fallback="backend"`), so its own attach path never sees Dynamic
and no skill is left out. On a loading backend a conversation with no loader (`REACH`)
attaches the skills as On, and off Claude goes without the platform's and capabilities'.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsCustomSkill
from daimon.core.agent_skill_files import MAX_EDIT_BYTES
from daimon.core.config import McpSettings
from daimon.core.features.model_input import SessionToolset, builtins_of
from daimon.core.features.registry import (
    BACKEND_NAMES,
    DYNAMIC,
    DYNAMIC_KEYS,
    FEATURES,
    loads_skills_on,
)
from daimon.core.features.session_identity import SessionIdentity
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot, resolve_one
from daimon.core.skill_loading import loader_reaches, session_identity
from daimon.core.stores.domain import FeatureValueRow
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn.admission import Admission
from daimon.testing.ma_models import ma_agent
from mux.profiles import PROFILES
from pydantic import HttpUrl, SecretStr

_ACCOUNT, _TOOLSET = uuid.uuid4(), SessionToolset()
_MCP = McpSettings(public_url=HttpUrl("https://daimon.example"), jwt_secret=SecretStr("s"))
_SERVER = {"type": "url", "name": DAIMON_SERVER_NAME, "url": "https://daimon.example"}
_CHANNEL = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_x", version="1")
_PLATFORM = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_p", version="1")

LOADS: frozenset[str] = frozenset({"anthropic", "gemini", "openai"})
"""Backends whose conversations record loadable skills and reach the loader, for every skill
feature: platform, agent and channel skills, and each capability's skill."""
NO_LOADER: Mapping[str, str] = {
    "selfhosted": (
        "its conversation is a provider binding with no recorded loadable skills, and its "
        "chat credential's tool list leaves the loader out (it is found by tool search only); "
        "it builds skills each turn from the place's value, so Off leaves the channel's out "
        "(`test_selfhosted_host`, `retained_skills_off`)"
    ),
}
"""Backends where Dynamic runs as On, and why (`registry.loads_skills_on`)."""
REACH: Mapping[str, str] = {
    "a workflow step": "its step decides each call by its own tool list (`step_refusal`)",
    "a shared thread": "its conversation carries no caller's credential (`loader_reaches`)",
    "an agent with Daimon tools picked or ruled": "the loader may be off its list",
    "an operator's deployment pinned to the agent": (
        "it must attach exactly the skills its native agent holds (`SourceCapabilities.skills`, "
        "`GeminiPlan.skill_ids`, `OpenAIDeployment` exact skills), so none can be left off "
        "or added: it goes without the platform's and capabilities' skills"
    ),
    "a channel's pin or own deployment": (
        "it runs the row's fixed agent with no Daimon tools under a caller's credential "
        "(`load_gemini_deployment` refuses source capabilities off an agent's own choice; "
        "an OpenAI fixed deployment's credential needs them), and carries the channel's skills "
        "alone, as it always has"
    ),
}
"""Conversations on a loading backend that cannot call the loader, so attach as On."""


def _backends() -> set[str]:
    """Every backend a feature resolves under: the named ones and each profile's provider."""
    return {*BACKEND_NAMES, *(profile.provider for profile in PROFILES.values())}


def _found(key: str, backend: str, value: str) -> FeatureSnapshot:
    """`key` set to `value` for the workspace, resolved on `backend`."""
    place = FeaturePlace(uuid.uuid4(), "discord", "c1", agent_id="a", backend=backend)
    return FeatureSnapshot(
        place, 1, {key: resolve_one(FEATURES[key], None, place, [_row(place, key, value)])}
    )


def _row(place: FeaturePlace, key: str, value: str) -> FeatureValueRow:
    """`key` set to `value` for `place`'s workspace."""
    return FeatureValueRow(
        tenant_id=place.tenant_id,
        tier="workspace",
        agent_id="",
        channel_id="",
        thread_key="",
        key=key,
        value=value,
        locked=False,
        set_by=None,
        surface="web",
        set_at=datetime.now(UTC),
        revision=1,
    )


def _resolved(key: str, backend: str, value: str) -> tuple[str, str | None]:
    found = _found(key, backend, value).get(key)
    return found.value, found.fallback


def test_every_backend_loads_dynamic_skills_or_is_recorded_with_why() -> None:
    """Every backend, through the resolver: a loading one keeps Dynamic; the rest run it as
    On and say why (`fallback`), so a new backend must be added here, one way or the other."""
    assert _backends() == LOADS | set(NO_LOADER), "every backend is recorded"
    assert not LOADS & set(NO_LOADER), "one way or the other"
    assert all(why for why in (*NO_LOADER.values(), *REACH.values())), "each with its reason"
    for backend in _backends():
        loads = backend in LOADS
        assert loads_skills_on(backend) == loads, backend
        for key in DYNAMIC_KEYS:
            got = _resolved(key, backend, DYNAMIC)
            on, fallback = _resolved(key, backend, "on")
            assert fallback is None, f"{key} on {backend}: On is no fallback"
            # A backend that fixes the value, or keeps the feature off, overrides any choice.
            fixed = on != "on" or backend in FEATURES[key].backend_fixed
            reason = None if fixed else "backend"
            want = (DYNAMIC, None) if loads else (on, reason)
            assert got == want, f"{key} on {backend}: {got}"


def test_each_skill_is_attached_or_loadable_on_every_backend() -> None:
    """Every channel-skills value on every backend, through the resolver and
    `session_identity`: a loading backend leaves the skill to the loader, another attaches
    it as On, and Off neither; never neither where On attaches it, never both."""
    agent = ma_agent(id="a", mcp_servers=[_SERVER])
    for backend in _backends():
        for value in ("on", DYNAMIC, "off"):
            admission = cast(
                Admission,
                SimpleNamespace(
                    identity=SessionIdentity.of(_found("channel_skills", backend, value)),
                    shared_owner=None,
                    account_id=_ACCOUNT,
                    agent=agent,
                    toolset=_TOOLSET,
                    daimon_rule_tools=frozenset[str](),
                ),
            )
            identity = session_identity(admission, _MCP)
            attached = identity.extra_skills((_CHANNEL,), frozenset())
            loadable = identity.loadable_skills((), (_CHANNEL,), frozenset())
            loads = value == DYNAMIC and backend in LOADS
            want = ((), ()) if value == "off" else ((), (_CHANNEL,)) if loads else ((_CHANNEL,), ())
            assert (attached, loadable) == want, f"{value} on {backend}"


def test_the_read_tool_gates_channel_skills_off_gemini_and_openai() -> None:
    """`channel_skills` depends on `tool.read` only where read opens a skill's files
    (`depends_on_at`), on Claude and self-hosted: on Gemini and OpenAI an agent with read
    off still attaches its channel's skills, as before Dynamic; an explicit Off leaves them
    out everywhere."""

    def toolset(read: bool) -> dict[str, Any]:
        allow = {"enabled": True, "permission_policy": {"type": "always_allow"}}
        return {
            "type": "agent_toolset_20260401",
            "default_config": allow,
            "configs": [{"name": "read", **allow, "enabled": read}],
        }

    for backend in ("anthropic", "gemini", "openai", "selfhosted"):
        place = FeaturePlace(uuid.uuid4(), "discord", "c1", agent_id="a", backend=backend)
        for tools, value in (
            ([], None),
            ([toolset(True)], None),
            ([toolset(False)], None),
            ([toolset(True)], "off"),
        ):
            builtins = builtins_of(ma_agent(id="a", tools=cast(Any, tools)))
            read = resolve_one(FEATURES["tool.read"], None, place, [], agent_builtins=builtins)
            rows = [] if value is None else [_row(place, "channel_skills", value)]
            spec = FEATURES["channel_skills"]
            found = resolve_one(spec, None, place, rows, {"tool.read": read})
            identity = SessionIdentity.of(FeatureSnapshot(place, 1, {"channel_skills": found}))
            read_off = tools == [toolset(False)] and backend in ("anthropic", "selfhosted")
            want = () if value == "off" or read_off else (_CHANNEL,)
            got = identity.extra_skills((_CHANNEL,), frozenset())
            assert got == want, (backend, tools, value)


def test_a_session_without_the_loader_attaches_dynamic_skills_as_on() -> None:
    """Each thing that keeps the loader out makes the session attach its skills as On."""
    agent = ma_agent(id="a", mcp_servers=[_SERVER])

    def reaches(
        found: BetaManagedAgentsAgent = agent,
        settings: McpSettings | None = _MCP,
        account: uuid.UUID | None = _ACCOUNT,
        toolset: SessionToolset = _TOOLSET,
        rules: frozenset[str] = frozenset(),
    ) -> bool:
        return loader_reaches(
            found, settings, account_id=account, toolset=toolset, rule_tools=rules
        )

    assert reaches(), "a chat session with Daimon's tools loads"
    without = {
        "no MCP server": reaches(settings=None),
        "a shared thread": reaches(account=None),
        "an isolated agent": reaches(toolset=SessionToolset(daimon_tools=False)),
        "no Daimon server": reaches(found=ma_agent(id="a")),
        "a rule on a Daimon tool": reaches(rules=frozenset({"load_skill"})),
    }
    assert not any(without.values()), without
    values = {key: DYNAMIC for key in DYNAMIC_KEYS if key.endswith("_skills")}
    # `skill_guide`: a guide skill (`GUIDE_SKILLS`) on the agent's own list, Dynamic here.
    identity = SessionIdentity(values, dynamic_skills=frozenset({"skill_x", "skill_guide"}))
    own = ma_agent(
        id="a",
        skills=[
            {"type": "custom", "skill_id": "skill_own", "version": "1"},
            {"type": "custom", "skill_id": "skill_guide", "version": "1"},
        ],
    )
    assert identity.own_skills(own.skills) is None, "no loader: the agent's own attach, guide too"
    assert identity.extra_skills((_CHANNEL,), frozenset()) == (_CHANNEL,), "the channel's too"
    assert not identity.loadable_skills(own.skills, (_CHANNEL,), frozenset()), "none loadable"
    served = replace(identity, loads_skills=True)
    assert len(served.loadable_skills(own.skills, (_CHANNEL,), frozenset())) == 3, "vs a loader"


@pytest.mark.parametrize(
    ("backend", "profile"),
    [("gemini", "gemini.inline_reuse"), ("openai", "openai.persistent_workspace")],
)
def test_a_template_copy_alone_reaches_the_loader_on_gemini_and_openai(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, backend: str, profile: str
) -> None:
    """`session_channel_skills`, the one split every provider path reads: an agent's own
    template copy leaves Dynamic skills to the loader and its own skills Off out; a row pinned
    to the agent, a channel's own deployment and a workflow step attach Dynamic as On
    (`REACH`), and a deployment that is not the agent's template keeps its own skills On.
    The platform's skills ride the template copy alone, and never join a kept conversation
    made before they reached it."""
    from daimon.core.lead_intake_execution import WorkflowExecution, current_intake_execution
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.provider_keys import DEFAULT_KEY_ENV
    from daimon.core.turn.runtime_defaults import capture_template_rows
    from daimon.core.turn.session_skills import session_channel_skills
    from mux.contracts.config import ConfigRevision
    from mux.contracts.ids import ChannelRef
    from mux.profiles import backend_selection

    monkeypatch.setenv(DEFAULT_KEY_ENV[cast(Any, backend)], "key")
    monkeypatch.delenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", raising=False)
    tenant = uuid.uuid4()
    channel = ChannelRef(tenant_id=str(tenant), platform="discord", channel_id="c1")
    revision = ConfigRevision.create(channel, 1, backend_selection(cast(Any, backend)))
    assert revision.profile == profile, "the backend's own selection"
    own = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_own", version="1")

    def split(
        origin: str,
        key: str = "channel_skills",
        value: str = DYNAMIC,
        skill: BetaManagedAgentsCustomSkill = _CHANNEL,
        recorded: SessionIdentity | None = None,
        reuse: bool = True,
        left: tuple[BetaManagedAgentsCustomSkill, ...] = (),
    ) -> tuple[object, ...]:
        """Attached, loadable, the agent's own; with `left`, what it is told it left out."""
        admission = SimpleNamespace(
            identity=SessionIdentity.of(_found(key, backend, value)),
            recorded_identity=recorded,
            shared_owner=None,
            account_id=_ACCOUNT,
            agent=ma_agent(id="a", mcp_servers=[_SERVER], skills=[own.model_dump()]),
            toolset=_TOOLSET,
            daimon_rule_tools=frozenset[str](),
            backend_revision=revision,
            backend_revision_origin=origin,
            channel_skills=(skill,),
            skills_left_out=left,
            platform_skill_ids=frozenset({_PLATFORM.skill_id}),
        )

        def at(environment: str | None) -> tuple[object, ...]:
            request = SimpleNamespace(
                admission=admission,
                deps=SimpleNamespace(mcp=_MCP, openai_project=None),
                scope=SimpleNamespace(tenant_id=str(tenant), account_id=str(_ACCOUNT)),
                tenant_id=tenant,
                openai_environment_id=environment,
                reuse_existing=reuse,
                transfer=None,
            )
            found = session_channel_skills(cast(Any, request))
            if left:
                return found.left_out
            return found.attached, found.loadable, found.identity.own_skills(admission.agent.skills)

        # A capture runs before the tenant's OpenAI environment is known; its turn knows it.
        assert at(None) == at("env_1"), "the capture and its turn split alike"
        return at("env_1")

    def agents(origin: str) -> tuple[object, ...]:
        """The agent's own skills at Dynamic, then Off."""
        return split(origin, "agent_skills", DYNAMIC), split(origin, "agent_skills", "off")

    def platform(origin: str, **kwargs: Any) -> tuple[object, ...]:
        """A platform skill at On, Dynamic, then Off."""
        values = ("on", DYNAMIC, "off")
        return tuple(split(origin, "platform_skills", v, _PLATFORM, **kwargs) for v in values)

    none: tuple[object, ...] = ((), (), None)
    alone = (none, none, none)

    on: tuple[object, ...] = ((_CHANNEL,), (), None)
    out: tuple[object, ...] = ((_CHANNEL,), (), [])
    assert split("agent") == ((), (_CHANNEL,), None), "a template copy loads"
    assert agents("agent") == (((_CHANNEL,), (own,), []), out), "and leaves the agent's"
    placed = (((_PLATFORM,), (), None), ((), (_PLATFORM,), None), none)
    assert platform("agent") == placed, "and carries the platform's"
    old = SessionIdentity(carries_platform=False)
    assert platform("agent", recorded=old) == alone, "a conversation made before: kept as is"
    assert platform("agent", recorded=old, reuse=False) == placed, "its successor carries them"
    assert platform("channel") == alone, "a channel's own deployment: without them"
    past = (_PLATFORM, _CHANNEL)
    assert split("agent", left=past) == past, "told what it left out"
    assert split("channel", left=past) == (_CHANNEL,), "never a skill it goes without anyway"
    assert split("agent", recorded=old, left=past) == (_CHANNEL,), "nor a kept one made before"
    assert split("channel") == on, "a channel's own deployment: On"
    assert agents("channel") == (on, on), "the agent's own skills run as On there"
    rows = capture_template_rows(str(tenant), openai_project=None)
    bare = [{k: v for k, v in r.items() if k != "template_capabilities"} for r in rows]
    (tmp_path / "runtime.json").write_text(json.dumps(bare))
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(tmp_path / "runtime.json"))
    assert split("agent") == on, "a template without Daimon's tools: On"
    assert platform("agent") == alone, "without the platform's"
    assert agents("agent") == (on, on), "the agent's own skills too"
    drop = {"template_capabilities", "root_materialization"}
    source = {
        "source_agent_id": str(derive_agent_uuid(tenant_id=tenant, ma_agent_id="a")),
        "source_agent_version": ma_agent(id="a").version,
    }
    pinned = [{**{k: v for k, v in r.items() if k not in drop}, **source} for r in rows]
    (tmp_path / "runtime.json").write_text(json.dumps(pinned))
    assert split("agent") == on, "a row pinned to the agent holds exact skills: On"
    assert platform("agent") == alone, "without the platform's"
    assert agents("agent") == (on, on), "the agent's own skills too"
    monkeypatch.delenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE")
    step = current_intake_execution.set(WorkflowExecution(uuid.uuid4(), uuid.uuid4()))
    try:
        assert split("agent") == on, "a workflow step: On"
        assert agents("agent") == (on, out), "its template copy still leaves Off out"
        assert platform("agent")[1] == ((_PLATFORM,), (), None), "the platform's Dynamic: On"
    finally:
        current_intake_execution.reset(step)


def test_only_a_shell_that_reaches_daimon_gets_the_download_command(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`fetches_skill_files`: OpenAI's persistent workspace and Gemini's code execution, both
    shells, in a sandbox Daimon set up whose egress reaches the app host; never an operator's
    own OpenAI environment or an unknown sandbox."""
    from daimon.core.turn import runtime_manifest
    from daimon.core.turn.session_skills import fetches_skill_files
    from mux.contracts.resources import NetworkPolicy

    kept: dict[str, Any] = {}

    def represented(*_a: object) -> SimpleNamespace:
        return SimpleNamespace(**kept)

    monkeypatch.setattr(runtime_manifest, "represented_source", represented)
    request = SimpleNamespace(
        deps=SimpleNamespace(mcp=_MCP), source=object(), target_spec=None, openai_environment_id=""
    )

    def fetches(profile: str, network: NetworkPolicy | None, *, carried: bool = True) -> bool:
        environment = SimpleNamespace(network=network) if carried else None
        kept.update(provider_execution=True, environment=environment)
        return fetches_skill_files(cast(Any, request), PROFILES[profile])

    def limited(host: str) -> NetworkPolicy:
        return NetworkPolicy(mode="limited", allowed_hosts=(host,))

    for profile in ("openai.persistent_workspace", "gemini.inline_reuse"):
        request.openai_environment_id = "env_daimon"
        assert fetches(profile, None), f"{profile}: open egress"
        assert fetches(profile, limited("daimon.example")), profile
        assert not fetches(profile, limited("pypi.org")), f"{profile}: elsewhere"
        assert not fetches(profile, NetworkPolicy(mode="none")), f"{profile}: no egress"
        assert not fetches(profile, None, carried=False), f"{profile}: egress unknown"
        request.openai_environment_id = None
    assert not fetches("openai.persistent_workspace", None), "an operator's own environment"
    assert fetches("gemini.inline_reuse", None), "Gemini's sandbox is always Daimon's"


def test_the_docs_state_what_the_loader_can_load() -> None:
    docs = (Path(__file__).parents[2] / "docs/how-daimon-works.md").read_text()
    assert f"{MAX_EDIT_BYTES:,} bytes" in docs, "the docs state the loader's size limit"
