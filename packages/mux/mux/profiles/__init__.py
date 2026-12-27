"""The declared provider profiles and a lookup by id.

Support levels are what the provider documents today. Anything without
evidence is left undeclared, which reads as `unknown` and is refused at
admission; the conformance suite is what moves a capability out of
`unknown`.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass

from mux.contracts.config import (
    DEFAULT_BACKEND,
    DEFAULT_PROFILES,
    BackendConfig,
    ResolvedBackend,
    ThreadMode,
    resolve_default,
)
from mux.contracts.errors import InvalidConfig
from mux.contracts.ids import Provider
from mux.contracts.profile import SUPPORTED, AccountingMode, Profile
from mux.contracts.resources import AgentSpec, EnvironmentSpec, NetworkPolicy, ToolSpec
from mux.profiles.anthropic import MANAGED_AGENTS
from mux.profiles.gemini import INLINE_REUSE, OPT_IN_MODELS, RETIRED_MODELS
from mux.profiles.openai import (
    ASTRA_6_2_MODEL,
    ASTRA_6_3_MODEL,
    ASTRA_MODEL,
    CONVERSATION_ONLY,
    LUNA_MODEL,
    MAX_ALLOWED_HOSTS,
    PERSISTENT_WORKSPACE,
    SOL_MODEL,
)
from mux.profiles.selfhosted import LOOP

PROFILES: Mapping[str, Profile] = {
    p.profile_id: p
    for p in (MANAGED_AGENTS, PERSISTENT_WORKSPACE, CONVERSATION_ONLY, INLINE_REUSE, LOOP)
}

DAIMON_RECORD_PROVIDERS: tuple[Provider, ...] = (
    PERSISTENT_WORKSPACE.provider,
    INLINE_REUSE.provider,
)
"""Providers whose agent definitions Daimon stores and serves itself, not the provider."""


def chat_output_file_limit_for(provider: Provider) -> int | None:
    """The provider's per-reply attachment limit, when it has one."""
    return 10 if provider == INLINE_REUSE.provider else None


PROVIDER_LABELS: Mapping[Provider, str] = {
    "anthropic": "Anthropic",
    "openai": "OpenAI",
    "gemini": "Google",
    "selfhosted": "Self-hosted",
}
"""Each provider's name as a person reads it, in the order they are offered."""


def get_profile(profile_id: str) -> Profile:
    try:
        return PROFILES[profile_id]
    except KeyError:
        raise InvalidConfig(f"unknown profile {profile_id!r}") from None


def emits_legacy_events_for(provider: Provider) -> bool:
    """Read rendering policy for an event or resource without a profile id.

    All registered profiles for its provider must agree, so a missing or
    ambiguous declaration cannot silently select another rendering path.
    """
    declarations = {
        profile.emits_legacy_events for profile in PROFILES.values() if profile.provider == provider
    }
    if len(declarations) != 1:
        raise InvalidConfig("events require an unambiguous declared profile rendering policy")
    return declarations.pop()


# This transport profile is available only to callers that name it explicitly.
_EXPLICIT_CATALOG_PROFILES = {CONVERSATION_ONLY.profile_id}


def neutral_catalog_profile_for(provider: str, *, profile_id: str | None = None) -> Profile | None:
    """Select catalog support, requiring opt-in for explicitly named extra profiles.

    Provider-only callers keep their existing unambiguous resource profile;
    a host with a selected profile must retain that exact profile instead.
    """
    matches = tuple(
        profile
        for profile in PROFILES.values()
        if profile.provider == provider
        and (
            profile.profile_id == profile_id
            if profile_id is not None
            else profile.profile_id not in _EXPLICIT_CATALOG_PROFILES
        )
        and profile.support_for("neutral_catalog") in SUPPORTED
    )
    if len(matches) > 1:
        raise InvalidConfig("provider has ambiguous neutral catalog profiles")
    return matches[0] if matches else None


def represented_execution_tools(
    profile: Profile, tools: tuple[ToolSpec, ...]
) -> tuple[ToolSpec, ...]:
    """Map supported filesystem capabilities through the profile's execution tool.

    MCP remains a separate capability. Unknown tools and permission prompts
    cannot acquire an execution mapping by resembling a known tool name. Web tools
    map alone when the source has none of the filesystem tools. The self-hosted loop
    runs the filesystem tools by their own names and permissions; its search follows
    the harness's tariff, so a web tool maps to nothing there.
    """
    names = {"bash", "read", "edit", "grep", "glob", "write"}
    if profile.profile_id == LOOP.profile_id:
        if any(t.kind != "builtin" or t.name not in names | {"web_search"} for t in tools):
            raise InvalidConfig("source execution tools are not representable")
        return tuple(tool for tool in tools if tool.name in names)
    if profile.profile_id not in (INLINE_REUSE.profile_id, PERSISTENT_WORKSPACE.profile_id):
        raise InvalidConfig("profile has no source execution mapping")
    web_tools = (
        {"web_fetch": "url_context", "web_search": "google_search"}
        if profile.profile_id == INLINE_REUSE.profile_id
        else {"web_search": "web_search"}
    )
    actual = {tool.name for tool in tools}
    runs = names.issubset(actual)
    if (
        not tools
        or len(tools) != len(actual)
        or not (runs or actual.isdisjoint(names))
        or not actual.issubset(names | web_tools.keys())
        or any(tool.kind != "builtin" or tool.permission != "auto" for tool in tools)
    ):
        raise InvalidConfig("source execution tools are not representable")
    return (
        *((ToolSpec(name=profile.execution_tool, kind="builtin"),) if runs else ()),
        *(
            ToolSpec(name=target, kind="builtin")
            for source, target in web_tools.items()
            if source in actual
        ),
    )


PACKAGE_MANAGERS = ("system", "python", "npm")
"""Package lists both OpenAI templates and Gemini environments install."""


def network_effect(policy: NetworkPolicy | None) -> NetworkPolicy:
    """The egress a policy allows: none set is open, and limited to no hosts is none."""
    if policy is None:
        return NetworkPolicy()
    if policy.mode == "limited" and not policy.allowed_hosts:
        return NetworkPolicy(mode="none")
    return policy


def carried_environment(profile: Profile, spec: EnvironmentSpec) -> EnvironmentSpec:
    """The part of a source environment the profile's template sandbox recreates.

    Workspace files are provider-bound and never carry. OpenAI restricts egress to
    1 to MAX_ALLOWED_HOSTS hosts. Gemini installs packages over the network at the
    first tool call, so they carry only while egress is open. The self-hosted loop
    runs in the team's harness as it is set up: nothing carries.
    """
    if profile.profile_id not in (INLINE_REUSE.profile_id, PERSISTENT_WORKSPACE.profile_id):
        if profile.profile_id == LOOP.profile_id:
            return EnvironmentSpec(name=spec.name)
        raise InvalidConfig("profile has no source execution mapping")
    if spec.execution != "hosted" or spec.native_config is not None:
        return EnvironmentSpec(name=spec.name)
    network = network_effect(spec.network)
    packages = {k: v for k, v in (spec.packages or {}).items() if v and k in PACKAGE_MANAGERS}
    if profile.profile_id == INLINE_REUSE.profile_id and network.mode != "unrestricted":
        packages = {}
    too_many = len(network.allowed_hosts) > MAX_ALLOWED_HOSTS
    return EnvironmentSpec(
        name=spec.name,
        network=None
        if too_many and profile.profile_id == PERSISTENT_WORKSPACE.profile_id
        else network,
        packages=packages or None,
    )


def native_agent_tools(profile: Profile, spec: AgentSpec) -> tuple[ToolSpec, ...]:
    """Compare native readback while retaining the authored tool intent."""
    if profile.tool_readback == "authored":
        return tuple(spec.tools or ())
    return tuple(
        ToolSpec(
            name=tool.name,
            kind=tool.kind,
            description=(tool.description or None) if tool.kind == "custom" else None,
            input_schema=dict(tool.input_schema or {}) if tool.kind == "custom" else None,
            permission=tool.permission,
        )
        for tool in spec.tools or ()
        if tool.kind != "mcp_toolset"
        and not (tool.kind == "builtin" and tool.name == profile.execution_tool)
    )


def accounting_mode_for(provider: Provider) -> AccountingMode:
    """Read declared accounting policy for a DTO without a profile reference.

    All profiles of that provider must agree. An ambiguous declaration cannot
    choose an arbitrary default and silently change the observation's billing.
    No runtime/provider table, database read or SDK discovery is involved.
    """
    modes = {
        profile.accounting_mode for profile in PROFILES.values() if profile.provider == provider
    }
    if len(modes) != 1:
        raise InvalidConfig("usage requires an unambiguous declared profile accounting mode")
    return modes.pop()


def meters_cache_writes_for(provider: Provider) -> bool:
    """Whether the provider's usage meter counts cache writes, read like
    `accounting_mode_for`: all its profiles must agree; a provider with no profile
    declares nothing and is taken as metered."""
    declared = {
        profile.meters_cache_writes for profile in PROFILES.values() if profile.provider == provider
    }
    if len(declared) > 1:
        raise InvalidConfig("usage requires an unambiguous declared cache-write meter")
    return declared.pop() if declared else True


__all__ = [
    "CLI_PROVIDERS",
    "CONTROL_PLANE_HOSTS",
    "DAIMON_RECORD_PROVIDERS",
    "CONVERSATION_ONLY",
    "PROVIDER_ALIASES",
    "INLINE_REUSE",
    "MANAGED_AGENTS",
    "LOOP",
    "PERSISTENT_WORKSPACE",
    "PACKAGE_MANAGERS",
    "PROFILES",
    "PROVIDER_LABELS",
    "backend_profile",
    "chat_output_file_limit_for",
    "carried_environment",
    "get_profile",
    "meters_cache_writes_for",
    "emits_legacy_events_for",
    "fixed_default_model",
    "native_agent_tools",
    "network_effect",
    "neutral_catalog_profile_for",
    "accounting_mode_for",
    "open_models",
    "valid_model_id",
]


@dataclass(frozen=True)
class BackendSelection:
    config: BackendConfig
    thread_modes: tuple[ThreadMode, ...]
    allowed_models: tuple[str, ...] | None = None
    # Allowed models admitted only while the host holds a current dated tariff.
    tariff_gated_models: tuple[str, ...] = ()
    # No model of its own: any well-formed id runs; the host decides which are offered.
    open_models: bool = False


#: Control-plane hosts a provider's self-hosted environment worker dials; selfhosted brings its own.
CONTROL_PLANE_HOSTS: Mapping[Provider, frozenset[str]] = {
    "anthropic": frozenset({"api.anthropic.com"}),
    "openai": frozenset({"api.openai.com", "codex-cloud-environments.chatgpt.com"}),
    "gemini": frozenset({"generativelanguage.googleapis.com"}),
    "selfhosted": frozenset(),
}
#: The provider each model CLI (a CLI eval arm's backend) calls.
CLI_PROVIDERS: Mapping[str, Provider] = {"claude_code": "anthropic", "codex_cli": "openai"}
#: Everyday names for a provider beyond its id, display name and model family.
PROVIDER_ALIASES: Mapping[str, Provider] = {"chatgpt": "openai", "google": "gemini"}

_BACKEND_SELECTIONS: Mapping[Provider, BackendSelection] = {
    "anthropic": BackendSelection(BackendConfig(), ("per_caller", "shared")),
    "openai": BackendSelection(
        BackendConfig(backend="openai", profile="openai.persistent_workspace", model=LUNA_MODEL),
        ("per_caller", "shared"),
        allowed_models=(ASTRA_MODEL, ASTRA_6_2_MODEL, ASTRA_6_3_MODEL, SOL_MODEL),
    ),
    "selfhosted": BackendSelection(
        BackendConfig(backend="selfhosted", profile="selfhosted.loop"),
        ("per_caller", "shared"),
        open_models=True,
    ),
    "gemini": BackendSelection(
        BackendConfig(backend="gemini", profile="gemini.inline_reuse", model="gemini-3.8-flash"),
        ("per_caller", "shared"),
        allowed_models=OPT_IN_MODELS,
        tariff_gated_models=OPT_IN_MODELS,
    ),
}
_MODEL_ID = re.compile(r"[a-z0-9-]+/[^\s\x00-\x1f\x7f]+|[^\s\x00-\x1f\x7f/]+")


def valid_model_id(value: str) -> bool:
    """`<provider-id>/<upstream model id>` or a bare id, at most 200 characters."""
    return len(value) <= 200 and _MODEL_ID.fullmatch(value) is not None


def _declared(backend: Provider) -> BackendSelection:
    try:
        return _BACKEND_SELECTIONS[backend]
    except KeyError:
        raise InvalidConfig("unknown backend selection") from None


def backend_profile(backend: Provider) -> str:
    """The profile a selection on `backend` runs; unlike `backend_selection`, needs no model."""
    config = _declared(backend).config
    return config.profile or DEFAULT_PROFILES[config.backend or DEFAULT_BACKEND]


def open_models(backend: Provider) -> bool:
    """Whether `backend` runs any well-formed model id the host offers (no default model)."""
    return _declared(backend).open_models


RUNNABLE_PROFILES: frozenset[str] = frozenset(map(backend_profile, _BACKEND_SELECTIONS))


def backend_selection(backend: Provider, model: str | None = None) -> ResolvedBackend:
    """The supported admin selection, on `model` when one is given.

    An open backend has no default model: without one, `InvalidConfig("model_required")`.
    """
    config = _declared(backend).config
    return resolve_default(config if model is None else config.model_copy(update={"model": model}))


def fixed_default_model(backend: Provider) -> str | None:
    """The model `backend` runs when none is picked; None for an open backend (the host's)."""
    declared = _declared(backend)
    return None if declared.open_models else resolve_default(declared.config).model


def offered_models(backend: Provider) -> tuple[str, ...]:
    """The models a new pick on `backend` may name: `selectable_models` less the retired."""
    return tuple(model for model in selectable_models(backend) if model not in RETIRED_MODELS)


def selectable_models(backend: Provider) -> tuple[str, ...]:
    """The models an agent may run on `backend`, its default first.

    None for an open backend: its models are the host's offer."""
    declared = _BACKEND_SELECTIONS[backend]
    if declared.open_models:
        return ()
    default = resolve_default(declared.config).model
    return tuple(
        dict.fromkeys(
            model for model in (default, *(declared.allowed_models or ())) if model is not None
        )
    )


def shared_threads_available(backend: Provider) -> bool:
    """Read the same admitted thread modes used by selection and runnable checks."""
    return "shared" in _BACKEND_SELECTIONS[backend].thread_modes


def runnable_selection(selection: ResolvedBackend) -> bool:
    """One release constraint table for profile, model and thread mode."""
    declared = _BACKEND_SELECTIONS[selection.backend]
    if declared.open_models:
        model_ok = selection.model is not None and valid_model_id(selection.model)
    else:
        model_ok = selection.model == resolve_default(declared.config).model or (
            selection.model in (declared.allowed_models or ())
        )
    return (
        selection.profile == backend_profile(selection.backend)
        and model_ok
        and selection.thread_mode in declared.thread_modes
    )


def tariff_gated(selection: ResolvedBackend) -> bool:
    """Whether admitting this selection requires a current host tariff."""
    declared = _BACKEND_SELECTIONS[selection.backend]
    return selection.model in declared.tariff_gated_models
