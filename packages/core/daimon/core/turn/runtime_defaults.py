"""Provider runtime rows built in code, so a never-configured tenant can run them.

When the operator's provider runtime manifest has no row for this tenant's
profile, these rows serve its turns instead, for every provider the deployment
keys (`daimon.core.provider_keys`). They are ordinary manifest rows: the same
matcher selects them and the same plan models validate them. Each names this
request's tenant and wildcards only platform, channel and account, so one
tenant's default never serves another.

Served: Gemini agent and channel turns, and an OpenAI agent's own turn once its
tenant's hosted environment is known
(`request.openai_environment_id`). Both agent templates keep the agent's Daimon
MCP tools (`template_capabilities: "mcp"`), with a per-turn caller credential.
A channel pinned to OpenAI needs a native agent of its own, so it needs an
operator row; without one the turn is refused with `channel_row_missing`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from daimon.core.provider_keys import DEFAULT_KEY_ENV, provider_key_present
from mux.profiles import (
    INLINE_REUSE,
    PERSISTENT_WORKSPACE,
    get_profile,
    selectable_models,
    shared_threads_available,
)
from mux.profiles.selfhosted import LOOP

if TYPE_CHECKING:
    from daimon.core.turn.prepare import ProviderPreparationRequest
    from pydantic import JsonValue

_ANY = "*"
GEMINI, OPENAI = INLINE_REUSE.provider, PERSISTENT_WORKSPACE.provider
# A namespace label for this deployment's own provider resources. OpenAI turns
# from these rows send no project header: the key's default project applies. Where
# the deployment names its OpenAI project (`DAIMON_CHANNEL_OPENAI_PROJECT`), its
# OpenAI rows use that project instead, header included (`_openai_project_fields`).
DEFAULT_PROJECT = "daimon-deployment"
# The deployment's per-turn spend limit: OpenAI's native one where the provider
# honours it, else enforced by the host (`host_spend_cap`), as for every Gemini turn.
SPEND_LIMIT_CENTS = 50
# Per-attempt reservations and the shared per-account hold cap protect ordinary
# Gemini requests, including concurrent conversations and provider fallback.
_GEMINI_HOLD = "0.25"
# Concurrent conversations share this account/project hold cap. Each attempt
# checks outstanding reservations; measured usage determines billing.
_GEMINI_CAP = "1.75"


def _grant(profile: str, models: tuple[str, ...]) -> dict[str, JsonValue]:
    return {
        "profiles": [profile],
        "models": list(models),
        "thread_modes": ["per_caller", "shared"]
        if shared_threads_available(get_profile(profile).provider)
        else ["per_caller"],
        "requires": {},
    }


def _scope(tenant_id: str, profile: str) -> dict[str, JsonValue]:
    return {
        "profile": profile,
        "tenant_id": tenant_id,
        "platform": _ANY,
        "channel_id": _ANY,
        "account_id": _ANY,
        "project": DEFAULT_PROJECT,
    }


def _gemini_rows(tenant_id: str) -> list[dict[str, JsonValue]]:
    profile = INLINE_REUSE.profile_id
    base: dict[str, JsonValue] = {
        **_scope(tenant_id, profile),
        "api_key_env": DEFAULT_KEY_ENV[GEMINI],
        "storage_backend": "postgres",
        "tools": [],
    }
    turn: dict[str, JsonValue] = {
        **base,
        "configuration_grant": _grant(profile, selectable_models(GEMINI)),
        "hold_usd": _GEMINI_HOLD,
        "cap_usd": _GEMINI_CAP,
        "spend_limit_usd_cents": SPEND_LIMIT_CENTS,
    }
    return [
        {
            **turn,
            "agent_name": "daimon-agent",
            "environment": {"name": "daimon-agent-template"},
            "root_materialization": True,
            "template_capabilities": "mcp",
        },
        # A channel pinned to Gemini: its own fixed, tool-free agent.
        {**turn, "agent_name": "daimon-channel", "environment": {"name": "daimon-channel"}},
    ]


def _openai_project_fields(openai_project: str | None) -> dict[str, JsonValue]:
    """Where the deployment key's OpenAI resources are filed, and whether calls name it.

    Unset: under `DEFAULT_PROJECT`, with no `OpenAI-Project` header, so the key's own
    default project applies. Set: under that project, named on every call, so a key
    from another project is refused rather than served elsewhere.
    """
    if openai_project is None:
        return {"project": DEFAULT_PROJECT, "project_header": False}
    return {"project": openai_project, "project_header": True}


def _openai_rows(
    tenant_id: str, request: ProviderPreparationRequest | None
) -> list[dict[str, JsonValue]]:
    # The host refuses a row limit that differs from the turn's own native budget.
    limit = SPEND_LIMIT_CENTS
    rows: list[dict[str, JsonValue]] = []
    environment = getattr(request, "openai_environment_id", None)
    if request is not None and isinstance(environment, str) and environment:
        # The tenant's own hosted environment, provisioned on its first GPT turn in
        # the same project (`openai_deployment.prepare_tenant_environment`).
        common: dict[str, JsonValue] = {
            "api_key_env": DEFAULT_KEY_ENV[OPENAI],
            **_openai_project_fields(request.deps.openai_project),
        }
        rows.append({**_openai_root(tenant_id, common, limit), "environment_id": environment})
    return rows


def _openai_root(
    tenant_id: str, common: dict[str, JsonValue], limit: int | None
) -> dict[str, JsonValue]:
    return {
        **_scope(tenant_id, PERSISTENT_WORKSPACE.profile_id),
        **common,
        "spend_limit_usd_cents": limit,
        "configuration_grant": _grant(PERSISTENT_WORKSPACE.profile_id, selectable_models(OPENAI)),
        "root_materialization": True,
        # Keeps the agent's Daimon MCP tools with a per-turn caller credential.
        "template_capabilities": "mcp",
    }


def template_rows(
    tenant_id: str, request: ProviderPreparationRequest | None = None
) -> list[dict[str, JsonValue]]:
    """This tenant's code-default rows for every provider, keyed or not."""
    return [*_gemini_rows(tenant_id), *_openai_rows(tenant_id, request)]


def default_rows(
    tenant_id: str, request: ProviderPreparationRequest | None = None
) -> list[dict[str, JsonValue]]:
    """This tenant's code-default rows for every provider the deployment keys."""
    keyed = {DEFAULT_KEY_ENV[p] for p in DEFAULT_KEY_ENV if provider_key_present(p)}
    return [row for row in template_rows(tenant_id, request) if row["api_key_env"] in keyed]


def capture_template_rows(
    tenant_id: str, *, openai_project: str | None, selfhosted_models: tuple[str, ...] = ()
) -> list[dict[str, JsonValue]]:
    """This tenant's code-default agent templates, as source capture reads them.

    Capture reads only a template's scope, grant and capabilities, before any turn.
    The OpenAI one serves a turn only once the tenant's hosted environment is known,
    so it is listed here without one; selection still requires it. `openai_project`
    is the deployment's (`DAIMON_CHANNEL_OPENAI_PROJECT`), as in `default_rows`.

    Both are listed whether or not this process has the provider's key: capture
    runs in the MCP server, which may not carry a key the chat host has.
    Turn selection still enforces `provider_key_present`, so listing one here can
    never serve a provider this deployment is not keyed for (smoke 0eee1b8e J6).
    `selfhosted_models` are the team's offered self-hosted models: a Claude agent moved
    to one keeps its Daimon MCP tools there as on OpenAI. A self-hosted turn runs on
    the team's harness setup, never on a manifest row, so this row serves capture only.
    """
    common: dict[str, JsonValue] = {
        "api_key_env": DEFAULT_KEY_ENV[OPENAI],
        **_openai_project_fields(openai_project),
    }
    return [
        *(row for row in _gemini_rows(tenant_id) if row.get("root_materialization") is True),
        _openai_root(tenant_id, common, SPEND_LIMIT_CENTS),
        *(
            [
                {
                    **_scope(tenant_id, LOOP.profile_id),
                    "api_key_env": None,
                    "configuration_grant": _grant(LOOP.profile_id, selfhosted_models),
                    "root_materialization": True,
                    "template_capabilities": "mcp",
                }
            ]
            if selfhosted_models
            else []
        ),
    ]
