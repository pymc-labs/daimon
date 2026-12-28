"""Which providers this deployment has configured: each is on for every team.

Anthropic always counts, then every provider with a deployment key (`DEFAULT_KEY_ENV`), one
an operator's provider runtime row serves this team on, and self-hosted wherever the team
has a harness. Nobody turns a provider on or off for one team.

One team's runtime row never makes a provider available to another.
"""

from __future__ import annotations

import os
import uuid

from mux.contracts.ids import Provider
from mux.profiles import INLINE_REUSE, MANAGED_AGENTS, PERSISTENT_WORKSPACE
from mux.profiles.selfhosted import LOOP

# The deployment-wide key each provider's code runtime defaults use.
DEFAULT_KEY_ENV: dict[Provider, str] = {
    PERSISTENT_WORKSPACE.provider: "DAIMON_CHANNEL_OPENAI_KEY",
    INLINE_REUSE.provider: "DAIMON_CHANNEL_GEMINI_KEY",
}


def provider_key_present(provider: Provider) -> bool:
    """Whether this deployment's own key for `provider` is set and not blank.

    The offered providers and runtime selection both use this one check, so a
    provider offered can also run. It returns only a bool: the value
    is never kept, logged or used to pick a credential. Tests that forbid
    credential reads allow exactly this helper (`daimon.testing.key_presence`).
    """
    env = DEFAULT_KEY_ENV.get(provider)
    return env is not None and bool((os.environ.get(env) or "").strip())


def deployment_keyed_providers() -> frozenset[Provider]:
    """Anthropic, plus each provider whose deployment key is set."""
    keyed: list[Provider] = [p for p in DEFAULT_KEY_ENV if provider_key_present(p)]
    return frozenset({MANAGED_AGENTS.provider, *keyed})


def team_providers(tenant_id: uuid.UUID, *, selfhosted: bool) -> tuple[Provider, ...]:
    """The providers this team's agents may run on, in the order they are offered."""
    from daimon.core.turn.runtime_manifest import ManifestUnreadable, manifest_rows

    try:
        rows = [row for row in manifest_rows() if row.get("tenant_id") == str(tenant_id)]
    except ManifestUnreadable:
        rows = []
    profiles = [row.get("profile") for row in rows]
    served = {p.provider for p in (PERSISTENT_WORKSPACE, INLINE_REUSE) if p.profile_id in profiles}
    keyed = deployment_keyed_providers() | served
    return (
        MANAGED_AGENTS.provider,
        *(p for p in DEFAULT_KEY_ENV if p in keyed),
        *((LOOP.provider,) if selfhosted else ()),
    )
