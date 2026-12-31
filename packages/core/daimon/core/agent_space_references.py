"""Stored Spaces that still name an agent being archived."""

from __future__ import annotations

from collections.abc import Iterable

from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.agent_names import same_configured_agent
from daimon.core.stores.access_policy import compiled_spaces


def spaces_naming_agent(policy: TenantAccessPolicy, names: Iterable[str]) -> tuple[str, ...]:
    """List every stored Space naming any of the agent's configured names."""
    aliases = tuple(names)
    return tuple(
        sorted(
            space.name
            for space in compiled_spaces(policy).values()
            if any(same_configured_agent(space.agent, alias) for alias in aliases)
        )
    )


def space_archive_refusal(
    policy: TenantAccessPolicy, *, name: str, aliases: Iterable[str]
) -> str | None:
    """Give both archive surfaces the same refusal and the Spaces to change."""
    held_by = spaces_naming_agent(policy, aliases)
    if not held_by:
        return None
    return f"{name} answers for {', '.join(held_by)}. Give those Spaces another agent first."
