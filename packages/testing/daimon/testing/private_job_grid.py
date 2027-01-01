"""Agents of the shapes that the tests of a run's tools and skills share."""

from __future__ import annotations

from collections.abc import Collection
from typing import Any


def daimon_tools(
    default: bool = False, *, asks: Collection[str] = (), **configs: bool
) -> dict[str, Any]:
    """An agent's own setup of Daimon's server."""
    allow = {"type": "always_allow"}
    return {
        "type": "mcp_toolset",
        "mcp_server_name": "daimon-mcp",
        "default_config": {"enabled": default, "permission_policy": allow},
        "configs": [
            {
                "name": name,
                "enabled": on,
                "permission_policy": {"type": "always_ask"} if name in asks else allow,
            }
            for name, on in configs.items()
        ],
    }


def own_skills(count: int) -> list[str]:
    return [f"skill_{n:02}" for n in range(1, count + 1)]
