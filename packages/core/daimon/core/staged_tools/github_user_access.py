"""The tools the `github_user_access` switch offers."""

from __future__ import annotations

from typing import Final

GITHUB_USER_ACCESS_TOOLS: Final[frozenset[str]] = frozenset()
"""Every `daimon-mcp` tool that exists only for per-person GitHub access. Name a tool here in
the change that registers it on the server."""
