"""The tools the `builtin_integrations` switch offers: the built-in integrations' own tools."""

from __future__ import annotations

from typing import Final

from daimon.core.integration_registry import TOOLS

BUILTIN_INTEGRATION_TOOLS: Final[frozenset[str]] = TOOLS
"""Every `daimon-mcp` tool of a built-in integration, named in its row of
`daimon.core.integration_registry` in the change that registers it on the server."""
