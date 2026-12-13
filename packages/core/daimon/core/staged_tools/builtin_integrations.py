"""The tools the `builtin_integrations` switch offers: the built-in integrations' own tools."""

from __future__ import annotations

from typing import Final

BUILTIN_INTEGRATION_TOOLS: Final[frozenset[str]] = frozenset()
"""Every `daimon-mcp` tool of a built-in integration (`daimon.core.spaces.INTEGRATIONS`). Name
a tool here in the change that registers it on the server."""
