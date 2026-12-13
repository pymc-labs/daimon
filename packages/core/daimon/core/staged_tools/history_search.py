"""The tools the `history_search` switch offers: searching, opening and reading the copied
history, and saying how fresh it is."""

from __future__ import annotations

from typing import Final

HISTORY_SEARCH_TOOLS: Final[frozenset[str]] = frozenset(
    {"search_history", "get_history_item", "read_history_messages", "history_status"}
)
"""Every `daimon-mcp` tool that searches or opens the copied chat, meetings, posts and Drive
files. Name a tool here in the change that registers it on the server."""
