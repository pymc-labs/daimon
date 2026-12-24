"""Put each Daimon tool's title on the tool this server lists.

The titles live in core (`daimon.core.tool_titles`) because the chat apps draw them. They go
in the tool's own `title`, which the MCP specification reads before `annotations.title`; the
annotations stay as they are, since an approved watch pins them (`catalogue_digest`).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from fastmcp.server.transforms import GetToolNext, Transform
from fastmcp.tools.base import Tool
from fastmcp.utilities.versions import VersionSpec


class ToolTitles(Transform):
    def __init__(self, titles: Mapping[str, str]) -> None:
        self._titles = titles

    def _titled(self, tool: Tool) -> Tool:
        title = self._titles.get(tool.name)
        return tool if title is None else tool.model_copy(update={"title": title})

    async def list_tools(self, tools: Sequence[Tool]) -> Sequence[Tool]:
        return [self._titled(tool) for tool in tools]

    async def get_tool(
        self, name: str, call_next: GetToolNext, *, version: VersionSpec | None = None
    ) -> Tool | None:
        tool = await call_next(name, version=version)
        return None if tool is None else self._titled(tool)
