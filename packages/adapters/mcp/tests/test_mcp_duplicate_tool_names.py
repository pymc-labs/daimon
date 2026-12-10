"""The MCP library replaces a tool registered twice under one name, unless told to refuse.

This records why the add-on loader refuses a tool name another add-on or Daimon holds before
anything is registered, and why Daimon's server is made with `on_duplicate="error"`: by
default a second registration silently takes over the first tool's name.
"""

import pytest
from fastmcp import Client, FastMCP


async def _answer(mcp: FastMCP) -> str:
    async with Client(mcp) as client:
        result = await client.call_tool("find_notes")
    return "".join(getattr(block, "text", "") for block in result.content)


async def test_the_mcp_library_replaces_a_duplicate_name_unless_told_to_refuse() -> None:
    by_default = FastMCP("default")
    by_default.tool(lambda: "first", name="find_notes")
    by_default.tool(lambda: "second", name="find_notes")
    assert await _answer(by_default) == "second", "the second silently replaced the first"

    refusing = FastMCP("refusing", on_duplicate="error")
    refusing.tool(lambda: "first", name="find_notes")
    with pytest.raises(ValueError, match="find_notes"):
        refusing.tool(lambda: "second", name="find_notes")
    assert await _answer(refusing) == "first"
