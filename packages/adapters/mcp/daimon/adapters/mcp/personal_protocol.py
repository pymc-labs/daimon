"""Public replies for a personal read."""

from __future__ import annotations

from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    CatalogueEvidence,
    CatalogueUnreadable,
    DoorRequest,
    project_door_reply,
)
from daimon.core.config import DoorSettings
from daimon_door import JsonValue


def catalogue_agrees(
    declaration: DoorSettings,
    evidence: CatalogueEvidence | None,
) -> bool:
    """Every tool that both sides know is described the same way. During an update one side may
    know a tool that the other doesn't, so a name on one side only is left out of the list."""
    if evidence is None or isinstance(evidence, CatalogueUnreadable):
        return False

    advertised = {tool.name: tool for tool in evidence}
    reviewed = dict(declaration.tools)
    if len(advertised) != len(evidence):
        return False

    for name, tool in advertised.items():
        if (kind := reviewed.get(name)) is None:
            continue
        if kind == "read":
            if tool.read_only is False or tool.destructive is True:
                return False
        elif tool.read_only is True or (
            tool.destructive is not None and tool.destructive != (name in declaration.cannot_undo)
        ):
            return False
    return True


def public_personal_answer(
    admitted: DoorRequest,
    reply: BufferedDoorReply,
    *,
    declaration: DoorSettings,
    permitted_reads: tuple[str, ...],
    permitted_changes: tuple[str, ...] = (),
) -> dict[str, JsonValue] | None:
    method = admitted.body.get("method")
    ordered_reads: tuple[str, ...] | None = None
    if method == "tools/list":
        if not catalogue_agrees(declaration, reply.catalogue):
            raise ValueError("invalid receiver response")
        assert isinstance(reply.catalogue, tuple)
        advertised = {tool.name for tool in reply.catalogue}
        reads = advertised.intersection(permitted_reads)
        changes = advertised.intersection(permitted_changes)
        ordered_reads = tuple(
            name
            for name, kind in declaration.tools
            if (kind == "read" and name in reads) or name in changes
        )
    public = project_door_reply(admitted, reply, ordered_reads=ordered_reads)
    if public is None:
        return None
    if "error" in public:
        raise ValueError("invalid receiver response")

    assert reply.answer is not None
    upstream_result = reply.answer["result"]
    assert isinstance(upstream_result, dict)
    is_error = upstream_result.get("isError") is True
    if is_error and method != "tools/call":
        raise ValueError("invalid receiver response")

    result = public["result"]
    assert isinstance(result, dict)
    if method == "tools/call":
        content = result["content"]
        assert isinstance(content, list)
        for block in content:
            assert isinstance(block, dict)
            block_type = block["type"]
            if block_type in ("resource", "resource_link") or (is_error and block_type != "text"):
                raise ValueError("invalid receiver response")
        if is_error:
            public["result"] = {"content": content, "isError": True}
    return public
