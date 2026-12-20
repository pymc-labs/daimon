"""Request admission and public replies for a personal receiver connection."""

from __future__ import annotations

from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    CatalogueEvidence,
    CatalogueUnreadable,
    DoorRequest,
    canonical_post,
    parse_door_body,
    public_door_answer,
    supported_door_protocol,
)
from daimon.core.config import DoorSettings
from daimon.core.mcp_rpc import PROTOCOL_VERSION
from daimon_door import JsonValue
from starlette.requests import Request


def canonical_personal_post(
    request: Request,
    *,
    path: str,
) -> bool:
    return canonical_post(request, path)


async def parse_personal_request(
    request: Request,
    *,
    path: str,
) -> DoorRequest | BufferedDoorReply:
    if not canonical_personal_post(request, path=path):
        return BufferedDoorReply(400)

    authorizations = 0
    versions: list[bytes] = []
    for key, value in request.headers.raw:
        name = key.lower()
        if name == b"authorization":
            authorizations += 1
        elif name == b"mcp-protocol-version":
            versions.append(value)
    if authorizations > 1:
        return BufferedDoorReply(401)
    if len(versions) > 1:
        return BufferedDoorReply(400)
    protocol = versions[0].decode("latin-1") if versions else PROTOCOL_VERSION
    if not supported_door_protocol(protocol):
        return BufferedDoorReply(400)

    admitted = await parse_door_body(request)
    if isinstance(admitted, DoorRequest):
        return DoorRequest(admitted.body, protocol)
    return admitted


def catalogue_agrees(
    declaration: DoorSettings,
    evidence: CatalogueEvidence | None,
) -> bool:
    if evidence is None or isinstance(evidence, CatalogueUnreadable):
        return False

    advertised = {tool.name: tool for tool in evidence}
    reviewed = dict(declaration.tools)
    if len(advertised) != len(evidence) or advertised.keys() != reviewed.keys():
        return False

    for name, kind in reviewed.items():
        tool = advertised[name]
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
) -> dict[str, JsonValue] | None:
    public = public_door_answer(admitted, reply)
    if public is None:
        return None
    if "error" in public:
        raise ValueError("invalid receiver response")

    assert reply.answer is not None
    upstream_result = reply.answer["result"]
    assert isinstance(upstream_result, dict)
    if upstream_result.get("isError") is True:
        raise ValueError("invalid receiver response")

    result = public["result"]
    assert isinstance(result, dict)
    method = admitted.body["method"]
    if method == "tools/list":
        if not catalogue_agrees(declaration, reply.catalogue):
            raise ValueError("invalid receiver response")
        tools = result["tools"]
        assert isinstance(tools, list)
        advertised: dict[str, JsonValue] = {}
        for tool in tools:
            assert isinstance(tool, dict) and isinstance(name := tool["name"], str)
            advertised[name] = tool
        permitted = frozenset(permitted_reads)
        result["tools"] = [
            advertised[name]
            for name, kind in declaration.tools
            if kind == "read" and name in permitted and name in advertised
        ]
    elif method == "tools/call":
        content = result["content"]
        assert isinstance(content, list)
        for block in content:
            assert isinstance(block, dict)
            if block["type"] in ("resource", "resource_link"):
                raise ValueError("invalid receiver response")
    return public
