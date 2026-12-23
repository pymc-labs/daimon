"""Request admission and public replies for a personal receiver connection."""

from __future__ import annotations

from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    CatalogueEvidence,
    CatalogueUnreadable,
    DoorRequest,
    canonical_post,
    parse_door_body,
    project_door_reply,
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
    if isinstance(admitted, BufferedDoorReply):
        return admitted
    return DoorRequest(admitted.body, protocol)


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
    method = admitted.body.get("method")
    ordered_reads: tuple[str, ...] | None = None
    if method == "tools/list":
        if not catalogue_agrees(declaration, reply.catalogue):
            raise ValueError("invalid receiver response")
        permitted = frozenset(permitted_reads)
        ordered_reads = tuple(
            name for name, kind in declaration.tools if kind == "read" and name in permitted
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
