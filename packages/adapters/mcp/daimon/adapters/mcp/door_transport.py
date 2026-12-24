"""Strict transport for a signed receiver."""

from __future__ import annotations

import asyncio
import json
import math
import ssl
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import datetime
from typing import Final, Literal, TypedDict, cast

import httpx
import structlog
from daimon.adapters.mcp.identity_relay import read_capped_body
from daimon.core.config import DoorServer
from daimon.core.door_selection import PRIVATE_DRAFT, run_writes
from daimon.core.mcp_identity import IdentitySigner, ReservedAudience, SignedEdit, SignedRunWrite
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES, PROTOCOL_VERSION, mcp_headers
from daimon.core.mcp_tool_call import McpCallError, read_bounded_response, sse_data
from daimon_door import (
    EFFECT,
    UNCONFIRMED,
    Document,
    FileFacts,
    FileGrantWrite,
    GateOff,
    JsonValue,
    LiveCaller,
    Placed,
    Read,
    may_run_under_sitting,
    read_file_facts,
    strict_json,
)
from starlette.requests import ClientDisconnect, Request

log = structlog.get_logger(__name__)
_METHODS = frozenset(
    {"initialize", "notifications/initialized", "ping", "tools/list", "tools/call"}
)
_PROTOCOLS = ("2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25")
_NEWEST_PROTOCOL = max(_PROTOCOLS)
# JSON-RPC invalid request, method not found, and invalid params.
REFUSED_BEFORE_RUNNING: Final = frozenset({-32600, -32601, -32602})


@dataclass(frozen=True, slots=True)
class CatalogueTool:
    name: str
    read_only: bool | None
    destructive: bool | None


@dataclass(frozen=True, slots=True)
class CatalogueUnreadable:
    pass


type CatalogueEvidence = tuple[CatalogueTool, ...] | CatalogueUnreadable


@dataclass(frozen=True)
class BufferedDoorReply:
    status: int
    answer: dict[str, JsonValue] | None = None
    call_id_digest: str | None = None
    audience: str | None = field(default=None, repr=False)
    catalogue: CatalogueEvidence | None = field(default=None, repr=False, compare=False)
    file: FileFacts | None = field(default=None, repr=False)
    """For Daimon alone: what the server says of the file beside its answer."""
    edit: Literal["confirmed", "failed", "uncertain"] | None = None


@dataclass(frozen=True)
class DoorRequest:
    body: dict[str, JsonValue]
    protocol: str


def request_envelope(content: bytes) -> dict[str, JsonValue]:
    """Refuse batches and rebuild the request without caller metadata before dispatch."""
    return _request_body(strict_json(content.decode("utf-8")))


def normalize_door_body(body: dict[str, JsonValue]) -> dict[str, JsonValue]:
    _validate_json(body)
    return _request_body(body)


def encode_door_body(body: dict[str, JsonValue]) -> bytes:
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode(
        "utf-8"
    )


def _validate_json(value: object) -> None:
    if value is None or type(value) is bool:
        return
    if type(value) is int:
        str(value)
        return
    if type(value) is float and math.isfinite(value):
        return
    if type(value) is str:
        value.encode("utf-8")
        return
    if type(value) is list:
        for item in cast("list[object]", value):
            _validate_json(item)
        return
    if type(value) is dict:
        for key, item in cast("dict[object, object]", value).items():
            if type(key) is not str:
                raise ValueError("invalid JSON key")
            key.encode("utf-8")
            _validate_json(item)
        return
    raise ValueError("invalid JSON value")


def _request_body(body: JsonValue) -> dict[str, JsonValue]:
    if (
        not isinstance(body, dict)
        or body.get("jsonrpc") != "2.0"
        or set(body) - {"jsonrpc", "id", "method", "params"}
    ):
        raise ValueError("invalid envelope")
    method = body.get("method")
    if not isinstance(method, str) or method not in _METHODS:
        raise ValueError("invalid method")
    if method == "notifications/initialized":
        if "id" in body:
            raise ValueError("invalid notification")
    elif not isinstance(body.get("id"), int | str) or isinstance(body["id"], bool):
        raise ValueError("invalid request ID")
    params = body.get("params", {})
    if not isinstance(params, dict):
        raise ValueError("invalid params")
    # The caller's `_meta` is ignored, so it can never stand in for Daimon's signed audience.
    params = {key: value for key, value in params.items() if key != "_meta"}
    outbound: dict[str, JsonValue] = {"jsonrpc": "2.0", "method": method}
    if "id" in body:
        outbound["id"] = body["id"]
    if method == "initialize":
        version = params.get("protocolVersion")
        client = params.get("clientInfo")
        if (
            not isinstance(version, str)
            or not isinstance(params.get("capabilities"), dict)
            or not isinstance(client, dict)
            or not isinstance(client.get("name"), str)
            or not isinstance(client.get("version"), str)
        ):
            raise ValueError("invalid initialization")
        outbound["params"] = {
            # MCP: a server answers an unknown version with one it supports.
            "protocolVersion": version if supported_door_protocol(version) else _NEWEST_PROTOCOL,
            "capabilities": {},
            "clientInfo": {"name": client["name"], "version": client["version"]},
        }
    elif method == "tools/call":
        args = params.get("arguments")
        if (
            set(params) - {"name", "arguments"}
            or not isinstance(params.get("name"), str)
            or (args is not None and not isinstance(args, dict))
        ):
            raise ValueError("invalid call")
        outbound["params"] = {"name": params["name"], "arguments": {} if args is None else args}
    elif method == "tools/list":
        if params:
            raise ValueError("paginated listing")
        if "params" in body:
            outbound["params"] = {}
    elif method not in ("ping", "notifications/initialized"):
        raise ValueError("invalid method")
    return outbound


def _response_envelope(
    content: bytes, media_type: str, request_id: JsonValue
) -> dict[str, JsonValue]:
    """Require one complete answer for this exact request, including errors."""
    decoded = content.decode("utf-8")
    if media_type == "text/event-stream":
        decoded = decoded.replace("\r\n", "\n").replace("\r", "\n")
        if not decoded.endswith("\n\n"):
            raise ValueError("unfinished response event")
        frames = sse_data(decoded.split("\n"))
        decoded = next(frames, "")
        if next(frames, None) is not None:
            raise ValueError("expected one response event")
    elif media_type != "application/json":
        raise ValueError("unexpected response type")
    answer = strict_json(decoded)
    if (
        not isinstance(answer, dict)
        or answer.get("jsonrpc") != "2.0"
        or set(answer) - {"jsonrpc", "id", "result", "error"}
        or type(answer.get("id")) is not type(request_id)
        or answer.get("id") != request_id
        or ("result" in answer) == ("error" in answer)
    ):
        raise ValueError("invalid response envelope")
    if "result" in answer:
        if not isinstance(answer["result"], dict):
            raise ValueError("invalid response result")
    elif (
        not isinstance(error := answer["error"], dict)
        or type(error.get("code")) is not int
        or not isinstance(error.get("message"), str)
    ):
        raise ValueError("invalid response error")
    return answer


def _catalogue(result: dict[str, JsonValue], names: frozenset[str]) -> None:
    """Release a single catalogue page containing only authorized tools."""
    tools = result.get("tools")
    if not isinstance(tools, list) or "nextCursor" in result:
        raise ValueError("partial tool catalogue")
    found: dict[str, JsonValue] = {}
    for tool in tools:
        if (
            not isinstance(tool, dict)
            or not isinstance(name := tool.get("name"), str)
            or name in found
        ):
            raise ValueError("invalid tool catalogue")
        found[name] = tool
    result["tools"] = [tool for name, tool in found.items() if name in names]


def _public_object(value: object) -> dict[str, JsonValue]:
    if not isinstance(value, dict) or not all(
        isinstance(key, str) for key in cast("dict[object, JsonValue]", value)
    ):
        raise ValueError("invalid receiver response")
    return cast("dict[str, JsonValue]", value)


def _public_array(value: JsonValue) -> list[JsonValue]:
    if not isinstance(value, list):
        raise ValueError("invalid receiver response")
    return value


def _catalogue_evidence(result: dict[str, JsonValue]) -> CatalogueEvidence:
    evidence: list[CatalogueTool] = []
    for item in _public_array(result.get("tools")):
        tool = _public_object(item)
        name = tool.get("name")
        if not isinstance(name, str):
            raise ValueError("invalid tool catalogue")
        if "annotations" not in tool:
            evidence.append(CatalogueTool(name, None, None))
            continue
        annotations = tool["annotations"]
        if not isinstance(annotations, dict):
            return CatalogueUnreadable()
        read_only = annotations.get("readOnlyHint")
        destructive = annotations.get("destructiveHint")
        if ("readOnlyHint" in annotations and not isinstance(read_only, bool)) or (
            "destructiveHint" in annotations and not isinstance(destructive, bool)
        ):
            return CatalogueUnreadable()
        evidence.append(
            CatalogueTool(name, cast("bool | None", read_only), cast("bool | None", destructive))
        )
    return tuple(evidence)


def _public_fields(
    source: dict[str, JsonValue], *required: str, optional: tuple[str, ...] = ()
) -> dict[str, JsonValue]:
    fields: dict[str, JsonValue] = {}
    for key in (*required, *(key for key in optional if key in source)):
        value = source.get(key)
        if not isinstance(value, str):
            raise ValueError("invalid receiver response")
        fields[key] = value
    return fields


def _copy_public_data(value: object, *, strip_metadata: bool) -> JsonValue:
    if isinstance(value, dict):
        members = _public_object(cast("dict[object, object]", value))
        return {
            key: _copy_public_data(item, strip_metadata=strip_metadata)
            for key, item in members.items()
            if not (strip_metadata and (key == "_meta" or key.startswith("daimon/")))
        }
    if isinstance(value, list):
        return [
            _copy_public_data(item, strip_metadata=strip_metadata)
            for item in cast("list[object]", value)
        ]
    if value is None or isinstance(value, bool | str | int):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return value
    raise ValueError("invalid receiver response")


def _public_content(value: JsonValue) -> dict[str, JsonValue]:
    block = _public_object(value)
    kind = block.get("type")
    match kind:
        case "text":
            return _public_fields(block, "type", "text")
        case "image" | "audio":
            return _public_fields(block, "type", "data", "mimeType")
        case "resource":
            resource = _public_object(block.get("resource"))
            if ("text" in resource) == ("blob" in resource):
                raise ValueError("invalid receiver response")
            payload = "text" if "text" in resource else "blob"
            return {
                "type": kind,
                "resource": _public_fields(resource, "uri", payload, optional=("mimeType",)),
            }
        case "resource_link":
            link = _public_fields(
                block, "type", "name", "uri", optional=("description", "mimeType")
            )
            if "size" in block:
                size = block["size"]
                if type(size) is not int or size < 0:
                    raise ValueError("invalid receiver response")
                link["size"] = size
            return link
        case _:
            raise ValueError("invalid receiver response")


def _schema_members(root: JsonValue) -> Iterator[str | None]:
    """Yield non-declaration keys and flag malformed declarations with None."""
    # Only a schema keyword can introduce a map of user-defined names.
    schemas = [root]
    other: list[JsonValue] = []
    while schemas:
        node = schemas.pop()
        if not isinstance(node, dict):
            other.append(node)
            continue
        yield from node
        for key, value in node.items():
            if key in (
                "properties",
                "patternProperties",
                "$defs",
                "definitions",
                "dependentSchemas",
                "dependencies",
                "dependentRequired",
            ) and isinstance(value, dict):
                for name, child in value.items():
                    if (
                        key in ("dependencies", "dependentRequired")
                        and isinstance(child, list)
                        and all(isinstance(item, str) for item in child)
                    ):
                        continue
                    if key == "dependentRequired" or not isinstance(child, dict | bool):
                        yield None
                        yield name
                        other.append(child)
                        continue
                    schemas.append(child)
            elif key in ("allOf", "anyOf", "oneOf", "prefixItems", "items") and isinstance(
                value, list
            ):
                schemas.extend(value)
            elif key in (
                "items",
                "additionalItems",
                "additionalProperties",
                "unevaluatedItems",
                "unevaluatedProperties",
                "contains",
                "propertyNames",
                "contentSchema",
                "if",
                "then",
                "else",
                "not",
            ):
                schemas.append(value)
            else:
                other.append(value)

    # A default or extension cannot create a name exemption by nesting "properties".
    while other:
        item = other.pop()
        if isinstance(item, dict):
            yield from item
            other.extend(item.values())
        elif isinstance(item, list):
            other.extend(item)


def _ordinary_schema_violation(key: str | None) -> bool:
    return key is not None and (key == "_meta" or key.startswith("daimon/"))


def _personal_schema_violation(key: str | None) -> bool:
    return (
        key is None
        or _ordinary_schema_violation(key)
        or key in ("audience", "withheld", "privateComparison")
        or key.lower() in ("headers", "authorization")
    )


def _check_schema(root: JsonValue, forbidden: Callable[[str | None], bool]) -> None:
    if any(forbidden(key) for key in _schema_members(root)):
        raise ValueError("invalid receiver response")


def _public_catalogue(
    result: dict[str, JsonValue], ordered_reads: tuple[str, ...] | None
) -> list[JsonValue]:
    if "nextCursor" in result:
        raise ValueError("invalid receiver response")
    found: dict[str, dict[str, JsonValue]] = {}
    for item in _public_array(result.get("tools")):
        tool = _public_object(item)
        name = tool.get("name")
        if not isinstance(name, str) or name in found:
            raise ValueError("invalid receiver response")
        public = _public_fields(tool, "name", optional=("description",))
        public["inputSchema"] = _copy_public_data(
            _public_object(tool.get("inputSchema")), strip_metadata=False
        )
        if "outputSchema" in tool:
            public["outputSchema"] = _copy_public_data(
                _public_object(tool["outputSchema"]), strip_metadata=False
            )
        found[name] = public
    if ordered_reads is None:
        names = tuple(found)
        forbidden = _ordinary_schema_violation
    else:
        names = ordered_reads
        forbidden = _personal_schema_violation
    visible: list[JsonValue] = []
    for name in names:
        if name not in found:
            raise ValueError("invalid receiver response")
        tool = found[name]
        _check_schema(tool["inputSchema"], forbidden)
        if "outputSchema" in tool:
            _check_schema(tool["outputSchema"], forbidden)
        visible.append(tool)
    return visible


def _public_result(method: str, result: dict[str, JsonValue]) -> dict[str, JsonValue]:
    if method == "initialize":
        capabilities = _public_object(result.get("capabilities"))
        public_capabilities: dict[str, JsonValue] = {}
        if "tools" in capabilities:
            _public_object(capabilities["tools"])
            public_capabilities["tools"] = {}
        public = _public_fields(result, "protocolVersion")
        if public["protocolVersion"] not in _PROTOCOLS:
            raise ValueError("invalid receiver response")
        public["capabilities"] = public_capabilities
        public["serverInfo"] = _public_fields(
            _public_object(result.get("serverInfo")), "name", "version"
        )
        return public
    if method == "ping":
        return {}
    if method != "tools/call":
        raise ValueError("invalid receiver response")

    public: dict[str, JsonValue] = {
        "content": [_public_content(item) for item in _public_array(result.get("content"))]
    }
    if "structuredContent" in result:
        public["structuredContent"] = _copy_public_data(
            _public_object(result["structuredContent"]), strip_metadata=True
        )
    if "isError" in result:
        is_error = result["isError"]
        if type(is_error) is not bool:
            raise ValueError("invalid receiver response")
        public["isError"] = is_error
    return public


def public_door_answer(
    admitted: DoorRequest,
    reply: BufferedDoorReply,
) -> dict[str, JsonValue] | None:
    return project_door_reply(admitted, reply, ordered_reads=None)


def project_door_reply(
    admitted: DoorRequest,
    reply: BufferedDoorReply,
    *,
    ordered_reads: tuple[str, ...] | None,
) -> dict[str, JsonValue] | None:
    method = admitted.body.get("method")
    if not isinstance(method, str) or method not in _METHODS or type(reply.status) is not int:
        raise ValueError("invalid receiver response")
    if method == "notifications/initialized":
        if "id" not in admitted.body and reply.answer is None and reply.status in (200, 202, 204):
            return None
        raise ValueError("invalid receiver response")

    request_id = admitted.body.get("id")
    if type(request_id) not in (int, str) or reply.status != 200:
        raise ValueError("invalid receiver response")
    answer = _public_object(reply.answer)
    answer_id = answer.get("id")
    if (
        answer.get("jsonrpc") != "2.0"
        or type(answer_id) is not type(request_id)
        or answer_id != request_id
        or ("result" in answer) == ("error" in answer)
    ):
        raise ValueError("invalid receiver response")

    public: dict[str, JsonValue] = {"jsonrpc": "2.0", "id": request_id}
    if "error" in answer:
        error = _public_object(answer["error"])
        code = error.get("code")
        message = error.get("message")
        if type(code) is not int or not isinstance(message, str):
            raise ValueError("invalid receiver response")
        public["error"] = {"code": code, "message": message}
    else:
        try:
            result = _public_object(answer["result"])
            if method == "tools/list":
                public["result"] = {"tools": _public_catalogue(result, ordered_reads)}
            else:
                public["result"] = _public_result(method, result)
        except (ValueError, RecursionError):
            raise ValueError("invalid receiver response") from None
    return public


def is_error(answer: dict[str, JsonValue]) -> bool:
    """Whether a tool's answer says that the call went wrong."""
    result = answer.get("result")
    return "error" in answer or (isinstance(result, dict) and result.get("isError") is True)


def door_bearer(request: Request) -> str | None:
    authorization = request.headers.getlist("authorization")
    if len(authorization) != 1:
        return None
    (header,) = authorization
    token = header[7:]
    if (
        header[:7].lower() != "bearer "
        or not token
        or "," in token
        or any(char.isspace() for char in token)
    ):
        return None
    return token


def canonical_post(request: Request, path: str) -> bool:
    return request.method == "POST" and canonical_path(request, path)


def canonical_path(request: Request, path: str) -> bool:
    # ASGI routing establishes the mount. A proxy may have terminated TLS or removed
    # a path prefix before handing off the request.
    root = request.scope.get("root_path", "").rstrip("/")
    actual = request.scope["path"]
    return (
        actual in (path, root + path)
        and request.scope.get("raw_path") == actual.encode("utf-8")
        and not request.scope.get("query_string")
    )


def supported_door_protocol(protocol: str) -> bool:
    return protocol in _PROTOCOLS


async def parse_door_body(
    request: Request,
) -> DoorRequest | BufferedDoorReply:
    try:
        content = await read_capped_body(request, limit=MAX_RESPONSE_BYTES)
        if content is None:
            return BufferedDoorReply(413)
        body = request_envelope(content)
    except (ValueError, ClientDisconnect):
        return BufferedDoorReply(400)
    protocol = request.headers.get("MCP-Protocol-Version", PROTOCOL_VERSION)
    if not supported_door_protocol(protocol):
        # No version is agreed before `initialize`, so an unknown header is ignored there.
        if body["method"] != "initialize":
            return BufferedDoorReply(400)
        protocol = PROTOCOL_VERSION
    return DoorRequest(body, protocol)


def _result(reply: BufferedDoorReply) -> dict[str, JsonValue] | None:
    result = None if reply.answer is None else reply.answer.get("result")
    return result if isinstance(result, dict) else None


def file_facts(reply: BufferedDoorReply) -> FileFacts | None:
    """What the server says of the file beside a good answer. Read it before the public answer is
    made, which drops it: no agent is shown it."""
    result = _result(reply)
    if result is None or result.get("isError") is True:
        return None
    return read_file_facts(result.get("_meta"))


def rpc_refusal_message(error: JsonValue) -> str | None:
    """A usable refusal from before the tool ran."""
    if not isinstance(error, dict):
        return None
    code = error.get("code")
    if type(code) is not int or code not in REFUSED_BEFORE_RUNNING:
        return None
    message = error.get("message")
    return message if isinstance(message, str) and message.strip() else None


def _edit_unconfirmed(meta: dict[str, JsonValue]) -> bool:
    return all(meta.get(key) == value for key, value in UNCONFIRMED.items())


def edit_outcome(
    reply: BufferedDoorReply | None, *, sent: bool, marked: bool = False
) -> Literal["confirmed", "failed", "uncertain"]:
    """What became of one recorded edit, or of a workflow step's change (`marked`), whose
    error counts as failed only when the server marks that nothing changed."""
    if not sent:
        return "failed"
    if reply is None or reply.status != 200 or reply.answer is None:
        return "uncertain"
    result = _result(reply)
    if result is None:
        return "failed" if rpc_refusal_message(reply.answer.get("error")) else "uncertain"
    try:
        public = _public_result("tools/call", result)
    except (ValueError, RecursionError):
        return "uncertain"
    if public.get("isError") is not True:
        return "confirmed"
    meta = result.get("_meta")
    unsure = isinstance(meta, dict) and _edit_unconfirmed(meta)
    if marked and not (isinstance(meta, dict) and meta.get(EFFECT) in ("unchanged", "needs_input")):
        unsure = True
    return "uncertain" if unsure else "failed"


def edit_never_ran(reply: BufferedDoorReply) -> bool:
    """A refusal without the mark that every edit tool puts on its answer (`daimon/effect`): the
    server's own door refused the call, as one does that doesn't know file permissions yet. Its
    words are about another thing, so they are not shown."""
    result = _result(reply)
    if result is None or result.get("isError") is not True:
        return False
    meta = result.get("_meta")
    return not isinstance(meta, dict) or not (
        meta.get(EFFECT) in ("changed", "unchanged", "needs_input", "partial")
        or _edit_unconfirmed(meta)
    )


class _SigningOptions(TypedDict, total=False):
    edit: SignedEdit
    run_write: SignedRunWrite
    draft_arguments: str | None


async def buffer_door_reply(
    admitted: DoorRequest,
    server: DoorServer,
    signer: IdentitySigner,
    workspace: str,
    now: datetime,
    document: Document | None,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    sign_by: float | None = None,
    listed_names: tuple[str, ...] | None = None,
    app_changes: tuple[str, ...] = (),
    signed_arguments: str | None = None,
    on_write_exchange: Callable[[], None] | None = None,
    origin: Literal["chat", "app"] = "chat",
) -> BufferedDoorReply:
    """Buffer one exchange using an authorized audience and the signing deadline."""
    try:
        body = normalize_door_body(admitted.body)
    except (ValueError, RecursionError):
        return BufferedDoorReply(400)
    method = body["method"]
    protocol = admitted.protocol
    if not supported_door_protocol(protocol):
        return BufferedDoorReply(400)
    if method == "initialize":
        # The header names the version the body asks for.
        params = body["params"]
        assert isinstance(params, dict)
        protocol = params["protocolVersion"]
        assert isinstance(protocol, str)
    reads = frozenset(
        tool for tool, kind in server.door.tools if kind == "read" and tool != PRIVATE_DRAFT
    )
    draft = False
    edit: SignedEdit | None = None
    run_write: SignedRunWrite | None = None
    if method == "tools/call":
        params = body["params"]
        assert isinstance(params, dict)
        name = params["name"]
        assert isinstance(name, str)
        draft = (
            name == PRIVATE_DRAFT
            and dict(server.door.tools).get(name) == "write"
            and document is not None
            and isinstance(document.operation, GateOff)
            and document.operation.by == "rule"
            and isinstance(document.caller, LiveCaller)
            and isinstance(document.place, Placed)
            and document.place.kind == "private"
            and signed_arguments is not None
        )
        if (
            document is not None
            and isinstance(document.operation, FileGrantWrite)
            and may_run_under_sitting(dict(server.door.tools).get(name))
            and signed_arguments is not None
        ):
            edit = SignedEdit(name, signed_arguments, origin)
        if (
            document is not None
            and isinstance(document.operation, GateOff)
            and document.operation.by == "routine"
            and signed_arguments is not None
        ):
            run_write = SignedRunWrite(name, signed_arguments)
        if (
            not draft
            and edit is None
            and run_write is None
            and not (
                document is not None
                and isinstance(document.operation, Read)
                and name in reads
                and signed_arguments is None
            )
        ):
            return BufferedDoorReply(403)
    elif document is not None:
        return BufferedDoorReply(400)

    try:
        if sign_by is not None and not (asyncio.get_running_loop().time() < sign_by):
            return BufferedDoorReply(503)
        signing_options: _SigningOptions = {}
        if edit is not None:
            signing_options["edit"] = edit
        elif run_write is not None:
            signing_options["run_write"] = run_write
        elif draft:
            signing_options["draft_arguments"] = signed_arguments
        token, audience, call_digest = signer.door_token(
            server, workspace, now, document, **signing_options
        )
    except ReservedAudience:
        return BufferedDoorReply(503)
    writes = draft or edit is not None or run_write is not None
    if audience is not None:
        params = body["params"]
        assert isinstance(params, dict)
        metadata: dict[str, JsonValue] = {"daimon/audience": audience}
        if writes and signed_arguments is not None:
            metadata["daimon/arguments"] = signed_arguments
        params["_meta"] = metadata
    outbound = encode_door_body(body)
    if len(outbound) > MAX_RESPONSE_BYTES:
        return BufferedDoorReply(413)
    trust = ssl.create_default_context()
    if server.ca_certificate is not None:
        trust.load_verify_locations(cadata=server.ca_certificate)
    if audience is not None:
        log.info(
            "door.write_signed" if writes else "door.read_signed",
            server=server.name,
            call_id_digest=call_digest,
        )
    catalogue = None
    try:
        if writes and on_write_exchange is not None:
            on_write_exchange()
        status, answer = await _exchange(
            server, trust, token, outbound, protocol, body.get("id"), transport
        )
        if method == "tools/list" and answer is not None and "result" in answer:
            result = answer["result"]
            assert isinstance(result, dict)
            catalogue = _catalogue_evidence(result)
            names = reads if listed_names is None else reads.intersection(listed_names)
            if listed_names is not None:
                names |= frozenset(
                    name
                    for name, kind in server.door.tools
                    if kind != "read"
                    and name in listed_names
                    # `listed_session_tools` already chose the writes this place may show.
                    and (
                        name == PRIVATE_DRAFT
                        or may_run_under_sitting(kind)
                        or name in server.door.cards
                        or name in run_writes(server)
                    )
                )
            _catalogue(result, names.union(app_changes))
    except (ValueError, McpCallError, httpx.HTTPError, TimeoutError):
        return BufferedDoorReply(502)
    return BufferedDoorReply(status, answer, call_digest, audience, catalogue)


async def _exchange(
    door: DoorServer,
    trust: ssl.SSLContext,
    token: str,
    outbound: bytes,
    protocol: str,
    request_id: JsonValue,
    transport: httpx.AsyncBaseTransport | None,
) -> tuple[int, dict[str, JsonValue] | None]:
    """Send only to the registered URL and buffer one bounded, stateless answer."""
    headers = mcp_headers(token)
    headers.update(
        {
            "MCP-Protocol-Version": protocol,
            "Content-Type": "application/json",
            "Accept-Encoding": "identity",
        }
    )
    async with (
        asyncio.timeout(30),
        httpx.AsyncClient(
            verify=trust, trust_env=False, follow_redirects=False, timeout=30, transport=transport
        ) as http,
        http.stream("POST", door.url, content=outbound, headers=headers) as upstream,
    ):
        status = upstream.status_code
        if "mcp-session-id" in upstream.headers:
            raise ValueError("stateful receiver")
        if status != 200 and not (request_id is None and status in (202, 204)):
            raise ValueError("unexpected receiver response")
        data = await read_bounded_response(upstream, limit=MAX_RESPONSE_BYTES)
        if request_id is None:
            if data:
                raise ValueError("notification response carried content")
            return status, None
        media_type = upstream.headers.get("content-type", "").partition(";")[0].strip().lower()
        return status, _response_envelope(data, media_type, request_id)
