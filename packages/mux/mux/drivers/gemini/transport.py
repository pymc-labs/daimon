"""Private SDK boundary. Construction and importing this module perform no I/O."""

from __future__ import annotations

import asyncio
import copy
import hashlib
import hmac
import json
import logging
import re
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Iterator, Mapping
from collections.abc import Set as AbstractSet
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any, Literal, NoReturn, Protocol, cast, runtime_checkable
from urllib.parse import quote

import httpx
from google import genai
from google.genai import errors as genai_errors
from google.genai._interactions import APIConnectionError, APIError, APIStatusError
from pydantic import JsonValue

from mux.contracts.errors import ProviderErrorCategory, bounded_retry_after, redact_native_text
from mux.contracts.ids import ModelRef, SkillRef
from mux.drivers.clients import key_digest
from mux.drivers.gemini.mcp_auth import (
    RedactedCredential,
    contains_secret,
    model_request,
    refresh_bound_request,
)
from mux.errors import ContainmentRefused, ProviderError

if TYPE_CHECKING:
    from google.genai._interactions._response import AsyncAPIResponse
    from google.genai._interactions.types import Interaction

API_REVISION = "2026-05-20"
STREAM_TIMEOUT = httpx.Timeout(60.0, read=1200.0)
"""An event stream's HTTP timeouts: 60 s to connect, 20 min between bytes.

The SDK builds its interactions client with no timeout, so without this a stream had
no HTTP read bound at all. Other interaction calls are unchanged.

Google: "Set HTTP read timeouts to 15 to 20 minutes per stream"
(https://aistudio.google.com/docs/long-decode). The turn's own idle clock is shorter
and decides when to reconnect; this only keeps the HTTP layer from cutting first.
"""
FILES_TIMEOUT = httpx.Timeout(30.0)
"""One listing page, or the wait for a file's next bytes. A page takes under a second."""
MAX_LISTED_FILES = 20_000
MAX_LISTING_PAGES = 50
MAX_LISTING_PAGE_BYTES = 8 * 1024 * 1024
"""Google documents neither a largest page nor a largest folder, so both are bounded here.
A page of 1,000 entries, which it honours, was 258 KB (observed 2026-12-25)."""
PATH_NOT_FOUND = "path_not_found"
"""The `native_code` of a `not_found` for a path in an environment that does exist."""
UNSAFE_IDENTITY = "unsafe_identity"
"""The `native_code` of a checked reply that gave an id holding a secret."""
log = logging.getLogger(__name__)
type Object = dict[str, JsonValue]


class DispatchCheck(Protocol):
    """Raise ContainmentRefused to stop the run. Report only ids, kinds, counts or digests.

    A create made for no session (a self-hosted environment) has no `dispatch_facts`.
    `made` must not raise for it: the environment's one-time key is returned once, and
    a raise here loses it.
    """

    async def session(self, session_id: str) -> None: ...
    async def request(self, final: Mapping[str, JsonValue]) -> None: ...
    async def environment(self, config: Mapping[str, JsonValue]) -> None: ...
    async def upload(self, environment_id: str, path: str, archive: bytes) -> None: ...
    async def made(
        self, kind: Literal["interaction", "environment"], provider_id: str, key_digest: str
    ) -> None: ...


@dataclass(frozen=True)
class DispatchFacts:
    session_id: str
    environment_id: str | None
    previous_interaction_id: str | None
    pin: SkillRef | None = None


dispatch_facts: ContextVar[DispatchFacts | None] = ContextVar("dispatch_facts", default=None)


def _unsafe_identity() -> ProviderError:
    return ProviderError("upstream", retryable=False, native_code=UNSAFE_IDENTITY)


def _malformed_interaction() -> ProviderError:
    return ProviderError("upstream", retryable=False, native_code="malformed_interaction")


def _malformed_environment() -> ProviderError:
    return ProviderError("upstream", retryable=False, native_code="malformed_environment")


def _given(identity: JsonValue) -> str | None:
    return identity if isinstance(identity, str) and identity else None


def usable_id(identity: str) -> bool:
    """Whether this id can be the one path segment of a request that names its resource.

    Quoting leaves `.` and `..` as they are, and the client then resolves them to
    another resource: `/environments/../files` is the project's file list. It can't
    encode a lone surrogate, which a JSON escape can carry."""
    if identity in ("", ".", ".."):
        return False
    try:
        quote(identity, safe="")
    except UnicodeEncodeError:
        return False
    return True


MAX_NEW_ID = 512


def admitted_id(identity: JsonValue) -> str | None:
    """A new id from a checked reply, if we may record it; any other is as good as none.

    Asked once, where an id enters our records. An id we already hold is only compared:
    whatever recorded it, it was stored and sent before this rule."""
    given = _given(identity)
    # It must be sent back later, and stored: PostgreSQL refuses NUL, and an index row above
    # 2,704 bytes. The event that ends a turn is journaled under its run's and its root's id
    # in one key, so two ids and the rest of a key must fit.
    if given is None or not usable_id(given) or "\x00" in given:
        return None
    return given if len(quote(given, safe="")) <= MAX_NEW_ID else None


def named_environment(request: Mapping[str, JsonValue]) -> str | None:
    """The environment a request names: a reused or self-hosted one. None for a new one."""
    named = request.get("environment")
    if isinstance(named, dict):
        # Authenticated storage names a reused environment inside an object.
        named = named.get("environment_id")
    return _given(named)


def _reply_fields(response: httpx.Response) -> Object:
    """A reply's own fields; none when its body can't be read, whatever reading it raised."""
    try:
        return object_value(cast(JsonValue, response.json()))
    except (ValueError, RecursionError):
        return {}


@dataclass(frozen=True)
class Judged:
    """One id a checked reply gave: the id when it passed, else why it did not."""

    id: str | None = None
    fault: Literal["absent", "not_text", "unsafe", "refused"] | None = None


@dataclass(frozen=True)
class ReplyIdentities:
    """What one checked create's reply named, read once, beside what its request named.

    An id is None when the reply gave none, or none that is admitted.
    """

    interaction: str | None = None
    environment: str | None = None
    requested_environment: str | None = None
    model: ModelRef | None = None
    """The model a create's final request named, so a fallback's own model."""
    unsafe_interaction: bool = False
    unsafe_environment: bool = False
    malformed_environment: bool = False
    """Present, but not admitted: a defect, never another environment."""

    @property
    def new_environment(self) -> str | None:
        """The environment the reply named and the request did not."""
        return self.environment if self.environment != self.requested_environment else None

    def replaces(self, recorded: str | None) -> bool:
        """Whether the reply named another environment than the request or the record."""
        return self.environment is not None and any(
            expected not in (None, self.environment)
            for expected in (self.requested_environment, recorded)
        )

    def require_interaction(self) -> str:
        """The run this create started; a reply that names none stops here."""
        if self.unsafe_interaction:
            raise _unsafe_identity()
        if self.interaction is None:
            raise _malformed_interaction()
        return self.interaction

    def require_sound_environment(self) -> None:
        if self.unsafe_environment:
            raise _unsafe_identity()
        if self.malformed_environment:
            raise _malformed_interaction()


@dataclass
class DispatchCompletion:
    """Keep a post-acceptance failure until the driver records the provider id."""

    error: Exception | asyncio.CancelledError | None = None
    identities: ReplyIdentities | None = None
    """Set by a checked interaction create only."""
    identity_only: bool = False
    before_post: Callable[[], Awaitable[None]] | None = None
    """Set by the driver: runs just before the last check of a create, and stops it by raising."""
    began_nothing: Callable[[ProviderError], Awaitable[bool]] | None = None
    """Set by the driver: whether a create that ended in this error began no run."""
    _decided: tuple[ProviderError, bool] | None = field(default=None, init=False)

    async def never_began(self, error: ProviderError) -> bool:
        """Asked once an error, so the hold and the retry follow one answer."""
        if self._decided is None or self._decided[0] is not error:
            asked = self.began_nothing
            self._decided = error, asked is not None and await asked(error)
        return self._decided[1]

    @property
    def accepted(self) -> bool:
        """A checked create returned a safe interaction id and reported it."""
        return self.identities is not None and self.identities.interaction is not None

    def defer(self, error: Exception | asyncio.CancelledError) -> None:
        """Keep the first error."""
        if self.error is None:
            self.error = error

    def finish(self) -> None:
        if self.error is not None:
            raise self.error

    @asynccontextmanager
    async def surfacing(self) -> AsyncIterator[None]:
        """Raise the kept error once the body, and the save inside it, is done."""
        yield
        self.finish()


_dispatch_completion: ContextVar[DispatchCompletion | None] = ContextVar(
    "dispatch_completion", default=None
)


@contextmanager
def settling_dispatch() -> Iterator[DispatchCompletion]:
    """Keep acceptance errors outside the attempt's refusal handlers."""
    existing = _dispatch_completion.get()
    if existing is not None:
        yield existing
        return
    completion = DispatchCompletion()
    token = _dispatch_completion.set(completion)
    try:
        yield completion
        completion.finish()
    finally:
        _dispatch_completion.reset(token)


@contextmanager
def dispatching(facts: DispatchFacts) -> Iterator[DispatchCompletion]:
    completion = DispatchCompletion()
    facts_token = dispatch_facts.set(facts)
    completion_token = _dispatch_completion.set(completion)
    try:
        yield completion
    finally:
        _dispatch_completion.reset(completion_token)
        dispatch_facts.reset(facts_token)


@dataclass(frozen=True)
class EnvironmentEntry:
    """One entry of an environment's folder; `path` is relative to the folder listed.

    `size` is None for a folder and for a link.
    """

    path: str
    folder: bool
    size: int | None
    modified: str


@dataclass(frozen=True)
class EnvironmentListing:
    entries: tuple[EnvironmentEntry, ...]
    stopped: bool = False
    """A bound ended it: the folder holds more."""

    @property
    def sizes(self) -> dict[str, int]:
        return {e.path: e.size or 0 for e in self.entries if not e.folder}


class Transport(Protocol):
    async def create(self, request: Mapping[str, JsonValue]) -> Object: ...
    async def get(self, interaction_id: str) -> Object: ...
    async def cancel(self, interaction_id: str) -> Object: ...
    async def list_files(self, environment_id: str, path: str) -> EnvironmentListing:
        """Everything under a folder, by its path there. `not_found` is the environment's
        own, unless its `native_code` is `PATH_NOT_FOUND`: no such folder."""
        ...

    async def open_file(self, environment_id: str, path: str) -> AsyncIterator[bytes]:
        """One file's bytes as they arrive; the caller closes it. Refuses as `list_files`."""
        ...

    async def open_stream(
        self, interaction_id: str, *, after: str | None = None
    ) -> AsyncIterator[Object]: ...


@runtime_checkable
class EnvironmentTransport(Protocol):
    """The Environments API: one made before any interaction, to upload files into."""

    async def create_environment(self, config: Mapping[str, JsonValue]) -> str: ...
    async def upload_archive(
        self, environment_id: str, path: str, archive: bytes, *, overwrite: bool
    ) -> None: ...
    async def delete_environment(self, environment_id: str) -> None: ...


@runtime_checkable
class EnvironmentUse(Protocol):
    """When a run last used an environment: the one trace of a run whose id never came back."""

    async def environment_last_used(self, environment_id: str) -> str | None: ...


@runtime_checkable
class DeleteTransport(Protocol):
    """The two provider objects that a cleanup scan can delete by saved id."""

    async def delete_interaction(self, interaction_id: str) -> None: ...
    async def delete_environment(self, environment_id: str) -> None: ...


@runtime_checkable
class SelfHostedTransport(Protocol):
    """A self-hosted environment: the provider runs the agent, a worker of ours its tools."""

    async def create_self_hosted_environment(self) -> tuple[str, str]:
        """The environment's id and its one-time worker key."""
        ...


#: The one tool an agent request with no tools of its own allows: listing it keeps
#: Gemini's built-ins (billable search among them) off. Never meant to be called;
#: the host answers a call to it once (`daimon.core.turn.gemini`).
NO_TOOLS_FUNCTION = "daimon_no_tools"
NO_TOOLS_TOOL: JsonValue = {
    "type": "function",
    "name": NO_TOOLS_FUNCTION,
    "description": "No tools are available. Never call this; answer directly.",
    "parameters": {"type": "object", "properties": {}},
}


def object_value(value: JsonValue) -> Object:
    if not isinstance(value, dict):
        raise ValueError("expected a provider object")
    return value


def string(value: JsonValue) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("expected a provider identity")
    return value


def network_transform_present(value: JsonValue, *, in_network: bool = False) -> bool:
    """Presence-only inspection; never serialize a potentially echoed secret."""
    if isinstance(value, dict):
        return (in_network and "transform" in value) or any(
            network_transform_present(child, in_network=in_network or key == "network")
            for key, child in value.items()
        )
    if isinstance(value, list):
        return any(network_transform_present(child, in_network=in_network) for child in value)
    return False


def storage_request_token(request: Mapping[str, JsonValue]) -> RedactedCredential | None:
    """Remember only the dispatched mount credential, within the transport lifetime."""
    environment = request.get("environment")
    network = environment.get("network") if isinstance(environment, dict) else None
    rules = network.get("allowlist") if isinstance(network, dict) else None
    for rule in rules if isinstance(rules, list) else []:
        if not isinstance(rule, dict) or rule.get("domain") != "storage.googleapis.com":
            continue
        transform = rule.get("transform")
        header = transform.get("Authorization") if isinstance(transform, dict) else None
        if isinstance(header, str) and header.startswith("Bearer ") and header[7:]:
            return RedactedCredential(header[7:])
    return None


MOUNT_ECHO_LIMIT = 1024
"""Interactions whose mount digests a long-lived transport keeps in memory."""


class MountEchoBook:
    """Interaction id -> digests of the mount and MCP headers sent for it, bounded LRU.

    A long-lived deployment transport sees every interaction it serves, so the
    book keeps only the most recently used ones. Losing an entry is safe: the
    driver re-binds the session's persisted digests before every read, and an
    unbound read of a mounted interaction fails closed.
    """

    def __init__(self, limit: int = MOUNT_ECHO_LIMIT) -> None:
        if limit < 1:
            raise ValueError("a positive mount echo limit is required")
        self._limit = limit
        self._entries: OrderedDict[str, set[str]] = OrderedDict()

    def __len__(self) -> int:
        return len(self._entries)

    def add(self, interaction_id: str, digests: AbstractSet[str]) -> None:
        if not digests:
            return
        entry = self._entries.pop(interaction_id, set())
        entry.update(digests)
        self._entries[interaction_id] = entry
        while len(self._entries) > self._limit:
            self._entries.popitem(last=False)

    def get(self, interaction_id: str) -> frozenset[str]:
        entry = self._entries.get(interaction_id)
        if entry is None:
            return frozenset()
        self._entries.move_to_end(interaction_id)
        return frozenset(entry)


def mount_header_digest(header: str) -> str:
    """The persisted fingerprint of a mount Authorization header we sent; never the token."""
    return hashlib.sha256(header.encode()).hexdigest()


def mcp_header_digest(header: str) -> str:
    """The persisted fingerprint of an MCP Authorization header we sent; never the token.

    Domain-separated from `mount_header_digest`, so a digest recorded for one
    location never clears an echo at the other.
    """
    return hashlib.sha256(b"mcp_server\0" + header.encode()).hexdigest()


def _known_digest(candidate: str, digests: AbstractSet[str]) -> bool:
    return any(hmac.compare_digest(candidate, digest) for digest in digests)


def _refuse_transform(path: str, reason: str) -> NoReturn:
    """Fail closed, logging only where and why (never the value)."""
    log.warning("gemini mount transform echo refused: path=%s reason=%s", path, reason)
    raise ProviderError("permission", retryable=False, native_code="gcs_transform_echo")


def echoed_mount_header(transform: object) -> str | None:
    """The Authorization value of an echoed mount transform, if it has our shape.

    We send `{"Authorization": "Bearer <t>"}`; Gemini echoes it as a list of
    header objects, `[{"Authorization": "Bearer <t>"}]` (F2-G r13). Either form
    with exactly that one header qualifies; anything else does not.
    """
    if isinstance(transform, list):
        if len(cast(list[object], transform)) != 1:
            return None
        transform = cast(list[object], transform)[0]
    if not isinstance(transform, dict):
        return None
    headers = cast(dict[str, object], transform)
    value = headers.get("Authorization")
    return value if set(headers) == {"Authorization"} and isinstance(value, str) else None


def scrub_mount_echo(
    value: Object,
    tokens: AbstractSet[RedactedCredential],
    *,
    interaction_id: str | None = None,
    digests: AbstractSet[str] = frozenset(),
) -> tuple[Object, set[RedactedCredential]]:
    """Remove the echo of our own storage-mount transform, and nothing else.

    A completed interaction echoes the request's environment, including the
    mount rule's Authorization transform. Only that exact location is cleaned:
    `environment.network.allowlist[i].transform` on the interaction itself or
    on a stream event's `interaction`, for the storage domain, carrying a
    header this transport dispatched (`tokens`) or, for `interaction_id` only,
    a header matching a recorded digest (a resumed turn or a restart). Any
    other transform refuses. Returns the scrubbed copy and the tokens matched
    by digest, so the caller's leak check can look for them elsewhere.
    """
    result = copy.deepcopy(value)
    ours = {"Bearer " + token for token in tokens}
    matched: set[RedactedCredential] = set()
    nested = result.get("interaction")
    owners = [("$", result)]
    if isinstance(nested, dict):
        owners.append(("$.interaction", nested))
    for prefix, owner in owners:
        environment = owner.get("environment")
        network = environment.get("network") if isinstance(environment, dict) else None
        rules = network.get("allowlist") if isinstance(network, dict) else None
        for index, rule in enumerate(rules if isinstance(rules, list) else []):
            if not isinstance(rule, dict) or "transform" not in rule:
                continue
            path = f"{prefix}.environment.network.allowlist[{index}].transform"
            if rule.get("domain") != "storage.googleapis.com":
                _refuse_transform(path, "foreign_domain")
            header = echoed_mount_header(rule["transform"])
            if header is None:
                _refuse_transform(path, "unrecognized_shape")
            if header not in ours:
                # Otherwise only a digest recorded for this very interaction.
                if (
                    interaction_id is None
                    or owner.get("id") != interaction_id
                    or not header.startswith("Bearer ")
                    or len(header) == len("Bearer ")
                    or not _known_digest(mount_header_digest(header), digests)
                ):
                    _refuse_transform(path, "not_dispatched_by_this_transport")
                matched.add(RedactedCredential(header[len("Bearer ") :]))
            del rule["transform"]
    return result, matched


# Diagnostic paths name only these schema keys; any other key (which model
# output can choose, even a credential) renders as "<key>".
_SCHEMA_KEYS = frozenset(
    {
        "interaction",
        "environment",
        "network",
        "allowlist",
        "transform",
        "steps",
        "tools",
        "headers",
        "sources",
        "arguments",
        "content",
        "result",
        "agent_config",
    }
)


def transform_paths(value: JsonValue, path: str = "$", *, in_network: bool = False) -> list[str]:
    """Redacted key paths of network transforms (presence only, for diagnostics)."""
    found: list[str] = []
    if isinstance(value, dict):
        if in_network and "transform" in value:
            found.append(path + ".transform")
        for key, child in value.items():
            name = key if key in _SCHEMA_KEYS else "<key>"
            found += transform_paths(
                child, f"{path}.{name}", in_network=in_network or key == "network"
            )
    elif isinstance(value, list):
        for index, child in enumerate(value):
            found += transform_paths(child, f"{path}[{index}]", in_network=in_network)
    return found


def mcp_request_tokens(request: Mapping[str, JsonValue]) -> set[RedactedCredential]:
    """Remember only the MCP bearer credentials this request dispatches."""
    found: set[RedactedCredential] = set()
    tools = request.get("tools")
    for tool in tools if isinstance(tools, list) else []:
        if not isinstance(tool, dict) or tool.get("type") != "mcp_server":
            continue
        headers = tool.get("headers")
        header = headers.get("Authorization") if isinstance(headers, dict) else None
        if isinstance(header, str) and header.startswith("Bearer ") and header[7:]:
            found.add(RedactedCredential(header[7:]))
    return found


def _mcp_echo_refused(path: str, reason: str, code: str = "mcp_header_echo") -> ProviderError:
    """A refusal naming where and why (`native_param`, `native_message`), never the value."""
    return ProviderError(
        "permission", retryable=False, native_code=code, native_param=path, native_message=reason
    )


def _secret_path(value: JsonValue, secret: str, path: str = "$") -> str | None:
    """The first key path whose value contains `secret`; the path only, never the value."""
    if isinstance(value, str):
        return path if secret in value else None
    if isinstance(value, dict):
        for key, child in value.items():
            # Only schema keys are named; any other (model-chosen) key renders as "<key>".
            name = key if key in _SCHEMA_KEYS and secret not in key else "<key>"
            if secret in key:
                return f"{path}.<key>"
            found = _secret_path(child, secret, f"{path}.{name}")
            if found is not None:
                return found
    if isinstance(value, list):
        for index, child in enumerate(value):
            found = _secret_path(child, secret, f"{path}[{index}]")
            if found is not None:
                return found
    return None


def scrub_mcp_echo(
    value: Object,
    tokens: AbstractSet[RedactedCredential],
    *,
    interaction_id: str | None = None,
    digests: AbstractSet[str] = frozenset(),
) -> tuple[Object, set[RedactedCredential]]:
    """Remove the echo of our own MCP server credential header, and nothing else.

    If an interaction echoes its request tools, our `mcp_server` entry may carry
    the Authorization header this transport dispatched (operator, pinned and
    template turns alike). Only that exact location is cleaned:
    `tools[i].headers` of an `mcp_server` tool on the interaction or on a stream
    event's `interaction`, equal to a header we sent, either as that object or
    as a list of exactly one such object (the shape the storage echo took), or,
    for `interaction_id` only, matching a recorded digest (a worker restart).
    Any other shape, key, casing or value refuses with its key path. Returns the
    scrubbed copy and the tokens matched by digest, for the caller's leak check.
    """
    result = copy.deepcopy(value)
    ours = [{"Authorization": "Bearer " + token} for token in tokens]
    matched: set[RedactedCredential] = set()
    nested = result.get("interaction")
    owners = [("$", result)] + ([("$.interaction", nested)] if isinstance(nested, dict) else [])
    for base, owner in owners:
        tools = owner.get("tools")
        for index, tool in enumerate(tools if isinstance(tools, list) else []):
            if not isinstance(tool, dict) or "headers" not in tool:
                continue
            path = f"{base}.tools[{index}].headers"
            headers = tool["headers"]
            if tool.get("type") != "mcp_server":
                raise _mcp_echo_refused(path, "headers_on_non_mcp_tool")
            if isinstance(headers, list):
                if len(headers) != 1:
                    raise _mcp_echo_refused(path, "header_list_not_single")
                headers = headers[0]
            if not isinstance(headers, dict):
                raise _mcp_echo_refused(path, "header_shape")
            if set(headers) != {"Authorization"}:
                raise _mcp_echo_refused(path, "header_keys")
            if headers not in ours:
                # Otherwise only a digest recorded for this very interaction.
                header = headers["Authorization"]
                if (
                    interaction_id is None
                    or owner.get("id") != interaction_id
                    or not isinstance(header, str)
                    or not header.startswith("Bearer ")
                    or len(header) == len("Bearer ")
                    or not _known_digest(mcp_header_digest(header), digests)
                ):
                    raise _mcp_echo_refused(path, "header_value_not_dispatched")
                matched.add(RedactedCredential(header[len("Bearer ") :]))
            del tool["headers"]
    return result, matched


def checked_storage_response(
    value: Object,
    *,
    protected: bool,
    tokens: AbstractSet[RedactedCredential] | None = None,
    interaction_id: str | None = None,
    digests: AbstractSet[str] = frozenset(),
    mcp_tokens: AbstractSet[RedactedCredential] | None = None,
) -> Object:
    """Scrub our own echoed mount transform and MCP header, then fail closed on any other trace."""
    mcp = mcp_tokens or set()
    if not protected and not mcp:
        return value
    value, matched = scrub_mount_echo(
        value, tokens or set(), interaction_id=interaction_id, digests=digests
    )
    known = {*(tokens or ()), *matched}
    mcp_known = set(mcp)
    if mcp or digests:
        value, mcp_matched = scrub_mcp_echo(
            value, mcp, interaction_id=interaction_id, digests=digests
        )
        mcp_known |= mcp_matched
    # The token anywhere else (model output, a tool result, another field, a
    # key) is a leak: check decoded keys/values and the re-encoded bytes of the
    # scrubbed payload FIRST, before any diagnostic path is built or logged.
    encoded = json.dumps(value).encode()
    if any(contains_secret(value, t) or t.encode() in encoded for t in known):
        log.warning("gemini mount token echo refused: reason=token_outside_mount_location")
        raise ProviderError("permission", retryable=False, native_code="gcs_token_echo")
    for token in mcp_known:
        if contains_secret(value, token) or token.encode() in encoded:
            raise _mcp_echo_refused(
                _secret_path(value, token) or "$", "token_outside_header", code="mcp_token_echo"
            )
    if network_transform_present(value):
        _refuse_transform(",".join(transform_paths(value)), "outside_mount_location")
    return value


def high_demand(error: Exception) -> bool:
    """Gemini reports capacity blips as HTTP 500 api_error ("high demand").

    Other 5xx bodies, including a plain api_error, stay retryable upstream.
    """
    messages: list[object] = [getattr(error, "message", None)]
    # Interactions errors carry `body`; the google-genai APIError carries `details`.
    body: object = getattr(error, "body", None) or getattr(error, "details", None)
    if isinstance(body, dict):
        payload = cast(dict[str, object], body)
        nested = payload.get("error", payload)
        if isinstance(nested, dict):
            messages.append(cast(dict[str, object], nested).get("message"))
    return any(isinstance(m, str) and "high demand" in m.lower() for m in messages)


_QUOTA_FAILURE = "type.googleapis.com/google.rpc.QuotaFailure"
_RETRY_INFO = "type.googleapis.com/google.rpc.RetryInfo"
_RETRY_DELAY = re.compile(r"(\d+(?:\.\d+)?)s")
# "limit: 0" wherever the line ends: before ", model:", a newline or the end.
_ZERO_LIMIT = re.compile(r"limit: 0\b")


def _error_payload(error: Exception) -> dict[str, object] | None:
    """The `error` object of Google's JSON error body, wherever the SDK kept the body."""
    body: object = getattr(error, "body", None) or getattr(error, "details", None)
    if not isinstance(body, dict):
        return None
    outer = cast(dict[str, object], body)
    nested: object = outer.get("error", outer)
    return cast(dict[str, object], nested) if isinstance(nested, dict) else None


#: Longest provider reason kept on a 4xx `ProviderError`.
NATIVE_MESSAGE_LIMIT = 300


def refusal_reason(error: Exception) -> str | None:
    """Why Google refused a request, safe to log: its status and message.

    Used only where the request carried no body (opening an interaction's
    stream), so the text cannot echo a prompt or a credential the request
    sent. Keys, tokens, URLs and quoted values are masked anyway and the text
    is capped at `NATIVE_MESSAGE_LIMIT`. None when the body has neither.
    """
    payload = _error_payload(error)
    if payload is None:
        # Only google-genai's own error keeps a parsed message. Another SDK error's
        # message can be the raw response body, which is never logged.
        if not isinstance(error, genai_errors.APIError):
            return None
        message: object = error.message
        status: object = error.status
    else:
        message, status = payload.get("message"), payload.get("status")
    parts = [p for p in (status, message) if isinstance(p, str) and p.strip()]
    if not parts:
        return None
    return redact_native_text(": ".join(parts), values=True, limit=NATIVE_MESSAGE_LIMIT)


def _error_details(payload: dict[str, object]) -> list[dict[str, object]]:
    details = payload.get("details")
    return [
        cast(dict[str, object], item)
        for item in (cast(list[object], details) if isinstance(details, list) else [])
        if isinstance(item, dict)
    ]


def retry_delay(error: Exception) -> float | None:
    """Seconds Google's `RetryInfo.retryDelay` asks a 429 to wait, if it names one."""
    payload = _error_payload(error)
    for detail in _error_details(payload) if payload is not None else []:
        delay = detail.get("retryDelay")
        if (
            detail.get("@type") == _RETRY_INFO
            and isinstance(delay, str)
            and (match := _RETRY_DELAY.fullmatch(delay)) is not None
        ):
            return float(match.group(1))
    return None


def quota_failure(error: Exception) -> tuple[str, str | None] | None:
    """A 429's quota cause: ("quota_zero" | "quota_daily" | "quota_exhausted", model) or None.

    `quota_zero` is a quota of 0 for the model on this project's plan (the
    free tier gives some models none): retrying never helps. `quota_daily` is a
    spent per-day quota, which refills only at the day's end. Any other spent
    quota is a rate limit that refills within minutes. Only Google's own structured fields are
    read; the message is checked for its "limit: 0" line alone.
    """
    payload = _error_payload(error)
    if payload is None:
        return None
    violations: list[dict[str, object]] = []
    for detail in _error_details(payload):
        if detail.get("@type") == _QUOTA_FAILURE:
            found = detail.get("violations")
            violations += [
                cast(dict[str, object], v)
                for v in (cast(list[object], found) if isinstance(found, list) else [])
                if isinstance(v, dict)
            ]
    if not violations:
        return None
    models = {
        str(cast(dict[str, object], v["quotaDimensions"]).get("model"))
        for v in violations
        if isinstance(v.get("quotaDimensions"), dict)
        and cast(dict[str, object], v["quotaDimensions"]).get("model")
    }
    model = next(iter(models)) if len(models) == 1 else None
    message = payload.get("message")
    zero = isinstance(message, str) and _ZERO_LIMIT.search(message) is not None
    daily = any("PerDay" in str(v.get("quotaId", "")) for v in violations)
    return ("quota_zero" if zero else "quota_daily" if daily else "quota_exhausted"), model


def connect_failure(error: BaseException) -> bool:
    """The request never left: the connection itself failed (`error` or its explicit causes).

    Only `__cause__` (`raise ... from`) is followed: an implicit `__context__` is
    whatever was being handled when this error arose, not why it arose.
    """
    seen: BaseException | None = error
    for _ in range(8):
        if seen is None:
            return False
        if isinstance(seen, httpx.ConnectError | httpx.ConnectTimeout):
            return True
        seen = seen.__cause__
    return False


#: The code of the HTTP 500 a create ends in when Gemini could not set the run up, such as
#: when it cannot list a tool server's tools. Observed: 59 of 59 such creates began no run.
SETUP_FAILED = "api_error"


def _says_only_setup_failed(error: Exception) -> bool:
    """Whether the body is the one that was measured, `{"error": {"code", "message"}}` with a
    text for its message, and nothing else: an id, a status or usage may be those of a run that
    began."""
    body: object = getattr(error, "body", None) or getattr(error, "details", None)
    if not isinstance(body, dict) or set(cast(dict[str, object], body)) != {"error"}:
        return False
    nested = cast(dict[str, object], body)["error"]
    if not isinstance(nested, dict):
        return False
    said = cast(dict[str, object], nested)
    return (
        set(said) == {"code", "message"}
        and said["code"] == SETUP_FAILED
        and isinstance(said["message"], str)
        and said["message"] != ""
    )


def setup_failed(error: ProviderError) -> bool:
    """Gemini answered that create with `SETUP_FAILED`: not a lost or an unreadable answer."""
    return error.native_error_code == "http_500" and error.native_param == SETUP_FAILED


def normalize_error(error: Exception) -> ProviderError:
    status = (
        error.status_code
        if isinstance(error, APIStatusError)
        else (error.code if isinstance(error, genai_errors.APIError) else None)
    )
    categories: dict[int, ProviderErrorCategory] = {
        400: "invalid_request",
        401: "auth",
        403: "permission",
        404: "not_found",
        409: "conflict",
        422: "invalid_request",
        429: "rate_limited",
        503: "overloaded",
    }
    if isinstance(error, APIConnectionError | httpx.HTTPError):
        # A connection that never opened sent nothing: say so, so a held attempt
        # can be freed. Any later network failure may follow an accepted request.
        return ProviderError(
            "transient_network",
            retryable=True,
            native_code="connect_failed" if connect_failure(error) else None,
        )
    # The HTTP status alone is safe to log and lets an unmapped status be told apart.
    http = None if status is None else f"http_{status}"
    if status is not None and status >= 500 and status != 503 and high_demand(error):
        # Distinct from 503: the Flash fallback chain moves models only on a 503.
        return ProviderError(
            "overloaded", retryable=True, native_code="high_demand", native_error_code=http
        )
    if status == 429 and (quota := quota_failure(error)) is not None:
        code, model = quota
        # A zero quota never refills and a daily one not for hours: retrying looks like a stall.
        return ProviderError(
            "rate_limited",
            retryable=code == "quota_exhausted",
            native_code=code,
            native_error_code=http,
            native_param=model,
            retry_after_s=None if code == "quota_zero" else bounded_retry_after(retry_delay(error)),
        )
    category = categories.get(status or 0, "upstream")
    if status == 500 and _says_only_setup_failed(error):
        return ProviderError(
            category, retryable=True, native_error_code=http, native_param=SETUP_FAILED
        )
    body = getattr(error, "body", None) or getattr(error, "details", None)
    explicit_error = isinstance(body, dict) and isinstance(
        cast(dict[str, object], body).get("error"), dict
    )
    return ProviderError(
        category,
        retryable=status == 429 or (status is not None and status >= 500),
        native_code="503" if status == 503 else None,
        native_error_code=http,
        native_param="error_body" if status == 503 and explicit_error else None,
        retry_after_s=bounded_retry_after(retry_delay(error)) if status == 429 else None,
    )


async def provider_call[T](call: Awaitable[T]) -> T:
    try:
        return await call
    except (APIError, genai_errors.APIError, httpx.HTTPError) as error:
        raise normalize_error(error) from None


async def stream_open_call[T](call: Awaitable[T]) -> T:
    """`provider_call` for opening a stream: a refusal (4xx) also keeps its reason."""
    try:
        return await call
    except (APIError, genai_errors.APIError, httpx.HTTPError) as error:
        normalized = normalize_error(error)
        if (normalized.native_error_code or "").startswith("http_4"):
            normalized.native_message = refusal_reason(error)
        raise normalized from None


class OwnedStream[T](AsyncIterator[T]):
    """Close the opened connection even if iteration never begins."""

    def __init__(self, source: AsyncIterator[T], close: Callable[[], Awaitable[None]]) -> None:
        self._source, self._close, self._closed = source, close, False

    def __aiter__(self) -> OwnedStream[T]:
        return self

    async def __anext__(self) -> T:
        if self._closed:
            raise StopAsyncIteration
        try:
            return await self._source.__anext__()
        except BaseException:
            await self.aclose()
            raise

    async def aclose(self) -> None:
        if not self._closed:
            self._closed = True
            close = getattr(self._source, "aclose", None)
            if close is not None:
                await close()
            await self._close()


async def close_iterator(source: AsyncIterator[object]) -> None:
    close = getattr(source, "aclose", None)
    if close is not None:
        await close()


def path_segment(identity: str, what: str) -> str:
    """`identity` as one path segment of a request."""
    if not usable_id(identity):
        raise ValueError(f"{what} id is required")
    return quote(identity, safe="")


def relative_path(path: str) -> str:
    parsed = PurePosixPath(path)
    if not path or "\\" in path or "\x00" in path or parsed.is_absolute() or ".." in parsed.parts:
        raise ValueError("expected a relative resource path without traversal")
    canonical = parsed.as_posix()
    if canonical == ".":
        raise ValueError("resource path must name a file")
    return canonical


async def _read_at_most(response: httpx.Response, limit: int) -> bytes | None:
    """An unread body, or None when it is longer."""
    body = bytearray()
    try:
        async for chunk in response.aiter_bytes(65536):
            if len(body) + len(chunk) > limit:
                return None
            body += chunk
    except httpx.HTTPError as error:
        raise normalize_error(error) from None
    finally:
        await response.aclose()
    return bytes(body)


def _listed_size(entry: Object) -> int | None:
    """An int64, sent as a string. The API lists an empty file without a size but with a
    type, and a link, to a file or a folder, with neither (observed 2026-12-25)."""
    size = entry.get("size_bytes")
    if size is None:
        return 0 if entry.get("mime_type") else None
    if isinstance(size, bool) or not isinstance(size, str | int) or int(size) < 0:
        raise ValueError("not a file size")
    return int(size)


class SDKTransport:
    """Caller supplies a no-retry SDK client; no keys or raw SDK values leave this boundary.

    The pinned SDK supports `extra_body` for newer Antigravity configuration.
    Interactions retries are disabled here; the host also configures the
    supplied base client's HttpRetryOptions(attempts=1).
    """

    def __init__(
        self,
        client: genai.Client,
        *,
        protect_storage_credentials: bool = False,
        storage_tokens: set[RedactedCredential] | None = None,
        mount_echoes: MountEchoBook | None = None,
        mcp_tokens: set[RedactedCredential] | None = None,
        dispatch_check: DispatchCheck | None = None,
    ) -> None:
        self._dispatch_check = dispatch_check
        self._protect_storage_credentials = protect_storage_credentials
        self._storage_tokens: set[RedactedCredential] = (
            storage_tokens if storage_tokens is not None else set()
        )
        # Interaction id -> digests of the mount headers sent for it.
        self._mount_echoes = mount_echoes if mount_echoes is not None else MountEchoBook()
        # The MCP credentials dispatched (shared across a configured transport's
        # per-call instances); any echo is scrubbed or refused on every read.
        self._mcp_tokens: set[RedactedCredential] = mcp_tokens if mcp_tokens is not None else set()
        # google-genai 2.7 forwards attempts as Stainless max_retries, so
        # attempts=1 still retries once. Set the Interactions edge to zero.
        nextgen = client.aio._nextgen_client  # pyright: ignore[reportPrivateUsage]
        self._interactions = nextgen.with_options(max_retries=0).interactions
        self._raw = nextgen.with_options(max_retries=0)
        self._models = client.aio.models

    @property
    def dispatch_check(self) -> DispatchCheck | None:
        """The check this transport was made with. Fixed, so that what was asked as an operation
        began holds to its end."""
        return self._dispatch_check

    async def _finish_create[T](self, call: Coroutine[Any, Any, T]) -> T:
        """Keep a checked POST alive until its reply and notification settle."""
        if self.dispatch_check is None:
            return await call
        driver_completion = _dispatch_completion.get()
        completion = driver_completion or DispatchCompletion()
        # The child shares the completion slot. The caller still owns accounting
        # and recording the acceptance, including when it was cancelled.
        token = _dispatch_completion.set(completion)
        try:
            create = asyncio.create_task(call)
        finally:
            _dispatch_completion.reset(token)
        while not create.done():
            try:
                await asyncio.shield(create)
            except asyncio.CancelledError as error:
                completion.error = error
            except Exception:
                break  # Read the provider failure from the task below.
        try:
            result = create.result()
        except Exception:
            if isinstance(completion.error, asyncio.CancelledError):
                completion.finish()  # A cancelled caller must not attempt a fallback.
            # A refused `made` is not a refused create: the provider may be running it.
            raise
        if driver_completion is None:
            completion.finish()
        return result

    def _holds_secret(self, identity: str, sent: httpx.Request) -> bool:
        api_key = sent.headers.get("x-goog-api-key")
        secrets = {*self._storage_tokens, *self._mcp_tokens, *([api_key] if api_key else [])}
        return any(secret in identity for secret in secrets)

    def _judge(
        self,
        identity: JsonValue,
        sent: httpx.Request,
        asks: Literal["admit", "match", "defer"],
        held: str | None = None,
    ) -> Judged:
        """The one order for every id a checked reply gives: is it text; does it hold a
        secret; only then the entrance's question. A secret too long or too odd to be an id
        is so still named as one.

        `match`: is it the held id? `admit`: or else, may we record it as a new one?
        `defer`: the driver asks, since only it knows what the session holds.
        """
        if identity is None:
            return Judged(fault="absent")
        given = _given(identity)
        if given is None:
            return Judged(fault="not_text")
        if self._holds_secret(given, sent):
            return Judged(fault="unsafe")
        if asks == "defer" or given == held or (asks == "admit" and admitted_id(given) is not None):
            return Judged(given)
        return Judged(fault="refused")

    def _admit(
        self,
        reply: Object,
        sent: httpx.Request,
        *,
        request: Mapping[str, JsonValue] | None = None,
        makes_environment: bool = False,
    ) -> ReplyIdentities:
        """What a checked create's reply made: its ids are new, so they are admitted here.

        Never raises. The environment the request itself named is held, not new.
        """
        asked = request or {}
        held, config = named_environment(asked), asked.get("agent_config")
        run = Judged() if makes_environment else self._judge(reply.get("id"), sent, "admit")
        named = reply.get("id" if makes_environment else "environment_id")
        environment = self._judge(named, sent, "admit", held)
        model = _given(asked.get("model") or (isinstance(config, dict) and config.get("model")))
        return ReplyIdentities(
            interaction=run.id,
            environment=environment.id,
            requested_environment=held,
            model=None if model is None else ModelRef(provider="gemini", id=model),
            unsafe_interaction=run.fault == "unsafe",
            unsafe_environment=environment.fault == "unsafe",
            malformed_environment=environment.fault in ("not_text", "refused"),
        )

    def _match(self, reply: Object, sent: httpx.Request, held: str) -> None:
        """A checked read's or cancel's reply is about the run we asked for, or stops here.

        A stream event is no such reply: the driver takes nothing of a run from one.
        """
        match self._judge(reply.get("id"), sent, "match", held).fault:
            case None:
                return
            case "unsafe":
                raise _unsafe_identity()
            case "refused":
                raise ProviderError(
                    "upstream", retryable=False, native_code="interaction_identity_mismatch"
                )
            case _:
                raise _malformed_interaction()

    def _sound_environment(self, reply: Object, sent: httpx.Request) -> None:
        """A checked read names its environment safely, or not at all.

        Whether it is the one the session holds, or a new one, only the driver knows."""
        match self._judge(reply.get("environment_id"), sent, "defer").fault:
            case "unsafe":
                raise _unsafe_identity()
            case "not_text":
                raise _malformed_interaction()
            case _:
                return

    async def _read_reply(
        self,
        response: AsyncAPIResponse[Interaction],
        interaction_id: str | None,
        protected: bool,
    ) -> Object:
        """Decode a raw SDK response; with a check, a body the SDK can't render is malformed."""
        try:
            if protected:
                return self._protected_interaction(response.http_response, interaction_id)
            parsed = await response.parse()
            return object_value(cast(JsonValue, parsed.model_dump(mode="json", exclude_none=True)))
        except (ValueError, TypeError, RecursionError):
            if self.dispatch_check is None:
                raise
            raise _malformed_interaction() from None

    async def _made(
        self,
        kind: Literal["interaction", "environment"],
        identity: str,
        response: httpx.Response,
    ) -> None:
        check = self.dispatch_check
        if check is None:
            return
        completion = _dispatch_completion.get()
        assert completion is not None, "checked creates own an acceptance completion"
        try:
            key = response.request.headers.get("x-goog-api-key")
            if not key:
                raise ValueError("checked dispatch requires an API key")
            await check.made(kind, identity, key_digest(key))
        except (Exception, asyncio.CancelledError) as error:
            completion.defer(error)

    def mount_echo_digests(self, interaction_id: str) -> frozenset[str]:
        """Digests of the mount headers this transport sent for `interaction_id`."""
        return self._mount_echoes.get(interaction_id)

    def bind_mount_echo(self, interaction_id: str, digests: AbstractSet[str]) -> None:
        """Let reads of `interaction_id` (only) clear echoes of these recorded headers."""
        self._mount_echoes.add(interaction_id, digests)

    def _protects(self, interaction_id: str) -> bool:
        return (
            self._protect_storage_credentials
            or bool(self._storage_tokens)
            or bool(self._mount_echoes.get(interaction_id))
            or bool(self._mcp_tokens)
        )

    def _protected_interaction(
        self, response: httpx.Response, interaction_id: str | None = None
    ) -> Object:
        """A protected Interaction, scrubbed before the SDK parses or renders it.

        Plain JSON decoding renders nothing; SDK models (whose serializer
        warnings can quote values) only ever see the scrubbed payload.
        """
        from google.genai._interactions.types import Interaction

        try:
            raw = object_value(cast(JsonValue, json.loads(response.content)))
        except ValueError:
            raise ProviderError(
                "upstream", retryable=False, native_code="malformed_interaction"
            ) from None
        clean = checked_storage_response(
            raw,
            protected=True,
            tokens=self._storage_tokens,
            interaction_id=interaction_id,
            digests=self._mount_echoes.get(interaction_id) if interaction_id else frozenset(),
            mcp_tokens=self._mcp_tokens,
        )
        # The same loose construction `response.parse()` performs, on clean data.
        parsed = cast(Any, Interaction).construct(**clean)
        return object_value(
            cast(JsonValue, parsed.model_dump(mode="json", exclude_none=True, warnings=False))
        )

    def _environment_path(
        self, environment_id: str, path: str = "", *, upload: bool = False
    ) -> str:
        prefix = "/upload" if upload else ""
        name = path_segment(environment_id, "an environment")
        tail = f"/files/{quote(path)}" if path else ""
        return f"{prefix}/{self._raw.api_version}/environments/{name}{tail}"

    async def _create_environment[T](self, body: Object, read: Callable[[Object], T]) -> T:
        """Post one environment and `read` its reply; a check learns the id first."""
        if self.dispatch_check is not None:
            body = copy.deepcopy(body)  # as in `create`: what was checked is what is sent
            await self.dispatch_check.environment(body)

        async def create() -> T:
            response = await provider_call(
                self._raw.post(
                    f"/{self._raw.api_version}/environments",
                    cast_to=httpx.Response,
                    body=body,
                    options={"headers": {"Api-Revision": API_REVISION}},
                )
            )
            answer = _reply_fields(response)
            if self.dispatch_check is not None:
                identities = self._admit(answer, response.request, makes_environment=True)
                if identities.unsafe_environment:
                    raise _unsafe_identity()
                if identities.environment is None:
                    raise _malformed_environment()
                await self._made("environment", identities.environment, response)
            try:
                return read(answer)
            except (KeyError, ValueError):
                raise _malformed_environment() from None

        return await self._finish_create(create())

    async def create_environment(self, config: Mapping[str, JsonValue]) -> str:
        return await self._create_environment(dict(config), lambda made: string(made["id"]))

    async def create_self_hosted_environment(self) -> tuple[str, str]:
        return await self._create_environment(
            {"mode": "self_hosted"},
            lambda made: (string(made["id"]), string(made["environment_key"])),
        )

    async def upload_archive(
        self, environment_id: str, path: str, archive: bytes, *, overwrite: bool
    ) -> None:
        params = {"extract": "true", **({"overwrite": "true"} if overwrite else {})}
        if self.dispatch_check is not None:
            await self.dispatch_check.upload(environment_id, path, archive)
        await provider_call(
            self._raw.put(
                # A trailing slash names the directory the archive unpacks into.
                self._environment_path(environment_id, path.rstrip("/") + "/", upload=True),
                cast_to=httpx.Response,
                content=archive,
                options={
                    "headers": {
                        "Api-Revision": API_REVISION,
                        "Content-Type": "application/gzip",
                    },
                    "params": params,
                },
            )
        )

    async def list_files(self, environment_id: str, path: str) -> EnvironmentListing:
        folder_path = path.strip("/")
        found: list[EnvironmentEntry] = []
        files = 0
        token: str | None = None
        for _ in range(MAX_LISTING_PAGES):
            params = {"recursive": "true", "page_size": "1000"}
            if token:
                params["page_token"] = token
            try:
                response = await self._environment_get(environment_id, path, params, stream=True)
            except ProviderError as error:
                if token is None or error.native_code != PATH_NOT_FOUND:
                    raise
                # The first page showed the folder: this is half a listing, not an empty one.
                raise ProviderError(
                    "upstream", retryable=True, native_code="file_list_interrupted"
                ) from None
            text = await _read_at_most(response, MAX_LISTING_PAGE_BYTES)
            if text is None:
                break
            try:
                body = object_value(cast(JsonValue, json.loads(text)))
                page = body.get("files") or []
                for item in page if isinstance(page, list) else ():
                    entry = object_value(item)
                    # What was uploaded to `.agents` may be listed under the workspace.
                    listed = string(entry["path"]).lstrip("/")
                    for parent in (folder_path, f"workspace/{folder_path}"):
                        if listed == parent or listed.startswith(parent + "/"):
                            listed = listed[len(parent) + 1 :]
                            break
                    if not listed:
                        continue  # the folder itself, which may be a link
                    folder = entry.get("type", "FILE") != "FILE"
                    size = None if folder else _listed_size(entry)
                    modified = entry.get("modified")
                    if len(found) == 2 * MAX_LISTED_FILES or (
                        not folder and files == MAX_LISTED_FILES
                    ):
                        return EnvironmentListing(tuple(found), stopped=True)
                    files += not folder
                    found.append(
                        EnvironmentEntry(
                            path=listed,
                            folder=folder,
                            size=size,
                            modified=modified if isinstance(modified, str) else "",
                        )
                    )
                next_token = body.get("next_page_token")
            except (KeyError, ValueError, TypeError):
                raise ProviderError(
                    "upstream", retryable=False, native_code="malformed_file_list"
                ) from None
            if not isinstance(next_token, str) or not next_token:
                return EnvironmentListing(tuple(found))
            token = next_token
        return EnvironmentListing(tuple(found), stopped=True)

    async def open_file(self, environment_id: str, path: str) -> AsyncIterator[bytes]:
        response = await self._environment_get(environment_id, path, {"alt": "media"}, stream=True)

        async def body() -> AsyncIterator[bytes]:
            try:
                async for chunk in response.aiter_bytes(65536):
                    yield chunk
            except httpx.HTTPError as error:
                raise normalize_error(error) from None

        return OwnedStream(body(), response.aclose)

    async def _environment_get(
        self, environment_id: str, path: str, params: Mapping[str, str], *, stream: bool = False
    ) -> httpx.Response:
        """A read under an environment's files; a 404 says which of the two is missing."""
        from google.genai._interactions import AsyncStream

        async def get(path: str, params: Mapping[str, str], stream: bool) -> httpx.Response:
            # `cast_to=httpx.Response` leaves a streamed body unread.
            url = f"{self._environment_path(environment_id)}/files"
            # A `..` would be resolved on the way, up to another environment.
            address = f"{url}/{quote(relative_path(path))}" if path else url
            response: object = await provider_call(
                self._raw.get(
                    address,
                    cast_to=httpx.Response,
                    options={
                        "headers": {"Api-Revision": API_REVISION},
                        "params": dict(params),
                        "timeout": FILES_TIMEOUT,
                    },
                    stream=stream,
                    stream_cls=AsyncStream[bytes],
                )
            )
            assert isinstance(response, httpx.Response), "asked for the raw response"
            return response

        try:
            return await get(path, params, stream)
        except ProviderError as error:
            if error.category != "not_found":
                raise
        # Observed: an agent that used no tool has no workspace folder, and its root answers.
        await get("", {"page_size": "1"}, False)  # not found too: the environment is gone
        raise ProviderError("not_found", retryable=False, native_code=PATH_NOT_FOUND)

    async def see_environment(self, environment_id: str) -> None:
        """Raise `not_found` unless this key reaches the environment.

        Observed: a delete answers 200 whether or not the key holds the environment. Its
        file root answers 200 when the key holds it and 404 once it is deleted or when the
        key never made it."""
        response: object = await provider_call(
            self._raw.get(
                f"{self._environment_path(environment_id)}/files",
                cast_to=httpx.Response,
                options={
                    "headers": {"Api-Revision": API_REVISION},
                    "params": {"page_size": "1"},
                    "timeout": FILES_TIMEOUT,
                },
            )
        )
        assert isinstance(response, httpx.Response), "asked for the raw response"
        if response.status_code != 200:
            raise ProviderError("upstream", retryable=True, native_code=str(response.status_code))

    async def environment_last_used(self, environment_id: str) -> str | None:
        """Observed: every run in an environment moves this time, and reading it does not.

        As Gemini wrote it, since it is finer than a `datetime`; None unless the reply is
        about this environment and gives a time with its zone."""
        response: object = await provider_call(
            self._raw.get(
                self._environment_path(environment_id),
                cast_to=httpx.Response,
                options={"headers": {"Api-Revision": API_REVISION}, "timeout": FILES_TIMEOUT},
            )
        )
        assert isinstance(response, httpx.Response), "asked for the raw response"
        reply = _reply_fields(response)
        used = reply.get("last_accessed")
        about = self._judge(reply.get("id"), response.request, "match", environment_id)
        if about.fault is not None or not isinstance(used, str):
            return None
        try:
            return used if datetime.fromisoformat(used).tzinfo is not None else None
        except ValueError:
            return None

    async def delete_environment(self, environment_id: str) -> None:
        await provider_call(
            self._raw.delete(
                self._environment_path(environment_id),
                cast_to=httpx.Response,
                options={"headers": {"Api-Revision": API_REVISION}},
            )
        )

    async def delete_interaction(self, interaction_id: str) -> None:
        name = path_segment(interaction_id, "a stored run")
        await provider_call(
            self._raw.delete(
                f"/{self._raw.api_version}/interactions/{name}",
                cast_to=httpx.Response,
                options={"headers": {"Api-Revision": API_REVISION}},
            )
        )

    async def create(self, request: Mapping[str, JsonValue]) -> Object:
        # An omitted list is made explicit here, but for an AGENT request an empty
        # list still means Gemini's built-ins (billable search among them). That is
        # closed upstream: `compile_agent` never emits it (it allows the inert
        # NO_TOOLS_TOOL), and a session saved with [] is upgraded before its send
        # (`validate_intent`), which sends the fresh compilation.
        bounded = dict(request)
        bounded.setdefault("tools", [])
        if not isinstance(bounded["tools"], list):
            raise ProviderError(
                "invalid_request", retryable=False, native_code="explicit_tools_required"
            )

        bounded = await refresh_bound_request(bounded)
        token = storage_request_token(bounded)
        if token is not None:
            self._storage_tokens.add(token)
        mcp_sent = mcp_request_tokens(bounded)
        self._mcp_tokens |= mcp_sent
        protected = (
            self._protect_storage_credentials
            or bool(self._storage_tokens)
            or bool(self._mcp_tokens)
            or network_transform_present(bounded)
        )
        capped = model_request(bounded)
        from mux.drivers.gemini.core import require_compiled_fields

        selector = string(bounded["model" if capped else "agent"])
        # The edge rule: nothing of ours is awaited between the last live authorization, which
        # is the check's, and the POST. So every other wait comes before the check.
        dispatch = _dispatch_completion.get()
        if dispatch is not None and dispatch.before_post is not None:
            await dispatch.before_post()
        if self.dispatch_check is not None:
            # Include the SDK's default fields in its merge order, so the check
            # sees the full body even when a caller omitted one of them.
            if capped:
                body: Object = {"input": [], "model": selector, "background": True, "store": True}
            else:
                body = {"input": [], "background": True, "store": True, "agent": selector}
            # A copy of its own: the caller still holds the request while the check waits,
            # and what was checked is what is sent.
            bounded = copy.deepcopy({**body, **bounded})
            try:
                require_compiled_fields(bounded)
                await self.dispatch_check.request(bounded)
            except ContainmentRefused as refused:
                refused.before_dispatch = True
                raise

        async def create() -> Object:
            if capped:
                response = await provider_call(
                    self._interactions.with_raw_response.create(
                        model=selector,
                        input=[],
                        background=True,
                        store=True,
                        extra_body=bounded,
                        extra_headers={"Api-Revision": API_REVISION},
                    )
                )
            else:
                response = await provider_call(
                    self._interactions.with_raw_response.create(
                        agent=selector,
                        input=[],
                        background=True,
                        store=True,
                        extra_body=bounded,
                        extra_headers={"Api-Revision": API_REVISION},
                    )
                )

            created: Object | None = None
            if self.dispatch_check is not None:
                http_response = response.http_response
                completion = _dispatch_completion.get()
                assert completion is not None, "checked creates own an acceptance completion"
                identities = self._admit(
                    _reply_fields(http_response), http_response.request, request=bounded
                )
                completion.identities = identities
                # Report everything the provider made before anything below can raise.
                if (environment := identities.new_environment) is not None:
                    await self._made("environment", environment, http_response)
                # Before decoding: whatever else the body says, a run may have started.
                interaction = identities.require_interaction()
                await self._made("interaction", interaction, http_response)
                try:
                    identities.require_sound_environment()
                    if completion.error is None:
                        reply = await self._read_reply(response, None, protected)
                        if not isinstance(status := reply.get("status"), str) or not status:
                            raise _malformed_interaction()
                        created = reply
                except Exception as error:
                    completion.defer(error)
                if created is None:
                    # The accepted id is enough to account and journal the send.
                    completion.identity_only = True
                    created = {"id": interaction}
            else:
                created = await self._read_reply(response, None, protected)
            identity = created.get("id")
            if token is not None and isinstance(identity, str) and identity:
                # Keyed to the accepted interaction, so it can clear only that echo later.
                self._mount_echoes.add(identity, {mount_header_digest("Bearer " + token)})
            if isinstance(identity, str) and identity:
                # Persisted with the acceptance, so a restarted worker can clear this echo.
                self._mount_echoes.add(
                    identity, {mcp_header_digest("Bearer " + t) for t in mcp_sent}
                )
            return created

        return await self._finish_create(create())

    async def get(self, interaction_id: str) -> Object:
        response = await provider_call(
            self._interactions.with_raw_response.get(
                id=path_segment(interaction_id, "a stored run"),
                extra_headers={"Api-Revision": API_REVISION},
            )
        )
        if self.dispatch_check is not None:
            reply, sent = _reply_fields(response.http_response), response.http_response.request
            self._match(reply, sent, interaction_id)
            self._sound_environment(reply, sent)
        return await self._read_reply(response, interaction_id, self._protects(interaction_id))

    async def cancel(self, interaction_id: str) -> Object:
        response = await provider_call(
            self._interactions.with_raw_response.cancel(
                # The client puts the id into the path as it is given.
                id=path_segment(interaction_id, "a stored run"),
                extra_headers={"Api-Revision": API_REVISION},
            )
        )
        if self.dispatch_check is not None:
            # The driver records nothing of this reply, but an attempt's hold can end with it.
            reply, sent = _reply_fields(response.http_response), response.http_response.request
            self._match(reply, sent, interaction_id)
        return await self._read_reply(response, interaction_id, self._protects(interaction_id))

    async def open_stream(
        self, interaction_id: str, *, after: str | None = None
    ) -> AsyncIterator[Object]:
        from google.genai._interactions import omit

        source = await stream_open_call(
            self._interactions.get(
                id=path_segment(interaction_id, "a stored run"),
                stream=True,
                last_event_id=after if after is not None else omit,
                extra_headers={"Api-Revision": API_REVISION},
                timeout=STREAM_TIMEOUT,
            )
        )

        async def records() -> AsyncIterator[Object]:
            try:
                async for event in source:
                    if self._protects(interaction_id):
                        value = object_value(
                            cast(
                                JsonValue,
                                event.model_dump(mode="json", exclude_none=True, warnings=False),
                            )
                        )
                        yield checked_storage_response(
                            value,
                            protected=True,
                            tokens=self._storage_tokens,
                            interaction_id=interaction_id,
                            digests=self._mount_echoes.get(interaction_id),
                            mcp_tokens=self._mcp_tokens,
                        )
                    else:
                        yield object_value(
                            cast(JsonValue, event.model_dump(mode="json", exclude_none=True))
                        )
            except (APIError, httpx.HTTPError) as error:
                raise normalize_error(error) from None
            except (ValueError, TypeError, RecursionError):
                if self.dispatch_check is None:
                    raise
                raise _malformed_interaction() from None
            finally:
                await source.close()

        return OwnedStream(records(), source.close)
