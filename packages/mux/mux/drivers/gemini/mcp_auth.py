"""Closed MCP intent; scoped credentials exist only in native request memory."""

from __future__ import annotations

import copy
import json
import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import NoReturn, Self, cast
from urllib.parse import urlsplit

from pydantic import JsonValue

from mux.contracts.ids import Scope
from mux.contracts.resources import MCPConnection
from mux.errors import ProviderError, UnsupportedCapability

MCPSecretResolver = Callable[[Scope, str, str], Awaitable[str]]
GCSSecretResolver = Callable[[Scope, tuple[str, ...]], Awaitable[str]]
type Object = dict[str, JsonValue]
_REF = re.compile(r"[A-Za-z0-9_.:/-]{1,128}\Z")
MCP_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_.:-]{0,127}\Z")
# Gemini rejects any other mcp_server name on every interaction read:
# "MCP server name must be lowercase and snake case".
_SERVER_NAME = re.compile(r"[a-z][a-z0-9_]{0,127}\Z")
_PROFILE = "gemini.inline_reuse"
LEGACY_SERVER_NAME = "mcp_server_name"


@dataclass(frozen=True)
class Binding:
    scope: Scope
    connections: tuple[MCPConnection, ...]
    resolver: MCPSecretResolver
    request_json: str
    gcs_resolver: GCSSecretResolver | None = None
    gcs_sources: tuple[str, ...] = ()


class RedactedCredential(str):
    def __repr__(self) -> str:
        return repr("[redacted]")


class BoundCredential(RedactedCredential):
    binding: Binding

    def __new__(cls, value: str, binding: Binding) -> Self:
        result = super().__new__(cls, value)
        result.binding = binding
        return result

    def __deepcopy__(self, _memo: dict[int, object]) -> Self:
        return self


def refuse(reason: str) -> NoReturn:
    raise UnsupportedCapability((reason,), _PROFILE)


def destination(value: object) -> bool:
    if not isinstance(value, str) or any(c.isspace() for c in value) or "\\" in value:
        return False
    try:
        url = urlsplit(value)
        return (
            value.startswith("https://")
            and bool(url.hostname)
            and url.username is None
            and url.password is None
            and "%" not in url.netloc
            and "?" not in value
            and "#" not in value
            and (url.port is None or 0 < url.port <= 65535)
        )
    except ValueError:
        return False


def native_server_name(name: str) -> str:
    """Deterministic Gemini-safe server name: daimon-mcp -> daimon_mcp."""
    native = re.sub(r"[^a-z0-9_]", "_", name.lower())
    return native if native[:1].isalpha() else "mcp_" + native


def server_names(connections: Sequence[MCPConnection]) -> dict[str, str]:
    """Native mcp_server name -> the declared connection name, for normalization."""
    return {native_server_name(c.name): c.name for c in connections}


def compile_mcp(connections: Sequence[MCPConnection], *, enabled: bool) -> list[JsonValue]:
    bound = any(c.credential_ref is not None for c in connections)
    # Several servers may bind only when they share one reference (a host's own routes).
    if bound and (not enabled or len({c.credential_ref for c in connections}) != 1):
        refuse("one_resolver_bound_mcp_server")
    tools: list[JsonValue] = []
    native_names: set[str] = set()
    for index, connection in enumerate(connections):
        if (
            connection.transport != "streamable_http"
            or not destination(connection.url)
            or not MCP_NAME.fullmatch(connection.name)
        ):
            refuse("https_mcp_destination")
        name = native_server_name(connection.name)
        if not _SERVER_NAME.fullmatch(name):
            refuse("mcp_server_name")
        if name in native_names:
            # Two declared servers would be indistinguishable to Gemini and
            # in its tool-call steps; never guess which one a call used.
            refuse("mcp_server_name_collision")
        native_names.add(name)
        tool: Object = {"type": "mcp_server", "name": name, "url": connection.url}
        if bound:
            reference = connection.credential_ref
            if reference is None or not _REF.fullmatch(reference):
                refuse("mcp_credential_reference")
            policy = connection.tool_policy
            allowed = policy.get("allowed_tools")
            if index and not policy:
                # A shared server after the first may expose its whole catalogue.
                tools.append(tool)
                continue
            if (
                set(policy) != {"allowed_tools"}
                or not isinstance(allowed, list)
                or not allowed
                or any(
                    not isinstance(name, str) or not MCP_NAME.fullmatch(name) for name in allowed
                )
                or len(set(str(name) for name in allowed)) != len(allowed)
            ):
                refuse("mcp_tool_policy")
            tool["allowed_tools"] = [{"mode": "auto", "tools": allowed}]
        elif connection.tool_policy:
            refuse("mcp_credentials_or_policy")
        tools.append(tool)
    return tools


def narrow_mcp(
    tools: list[JsonValue], connections: Sequence[MCPConnection], allowed: Object
) -> list[JsonValue]:
    """Keep only declared servers and intersect any existing tool allowlist."""
    names = server_names(connections)
    narrowed: list[JsonValue] = []
    for tool in tools:
        if not isinstance(tool, dict) or tool.get("type") != "mcp_server":
            continue
        requested = allowed.get(names[str(tool["name"])])
        if not isinstance(requested, list) or not requested:
            continue
        policy = tool.get("allowed_tools")
        # compile_mcp emits one policy entry if the connection restricts tools.
        if isinstance(policy, list):
            entry = policy[0]
            assert isinstance(entry, dict)
            existing = entry["tools"]
            assert isinstance(existing, list)
            requested = [name for name in existing if name in requested]
        if requested:
            narrowed.append({**tool, "allowed_tools": [{"mode": "auto", "tools": requested}]})
    return narrowed


def active_mcp_connections(
    expected: Object, connections: Sequence[MCPConnection], *, contained: Object | None
) -> Sequence[MCPConnection]:
    if contained is None:
        return connections
    tools = expected["tools"]
    assert isinstance(tools, list)
    names = {
        str(tool["name"])
        for tool in tools
        if isinstance(tool, dict) and tool.get("type") == "mcp_server"
    }
    return tuple(c for c in connections if native_server_name(c.name) in names)


def validate_tools(value: JsonValue) -> None:
    if not isinstance(value, list):
        refuse("mcp_tool_list")
    for tool in value:
        if not isinstance(tool, dict):
            refuse("mcp_tool_shape")
        kind = tool.get("type")
        if kind in ("code_execution", "google_search", "url_context"):
            if set(tool) != {"type"}:
                refuse("mcp_adjacent_tool_fields")
        elif kind == "function":
            if (
                set(tool) != {"type", "name", "description", "parameters"}
                or not isinstance(tool["name"], str)
                or not isinstance(tool["description"], str)
                or not isinstance(tool["parameters"], dict)
            ):
                refuse("mcp_adjacent_tool_fields")
        elif kind == "mcp_server":
            if set(tool) not in (
                {"type", "name", "url"},
                {"type", "name", "url", "allowed_tools"},
            ):
                refuse("unbound_mcp_authentication")
            if not destination(tool["url"]) or not isinstance(tool["name"], str):
                refuse("https_mcp_destination")
            if not _SERVER_NAME.fullmatch(tool["name"]):
                # Requests saved before names were mapped (e.g. daimon-mcp).
                refuse(LEGACY_SERVER_NAME)
        else:
            refuse("mcp_adjacent_tool_type")


async def authenticated_template(
    scope: Scope,
    persisted: Object,
    expected: Object,
    connections: Sequence[MCPConnection],
    resolver: MCPSecretResolver | None,
    *,
    overrides: Object,
    gcs_secrets: GCSSecretResolver | None = None,
    contained: Object | None = None,
) -> Object:
    validate_intent(
        persisted, expected, connections, enabled=resolver is not None, contained=contained
    )
    if set(overrides) - {"input", "background", "store", "previous_interaction_id", "environment"}:
        refuse("mcp_request_override")
    request = {**copy.deepcopy(expected), **copy.deepcopy(overrides)}
    connections = active_mcp_connections(expected, connections, contained=contained)
    bound = [c for c in connections if c.credential_ref is not None]
    if not bound:
        if gcs_secrets is not None:
            refuse("gcs_mount_requires_authenticated_source")
        return request
    if len(bound) != len(connections) or resolver is None:
        refuse("one_resolver_bound_mcp_server")
    secrets = await _secrets(scope, tuple(bound), resolver, request)
    tools = request["tools"]
    if not isinstance(tools, list):
        refuse("mcp_tool_list")
    sources = gcs_sources(expected) if gcs_secrets is not None else ()
    if gcs_secrets is not None and not sources:
        refuse("gcs_mount_sources")
    binding = Binding(
        scope, tuple(bound), resolver, json.dumps(request, sort_keys=True), gcs_secrets, sources
    )
    if gcs_secrets is not None:
        await authenticate_storage(request, binding, bound=True)
    for tool in tools:
        if isinstance(tool, dict) and tool.get("type") == "mcp_server":
            secret = secrets[str(tool.get("url"))]
            tool["headers"] = {"Authorization": BoundCredential("Bearer " + secret, binding)}
    return request


async def _secrets(
    scope: Scope,
    connections: tuple[MCPConnection, ...],
    resolver: MCPSecretResolver,
    request: Object,
) -> dict[str, str]:
    """One bearer per destination; the host authorizes each reference and URL together."""
    secrets: dict[str, str] = {}
    for connection in connections:
        reference = connection.credential_ref
        if reference is None:
            refuse("mcp_credential_reference")
        try:
            secret = credential(await resolver(scope, reference, connection.url))
        except Exception:
            raise ProviderError(
                "permission", retryable=False, native_code="mcp_secret_unavailable"
            ) from None
        if contains_secret(request, secret):
            raise ProviderError(
                "permission", retryable=False, native_code="mcp_secret_outside_binding"
            )
        secrets[connection.url] = secret
    return secrets


def gcs_sources(request: Object) -> tuple[str, ...]:
    environment = request.get("environment")
    if not isinstance(environment, dict):
        refuse("gcs_mount_environment")
    sources = environment.get("sources")
    if not isinstance(sources, list):
        refuse("gcs_mount_sources")
    result: list[str] = []
    for source in sources:
        if not isinstance(source, dict) or source.get("type") != "gcs":
            refuse("gcs_mount_sources")
        uri = source.get("source")
        if not isinstance(uri, str) or not uri.startswith("gs://") or not uri.endswith("/"):
            refuse("gcs_mount_sources")
        result.append(uri)
    if not result or len(set(result)) != len(result):
        refuse("gcs_mount_sources")
    return tuple(result)


async def authenticate_storage(request: Object, binding: Binding, *, bound: bool) -> None:
    resolver = binding.gcs_resolver
    if resolver is None:
        return
    environment = request.get("environment")
    if isinstance(environment, str) and environment:
        refreshed: Object = {"type": "remote", "environment_id": environment}
        request["environment"] = refreshed
        environment = refreshed
    if not isinstance(environment, dict) or "network" in environment:
        refuse("gcs_mount_environment")
    try:
        secret = credential(await resolver(binding.scope, binding.gcs_sources))
    except Exception:
        raise ProviderError(
            "permission", retryable=False, native_code="gcs_secret_unavailable"
        ) from None
    if contains_secret(request, secret):
        raise ProviderError("permission", retryable=False, native_code="gcs_secret_outside_binding")
    value = "Bearer " + secret
    header = BoundCredential(value, binding) if bound else RedactedCredential(value)
    network: Object = {
        "allowlist": [{"domain": "storage.googleapis.com", "transform": {"Authorization": header}}]
    }
    environment["network"] = network


def strip_storage_authentication(request: Object, binding: Binding) -> None:
    if binding.gcs_resolver is None:
        return
    environment = request.get("environment")
    if not isinstance(environment, dict):
        refuse("gcs_mount_environment")
    network = environment.pop("network", None)
    if not isinstance(network, dict) or set(network) != {"allowlist"}:
        refuse("unbound_gcs_authentication")
    rules = network["allowlist"]
    if not isinstance(rules, list) or len(rules) != 1:
        refuse("unbound_gcs_authentication")
    rule = rules[0]
    if (
        not isinstance(rule, dict)
        or set(rule) != {"domain", "transform"}
        or rule["domain"] != "storage.googleapis.com"
    ):
        refuse("unbound_gcs_authentication")
    headers = rule["transform"]
    if not isinstance(headers, dict) or set(headers) != {"Authorization"}:
        refuse("unbound_gcs_authentication")
    header = headers["Authorization"]
    if not isinstance(header, BoundCredential) or header.binding is not binding:
        refuse("unbound_gcs_authentication")
    expected = json.loads(binding.request_json)["environment"]
    if isinstance(expected, str):
        if environment != {"type": "remote", "environment_id": expected}:
            refuse("changed_gcs_request_intent")
        request["environment"] = expected


def validate_network(request: Object) -> None:
    """Pass only the egress limits `compile_environment` emits.

    A header transform is how the mount bearer travels. Outside a binding (or
    after the mount's own rule is stripped) one would be a credential this
    dispatch did not mint, e.g. replayed from a saved request, so it refuses.
    """
    environment = request.get("environment")
    if not isinstance(environment, dict) or "network" not in environment:
        return
    network = environment["network"]
    if network == "disabled":
        return
    rules = network.get("allowlist") if isinstance(network, dict) else None
    if (
        not isinstance(network, dict)
        or set(network) != {"allowlist"}
        or not isinstance(rules, list)
        or not all(
            isinstance(rule, dict)
            and set(rule) == {"domain"}
            and isinstance(rule["domain"], str)
            and rule["domain"]
            for rule in rules
        )
    ):
        refuse("unbound_gcs_authentication")


def credential(value: object) -> str:
    if not isinstance(value, str) or not value or any(ord(c) < 33 or ord(c) > 126 for c in value):
        raise ValueError("unavailable MCP credential")
    return value


def contains_secret(value: JsonValue, secret: str) -> bool:
    if isinstance(value, str):
        return secret in value
    if isinstance(value, list):
        return any(contains_secret(child, secret) for child in value)
    if isinstance(value, dict):
        return any(secret in key or contains_secret(child, secret) for key, child in value.items())
    return False


def stable_request(request: Object) -> Object:
    """Bind the whole owned payload, preserving only existing wrapper controls.

    Flash changes the selected model; LimitedTransport sets max_total_tokens.
    Those values keep their owning wrappers' policy, never accept nested carriers.
    """
    stable = copy.deepcopy(request)
    configuration = stable.get("agent_config")
    if not isinstance(configuration, dict):
        refuse("mcp_request_configuration")
    for key in ("model", "max_total_tokens"):
        if key not in configuration:
            continue
        value = configuration.pop(key)
        if (key == "model" and (not isinstance(value, str) or not value)) or (
            key == "max_total_tokens" and (type(value) is not int or value <= 0)
        ):
            refuse("mcp_request_configuration")
    return stable


def model_request(request: Object) -> bool:
    """A capped model request cannot carry managed execution or authentication."""
    if not {"model", "generation_config"} & request.keys():
        return False
    config = request.get("generation_config")
    if (
        set(request)
        - {
            "model",
            "generation_config",
            "tools",
            "system_instruction",
            "input",
            "background",
            "store",
            "previous_interaction_id",
        }
        or not isinstance(request.get("model"), str)
        or not request["model"]
        or request.get("tools") != []
        or not isinstance(config, dict)
        or not {"max_output_tokens"} <= set(config) <= {"max_output_tokens", "thinking_level"}
        or not isinstance(config.get("thinking_level", ""), str)
        or type(config.get("max_output_tokens")) is not int
        or not 0 < cast(int, config["max_output_tokens"]) <= 65_536
    ):
        refuse("capped_model_request")
    return True


async def refresh_bound_request(request: Object) -> Object:
    """Refresh driver-minted intent at each SDK dispatch, including Flash fallback.

    The marker lives only in request memory. Credential-free requests retain
    their native shape. Bare headers are never an authenticated binding.
    """
    if model_request(request):
        return request
    if set(request) - {
        "agent",
        "agent_config",
        "system_instruction",
        "environment",
        "tools",
        "input",
        "background",
        "store",
        "previous_interaction_id",
    }:
        refuse("mcp_request_fields")
    tools = request.get("tools", [])
    if not isinstance(tools, list):
        refuse("mcp_tool_list")
    marked: list[BoundCredential] = []
    for tool in tools:
        if isinstance(tool, dict):
            headers = tool.get("headers")
            if isinstance(headers, dict):
                for value in headers.values():
                    if isinstance(value, BoundCredential):
                        marked.append(value)
    if not marked:
        validate_network(request)
        validate_tools(tools)
        return request
    binding = marked[0].binding
    if len(marked) != len(binding.connections) or any(m.binding is not binding for m in marked):
        refuse("one_resolver_bound_mcp_server")
    fresh = copy.deepcopy(request)
    fresh_tools = fresh.get("tools")
    if not isinstance(fresh_tools, list):
        refuse("mcp_tool_list")
    targets: list[Object] = []
    for tool in fresh_tools:
        if isinstance(tool, dict) and "headers" in tool:
            headers = tool["headers"]
            if (
                not isinstance(headers, dict)
                or set(headers) != {"Authorization"}
                or not isinstance(headers["Authorization"], BoundCredential)
            ):
                refuse("unbound_mcp_authentication")
            targets.append(tool)
            del tool["headers"]
    validate_tools(fresh_tools)
    strip_storage_authentication(fresh, binding)
    validate_network(fresh)
    expected = cast(Object, json.loads(binding.request_json))
    if stable_request(fresh) != stable_request(expected) or [
        (t.get("type"), t.get("url")) for t in targets
    ] != [("mcp_server", c.url) for c in binding.connections]:
        refuse("changed_mcp_request_intent")
    secrets = await _secrets(binding.scope, binding.connections, binding.resolver, fresh)
    await authenticate_storage(fresh, binding, bound=False)
    for target in targets:
        secret = secrets[str(target.get("url"))]
        target["headers"] = {"Authorization": RedactedCredential("Bearer " + secret)}
    return fresh


def _gained_no_tools_sentinel(persisted: Object, expected: Object) -> bool:
    """A session saved before the no-tools sentinel: the same intent, but `tools: []`.

    Its next send uses the fresh compilation, which closes Gemini's built-ins; the
    empty list it was saved with meant they were open. Nothing else may differ.
    """
    from mux.drivers.gemini.transport import NO_TOOLS_TOOL

    return (
        persisted.get("tools") == []
        and expected.get("tools") == [NO_TOOLS_TOOL]
        and {k: v for k, v in persisted.items() if k != "tools"}
        == {k: v for k, v in expected.items() if k != "tools"}
    )


def _on_current_base_agent(persisted: Object, expected: Object) -> Object:
    """A session saved on an earlier base agent goes on with the current one."""
    from mux.drivers.gemini.core import BASE_AGENT, PRIOR_BASE_AGENTS

    if persisted.get("agent") in PRIOR_BASE_AGENTS and expected.get("agent") == BASE_AGENT:
        return {**persisted, "agent": BASE_AGENT}
    return persisted


def validate_intent(
    persisted: Object,
    expected: Object,
    connections: Sequence[MCPConnection],
    *,
    enabled: bool,
    contained: Object | None = None,
) -> None:
    validate_tools(persisted.get("tools", []))
    compiled = compile_mcp(connections, enabled=enabled)
    if contained is not None:
        compiled = narrow_mcp(compiled, connections, contained)
    native = persisted.get("tools", [])
    if not isinstance(native, list):
        refuse("mcp_tool_list")
    matches = [t for t in native if isinstance(t, dict) and t.get("type") == "mcp_server"]
    if matches != compiled:
        refuse("changed_mcp_request_intent")
    persisted = _on_current_base_agent(persisted, expected)
    if persisted != expected and not _gained_no_tools_sentinel(persisted, expected):
        refuse("changed_mcp_request_intent")
