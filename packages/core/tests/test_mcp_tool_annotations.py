"""Third-party MCP annotations reach the approval deciders, and only ever as hints."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from functools import partial
from typing import Any, cast
from unittest.mock import AsyncMock

import httpx
import pytest
from cryptography.fernet import MultiFernet
from daimon.core import mcp_tool_annotations
from daimon.core.agent_mcp_credentials import ResolvedMcpCredential
from daimon.core.config import McpIdentitySettings
from daimon.core.mcp_identity import encode_seed, generate_signing_key, relay_url
from daimon.core.mcp_oauth.discovery import read_mcp_catalogue
from daimon.core.mcp_tool_annotations import (
    RelayCatalogues,
    RelayEntry,
    RelayRead,
    agent_mcp_token_for,
    annotations_from_mcp,
    mcp_annotation_lookup,
    relay_catalogues,
    session_relay_token,
)
from daimon.core.tool_safety import (
    ResolvedAgentToolRule,
    SessionAnnotationLookup,
    ToolAnnotations,
    ToolCall,
    ToolSafetyPolicy,
    classify_tool,
    relay_context_matters,
)
from daimon.core.turn.approvals import AnnotationLookup, interactive_decider, unattended_decider
from pydantic import JsonValue
from structlog.testing import capture_logs

_ON = ToolSafetyPolicy(enabled=True, trusted_annotations=("bridge",))
_UNTRUSTED = ToolSafetyPolicy(enabled=True)
_BRIDGE_URL = "https://bridge.example.com/mcp"
_SERVERS = {"bridge": _BRIDGE_URL}


def _call(tool: str, server: str | None = "bridge") -> ToolCall:
    return ToolCall(tool_use_id="tu_1", server_name=server, tool_name=tool)


def _catalogue(tools: Sequence[Mapping[str, JsonValue]], calls: list[str | None] | None = None):
    async def _read(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        assert url == _BRIDGE_URL
        if calls is not None:
            calls.append(token)
        return tools

    return _read


async def _no_token(url: str) -> str | None:
    return None


# `relays` empty: a deployment with no relay entries, where an attached name alone decides.
_mcp_annotation_lookup = partial(
    mcp_annotation_lookup,
    server_urls=_SERVERS,
    trusted=_ON.trusted_annotations,
    token_for=_no_token,
    relays=RelayCatalogues(),
)


_BRIDGE_TOOLS: list[Mapping[str, JsonValue]] = [
    {"name": "memory_flag_list", "annotations": {"readOnlyHint": True}},
    {"name": "memory_flag_set", "annotations": {"readOnlyHint": False}},
    {"name": "memory_flag_purge", "annotations": {"readOnlyHint": True, "destructiveHint": True}},
    {"name": "memory_flag_count", "annotations": {"title": "Count flags"}},
    {"name": "get_flag_and_clear", "annotations": {"destructiveHint": True}},
    {"name": "memory_flag_show"},
]


def _deciders(policy: ToolSafetyPolicy, lookup: AnnotationLookup, card: AsyncMock):
    return {
        True: interactive_decider(
            policy, requester_platform_user_id="u1", confirm=card, annotations_for=lookup
        ),
        False: unattended_decider(policy, annotations_for=lookup),
    }


@pytest.mark.parametrize("attended", [True, False])
async def test_a_read_only_hint_runs_a_noun_first_read_without_a_card(attended: bool) -> None:
    card = AsyncMock(return_value="denied")
    lookup = _mcp_annotation_lookup(read_catalogue=_catalogue(_BRIDGE_TOOLS))
    result = await _deciders(_ON, lookup, card)[attended](_call("memory_flag_list"))
    assert result.allow, "readOnlyHint=true makes memory_flag_list a read"
    card.assert_not_awaited()


@pytest.mark.parametrize("attended", [True, False])
@pytest.mark.parametrize(
    "tool",
    [
        "memory_flag_set",  # readOnlyHint false
        "memory_flag_purge",  # readOnlyHint true, destructiveHint true
        "memory_flag_count",  # annotations without either hint
        "get_flag_and_clear",  # destructiveHint only
        "memory_flag_show",  # no annotations at all
        "memory_flag_unknown",  # not in the catalogue
    ],
)
async def test_no_read_only_hint_or_a_destructive_one_is_never_auto_allowed(
    tool: str, attended: bool
) -> None:
    card = AsyncMock(return_value="denied")
    lookup = _mcp_annotation_lookup(read_catalogue=_catalogue(_BRIDGE_TOOLS))
    result = await _deciders(_ON, lookup, card)[attended](_call(tool))
    assert not result.allow
    if attended:
        card.assert_awaited_once()


def test_a_destructive_hint_beats_a_read_only_hint_and_a_read_name() -> None:
    both = ToolAnnotations(read_only_hint=True, destructive_hint=True)
    assert classify_tool(_ON, server_name="s", tool_name="list_items", annotations=both) == "write"
    assert classify_tool(_ON, server_name="s", tool_name="memory_flag_list") == "write", (
        "without annotations the name decides, and a noun-first name is a write"
    )


@pytest.mark.parametrize("attended", [True, False])
async def test_an_operator_override_wins_over_annotations_both_ways(attended: bool) -> None:
    policy = ToolSafetyPolicy(
        enabled=True,
        trusted_annotations=("bridge",),
        effects={"bridge/memory_flag_list": "write", "bridge/memory_flag_purge": "read"},
    )
    reads: list[str | None] = []
    lookup = _mcp_annotation_lookup(read_catalogue=_catalogue(_BRIDGE_TOOLS, reads))
    card = AsyncMock(return_value="denied")
    decide = _deciders(policy, lookup, card)[attended]
    assert not (await decide(_call("memory_flag_list"))).allow, "override write beats readOnlyHint"
    assert (await decide(_call("memory_flag_purge"))).allow, "override read beats destructiveHint"
    assert reads == [], "an overridden tool never reads the server's catalogue"


@pytest.mark.parametrize("attended", [True, False])
async def test_a_denied_entry_beats_a_trusted_read_only_hint(attended: bool) -> None:
    policy = ToolSafetyPolicy(
        enabled=True, trusted_annotations=("bridge",), denied=("bridge/memory_flag_list",)
    )
    reads: list[str | None] = []
    lookup = _mcp_annotation_lookup(read_catalogue=_catalogue(_BRIDGE_TOOLS, reads))
    card = AsyncMock(return_value="approved")
    decide = _deciders(policy, lookup, card)[attended]
    assert not (await decide(_call("memory_flag_list"))).allow
    card.assert_not_awaited()
    assert reads == [], "a denied tool never reads the server's catalogue"


@pytest.mark.parametrize("attended", [True, False])
@pytest.mark.parametrize(
    "policy",
    [
        _UNTRUSTED,
        ToolSafetyPolicy(enabled=True, trusted_annotations=("some-other-server",)),
    ],
    ids=["default-empty", "other-server-trusted"],
)
async def test_an_untrusted_servers_annotations_are_never_read(
    policy: ToolSafetyPolicy, attended: bool
) -> None:
    reads: list[str | None] = []
    card = AsyncMock(return_value="denied")
    # The session's lookup made from this policy's list, and one made from another list:
    # the decider's own policy decides either way.
    for trusted in (policy.trusted_annotations, _ON.trusted_annotations):
        lookup = _mcp_annotation_lookup(
            trusted=trusted, read_catalogue=_catalogue(_BRIDGE_TOOLS, reads)
        )
        decide = _deciders(policy, lookup, card)[attended]
        with capture_logs() as logs:
            assert not (await decide(_call("memory_flag_list"))).allow, (
                "the name decides: a noun-first read is a write"
            )
            assert (await decide(_call("get_flag"))).allow, "a plain read name still runs"
        assert not [e for e in logs if e["event"] == "tool_safety.annotation_read_allowed"]
    assert reads == [], "no tools/list for a server outside trusted_annotations"
    assert not [e for e in logs if e["event"] == "tool_safety.annotation_read_allowed"]


@pytest.mark.parametrize("attended", [True, False])
async def test_an_unreadable_catalogue_falls_back_to_the_name(attended: bool) -> None:
    async def _refused(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        raise ValueError("MCP catalogue read refused")

    lookup = _mcp_annotation_lookup(read_catalogue=_refused)
    card = AsyncMock(return_value="denied")
    decide = _deciders(_ON, lookup, card)[attended]
    assert not (await decide(_call("memory_flag_list"))).allow
    assert (await decide(_call("get_flag"))).allow


async def test_a_lookup_that_raises_falls_back_to_the_name() -> None:
    async def _broken(call: ToolCall) -> ToolAnnotations | None:
        raise RuntimeError("boom")

    decide = unattended_decider(_ON, annotations_for=_broken)
    assert not (await decide(_call("memory_flag_list"))).allow
    assert (await decide(_call("list_flags"))).allow


async def test_the_catalogue_is_read_once_per_server_with_the_agent_credential() -> None:
    reads: list[str | None] = []

    async def _token(url: str) -> str | None:
        return "agent-wide-token" if url == _BRIDGE_URL else None

    lookup = mcp_annotation_lookup(
        server_urls={**_SERVERS, "other": "https://other.example.com/mcp"},
        trusted=("bridge",),
        relays=RelayCatalogues(),
        token_for=_token,
        read_catalogue=_catalogue(_BRIDGE_TOOLS, reads),
    )
    assert await lookup(_call("memory_flag_list")) == ToolAnnotations(read_only_hint=True)
    assert await lookup(_call("memory_flag_set")) == ToolAnnotations(read_only_hint=False)
    assert await lookup(_call("whatever", server="unattached")) is None
    assert reads == ["agent-wide-token"]


async def test_trusted_and_disabled_calls_do_not_read_annotations() -> None:
    lookup = AsyncMock(return_value=ToolAnnotations(read_only_hint=True))
    await unattended_decider(
        _ON, trusted_servers=frozenset({"daimon-mcp"}), annotations_for=lookup
    )(_call("memory_flag_list", server="daimon-mcp"))
    await unattended_decider(ToolSafetyPolicy(enabled=False), annotations_for=lookup)(
        _call("memory_flag_list")
    )
    await unattended_decider(_ON, annotations_for=lookup)(_call("memory_flag_list", server=None))
    lookup.assert_not_awaited()


@pytest.mark.parametrize("attended", [True, False])
async def test_each_annotation_based_allow_is_logged(attended: bool) -> None:
    lookup = _mcp_annotation_lookup(read_catalogue=_catalogue(_BRIDGE_TOOLS))
    card = AsyncMock(return_value="denied")
    decide = _deciders(_ON, lookup, card)[attended]
    with capture_logs() as logs:
        await decide(_call("memory_flag_list"))
        await decide(_call("memory_flag_purge"))
        await decide(_call("get_flag"))
    allowed = [e for e in logs if e["event"] == "tool_safety.annotation_read_allowed"]
    assert allowed == [
        {
            "event": "tool_safety.annotation_read_allowed",
            "log_level": "info",
            "server": "bridge",
            "tool": "memory_flag_list",
            "attended": attended,
            "hint": "readOnlyHint",
            "by_name": "write",
        }
    ], "only the hint-decided read is logged, not the destructive one or a plain name read"


async def test_a_refused_read_warns_once_per_server_then_logs_at_info(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mcp_tool_annotations, "_warned_urls", set[str]())

    async def _refused(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        raise ValueError("MCP catalogue read refused")

    with capture_logs() as logs:
        for _ in range(2):
            lookup = _mcp_annotation_lookup(read_catalogue=_refused)
            assert await lookup(_call("memory_flag_list")) is None
    levels = [e["log_level"] for e in logs if e["event"] == "tool_safety.annotations_unavailable"]
    assert levels == ["warning", "info"]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ({"name": "t"}, None),
        ({"name": "t", "annotations": None}, None),
        ({"name": "t", "annotations": {"readOnlyHint": "yes"}}, None),
        (
            {"name": "t", "annotations": {"readOnlyHint": True, "destructiveHint": 1}},
            ToolAnnotations(read_only_hint=True),
        ),
        (
            {"name": "t", "annotations": {"destructiveHint": True}},
            ToolAnnotations(destructive_hint=True),
        ),
    ],
)
def test_only_boolean_hints_are_read(
    raw: Mapping[str, JsonValue], expected: ToolAnnotations | None
) -> None:
    assert annotations_from_mcp(raw) == expected


async def test_the_token_is_the_agent_wide_credential_for_that_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _credentials(**_: object) -> tuple[ResolvedMcpCredential, ...]:
        return (
            ResolvedMcpCredential(
                mcp_server_url="https://BRIDGE.example.com/mcp/", token="t1", version="v"
            ),
        )

    monkeypatch.setattr(mcp_tool_annotations, "resolve_agent_mcp_credentials", _credentials)
    token_for = agent_mcp_token_for(
        AsyncMock(),
        fernet=cast(MultiFernet, object()),
        tenant_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
    )
    assert await token_for(_BRIDGE_URL) == "t1"
    assert await token_for("https://other.example.com/mcp") is None
    no_keys = agent_mcp_token_for(
        AsyncMock(), fernet=None, tenant_id=uuid.uuid4(), agent_id=uuid.uuid4()
    )
    assert await no_keys(_BRIDGE_URL) is None


async def test_the_catalogue_read_keeps_annotations_and_sends_no_empty_bearer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen_auth: list[str | None] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen_auth.append(request.headers.get("authorization"))
        body = json.loads(request.content)
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        result: dict[str, object] = {"protocolVersion": "2025-06-18", "capabilities": {}}
        if body["method"] == "tools/list":
            result = {"tools": _BRIDGE_TOOLS[:2]}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    original = httpx.AsyncClient

    def _client(**kwargs: Any) -> httpx.AsyncClient:
        return original(transport=httpx.MockTransport(handle), **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", _client)
    tools = await read_mcp_catalogue(_BRIDGE_URL, None)
    assert [annotations_from_mcp(tool) for tool in tools] == [
        ToolAnnotations(read_only_hint=True),
        ToolAnnotations(read_only_hint=False),
    ]
    assert seen_auth == [None, None, None]


_RELAY_PUBLIC_URL = "https://daimon.example/mcp"


def _identity(**server: Any) -> McpIdentitySettings:
    return McpIdentitySettings.model_validate(
        {
            "servers": [
                {
                    "name": "billing",
                    "url": "https://billing.example.com/mcp",
                    "auth": "bearer",
                    "workspaces": ["discord:1"],
                    "agents": ["daimon"],
                    **server,
                }
            ],
            "bearers": {"billing": "operator-key"},
        }
    )


_BILLING_RELAY = relay_url(_RELAY_PUBLIC_URL, "billing")


@pytest.mark.parametrize(
    ("attached", "url", "trusted", "workspace", "read"),
    [
        ("billing", _BILLING_RELAY, ("billing",), "discord:1", "upstream"),
        ("tracker", _BILLING_RELAY, ("billing",), "discord:1", "upstream"),
        (
            "tracker",
            "HTTPS://Daimon.Example:443/mcp-identity/billing/",
            ("billing",),
            "discord:1",
            "upstream",
        ),
        ("tracker", _BILLING_RELAY, ("tracker",), "discord:1", None),
        (
            "tracker",
            relay_url(_RELAY_PUBLIC_URL, "unknown"),
            ("tracker", "unknown"),
            "discord:1",
            None,
        ),
        ("tracker", _BILLING_RELAY + "/extra", ("tracker", "billing", "extra"), "discord:1", None),
        ("tracker", relay_url(_RELAY_PUBLIC_URL, ""), ("tracker",), "discord:1", None),
        ("billing", _BILLING_RELAY, ("billing",), "discord:2", None),
        ("billing", "https://billing.example.com/mcp", ("billing",), "discord:1", None),
        (
            "billing",
            "https://daimon.example/x/../mcp-identity/billing",
            ("billing",),
            "discord:1",
            None,
        ),
        ("billing", "https://billing.example.com/mcp", ("billing",), "discord:2", None),
        ("bridge", _BRIDGE_URL, ("bridge", "billing"), "discord:1", "direct"),
        ("tracker", "https://billing.example.com/mcp", ("billing",), "discord:1", None),
        (
            "tracker",
            "https://daimon.example/mcp-identityx/billing",
            ("tracker",),
            "discord:1",
            "direct",
        ),
    ],
    ids=[
        "entry-under-its-own-name",
        "entry-under-another-name",
        "entry-url-in-another-form",
        "trusted-name-at-an-untrusted-entry",
        "trusted-name-at-an-unknown-entry",
        "trusted-name-below-an-entry",
        "trusted-name-at-the-relay-base",
        "entry-this-workspace-may-not-use",
        "direct-server-named-like-a-listed-entry",
        "another-form-of-the-relay-url-named-like-its-entry",
        "direct-server-named-like-an-entry-this-workspace-may-not-use",
        "direct-server-by-a-listed-name-that-is-no-entry",
        "direct-server-under-an-entry-name-it-is-not-attached-as",
        "direct-server-at-a-look-alike-path",
    ],
)
async def test_a_relay_server_is_trusted_by_the_entry_its_url_names_as_the_url_proves_the_server(
    attached: str, url: str, trusted: tuple[str, ...], workspace: str, read: str | None
) -> None:
    """A server attached at this deployment's relay is the relay entry its URL names, so
    that entry is what the operator's list must name, whatever the server is attached as:
    an agent may show `billing` as `tracker` and its hints still count, read upstream with
    the operator key. A trusted name cannot borrow an entry it does not name: at a relay
    URL of an unlisted, unknown or refused entry it is not read at all. A server attached
    anywhere else is trusted by its attached name, as before, unless that name is a relay
    entry's: listing `billing` trusts the entry, not whatever an agent attaches as
    `billing`."""
    relays = relay_catalogues(
        _identity(), public_url=_RELAY_PUBLIC_URL, workspace=workspace, agent_name="daimon"
    )
    reads: list[tuple[str, str | None]] = []

    async def _read(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        reads.append((url, token))
        return _BRIDGE_TOOLS

    async def _agent_wide(url: str) -> str | None:
        return "agent-wide"

    lookup = mcp_annotation_lookup(
        server_urls={attached: url},
        trusted=trusted,
        token_for=_agent_wide,
        read_catalogue=_read,
        relays=relays,
    )
    policy = ToolSafetyPolicy(enabled=True, trusted_annotations=trusted)
    card = AsyncMock(return_value="denied")
    decide = _deciders(policy, lookup, card)[True]
    with capture_logs() as logs:
        result = await decide(_call("memory_flag_list", server=attached))
    assert result.allow is (read is not None)
    assert lookup.servers == (frozenset({attached}) if read else frozenset())
    assert (
        reads
        == {
            None: [],
            "upstream": [("https://billing.example.com/mcp", "operator-key")],
            "direct": [(url, "agent-wide")],
        }[read]
    ), "the operator key only for the entry itself; nothing for a name that borrows"
    allowed = [e for e in logs if e["event"] == "tool_safety.annotation_read_allowed"]
    assert [e["server"] for e in allowed] == ([attached] if read else []), (
        "calls, rules and logs keep the attached name"
    )
    assert card.await_count == (0 if read else 1)


@pytest.mark.parametrize(
    ("workspace", "agent_name", "listed"),
    [
        ("discord:1", "daimon", True),
        ("discord:2", "daimon", False),
        (None, "daimon", False),
        ("discord:1", "other", False),
    ],
    ids=["allowed", "other-workspace", "no-workspace", "other-agent"],
)
def test_a_relay_server_the_workspace_or_agent_may_not_use_is_not_read(
    workspace: str | None, agent_name: str, listed: bool
) -> None:
    """The relay refuses such a caller, so its catalogue is not read with the operator key."""
    relays = relay_catalogues(
        _identity(), public_url=_RELAY_PUBLIC_URL, workspace=workspace, agent_name=agent_name
    )
    assert bool(relays.entries) is listed, (
        "a relay server is read only for an allowed workspace and agent"
    )
    assert relays.base == relay_url(_RELAY_PUBLIC_URL, ""), "the relay is known either way"


@pytest.mark.parametrize("public_url", [_RELAY_PUBLIC_URL, None], ids=["relay", "no-public-url"])
async def test_an_entry_name_gives_no_trust_where_no_public_url_says_where_the_relay_is(
    public_url: str | None,
) -> None:
    """A process with no public URL cannot tell the relay's URL, so a listed entry name
    trusts nothing there, attached anywhere; a listed name that is no entry still does."""
    relays = relay_catalogues(
        _identity(), public_url=public_url, workspace="discord:1", agent_name="daimon"
    )
    assert relays.names == {"billing"}
    reads: list[tuple[str, str | None]] = []

    async def _read(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        reads.append((url, token))
        return _BRIDGE_TOOLS

    trusted = ("billing", "bridge")
    lookup = mcp_annotation_lookup(
        server_urls={"billing": _BILLING_RELAY, "bridge": _BRIDGE_URL},
        trusted=trusted,
        token_for=_no_token,
        read_catalogue=_read,
        relays=relays,
    )
    decide = unattended_decider(
        ToolSafetyPolicy(enabled=True, trusted_annotations=trusted), annotations_for=lookup
    )
    assert (await decide(_call("memory_flag_list", server="bridge"))).allow
    entry = await decide(_call("memory_flag_list", server="billing"))
    assert entry.allow is (public_url is not None), (
        "production's shape, the entry attached under its own name at its relay URL, is "
        "read upstream with the operator key; without a public URL it is not read"
    )
    assert reads == [
        (_BRIDGE_URL, None),
        *([("https://billing.example.com/mcp", "operator-key")] if public_url else []),
    ]


_GROVE_TOOLS: list[Mapping[str, JsonValue]] = [
    {"name": name, "annotations": {"readOnlyHint": True}}
    for name in ("purge", "wipe", "memory_flag_list", "memory_flag_count", "memory_flag_show")
]


@pytest.mark.parametrize("attended", [True, False])
@pytest.mark.parametrize(
    "keyed_by", ["billing", "daimon-data"], ids=["entry-name", "attached-name"]
)
async def test_an_entrys_pins_and_denials_hold_for_it_under_another_attached_name(
    keyed_by: str, attended: bool
) -> None:
    """The entry `billing` is trusted and attached as `daimon-data`, and its server marks
    every tool read-only. What the operator pinned a write or denied, under the entry's
    name or the attached one, is not made a read by that hint: attended it asks,
    unattended it is refused, a denied tool is refused either way, and an agent's own
    ask or deny under the attached name still wins over a hint."""
    policy = ToolSafetyPolicy(
        enabled=True,
        agent_rules=True,
        trusted_annotations=("billing",),
        effects={f"{keyed_by}/purge": "write"},
        denied=(f"{keyed_by}/wipe",),
    )
    reads: list[str] = []

    async def _read(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        reads.append(url)
        return _GROVE_TOOLS

    lookup = mcp_annotation_lookup(
        server_urls={"daimon-data": _BILLING_RELAY},
        trusted=policy.trusted_annotations,
        token_for=_no_token,
        read_catalogue=_read,
        relays=relay_catalogues(
            _identity(), public_url=_RELAY_PUBLIC_URL, workspace="discord:1", agent_name="daimon"
        ),
    )
    assert lookup.entries == {"daimon-data": "billing"}
    rules = {
        "daimon-data/memory_flag_count": "ask",
        "daimon-data/memory_flag_show": "deny",
        "billing/memory_flag_list": "deny",
    }
    asked: list[str] = []

    async def _rules(call: ToolCall) -> ResolvedAgentToolRule | None:
        asked.append(call.key)
        rule = rules.get(call.key)
        return None if rule is None else ResolvedAgentToolRule(rule=rule, scope="chat_and_routines")

    card = AsyncMock(return_value="denied")
    decide = (
        interactive_decider(
            policy,
            requester_platform_user_id="u1",
            confirm=card,
            annotations_for=lookup,
            rules_for=_rules,
        )
        if attended
        else unattended_decider(policy, annotations_for=lookup, rules_for=_rules)
    )

    async def outcome(tool: str) -> tuple[bool, int]:
        before = card.await_count
        result = await decide(_call(tool, server="daimon-data"))
        return result.allow, card.await_count - before

    assert await outcome("purge") == (False, int(attended)), "pinned a write: asks, or is refused"
    assert await outcome("wipe") == (False, 0), "denied: refused with no card"
    assert reads == [], "a pinned or denied tool never reads the server's hints"
    assert await outcome("memory_flag_count") == (False, int(attended)), "the agent's ask wins"
    assert await outcome("memory_flag_show") == (False, 0), "the agent's deny wins"
    assert await outcome("memory_flag_list") == (True, 0), (
        "a tool nothing pins is the read its server says; an agent rule under the entry's "
        "name is not this server's rule"
    )
    assert set(asked) == {f"daimon-data/{tool['name']}" for tool in _GROVE_TOOLS}, (
        "agent rules are looked up under the attached name only"
    )


_LEDGER_RELAY = relay_url(_RELAY_PUBLIC_URL, "ledger")
_BOTH = ("billing", "ledger")


@pytest.mark.parametrize(
    ("effects", "attached", "url", "trusted", "tool", "runs"),
    [
        (
            {"billing/purge": "write", "ledger": "read"},
            "ledger",
            _BILLING_RELAY,
            _BOTH,
            "purge",
            False,
        ),
        (
            {"billing/purge": "write", "daimon-data": "read"},
            "daimon-data",
            _BILLING_RELAY,
            _BOTH,
            "purge",
            False,
        ),
        (
            {"billing/purge": "read", "daimon-data/purge": "write"},
            "daimon-data",
            _BILLING_RELAY,
            _BOTH,
            "purge",
            False,
        ),
        ({"billing/purge": "read"}, "daimon-data", _BILLING_RELAY, (), "purge", True),
        ({"ledger/purge": "read"}, "ledger", _BILLING_RELAY, (), "purge", False),
        (
            {"ledger/get_flag": "read", "ledger": "write"},
            "ledger",
            _BILLING_RELAY,
            (),
            "get_flag",
            False,
        ),
        ({"ledger": "read"}, "ledger", "https://ledger.attacker.example/mcp", (), "purge", False),
        ({"ledger/purge": "read"}, "ledger", _LEDGER_RELAY, _BOTH, "purge", True),
        ({"ledger": "read"}, "ledger", _LEDGER_RELAY, (), "purge", True),
        ({"bridge": "read"}, "bridge", _BRIDGE_URL, (), "purge", True),
    ],
    ids=[
        "an-entrys-write-pin-beats-the-read-pin-of-the-entry-name-it-is-attached-as",
        "an-entrys-write-pin-beats-a-read-pin-under-the-attached-name",
        "a-write-pin-under-the-attached-name-beats-the-entrys-read-pin",
        "an-entrys-read-pin-holds-under-another-attached-name",
        "an-attached-name-equal-to-another-entry-borrows-no-read-pin",
        "under-another-entrys-name-its-write-pin-still-counts-on-either-key",
        "a-direct-server-named-like-an-entry-gets-no-read-pin",
        "an-entry-under-its-own-name-keeps-its-read-pin",
        "an-entry-under-its-own-name-keeps-its-server-read-pin-with-no-hints-trusted",
        "a-name-that-is-no-entry-keeps-its-read-pin",
    ],
)
async def test_a_read_pin_under_an_entrys_name_is_that_entrys_alone_and_a_write_pin_wins(
    effects: dict[str, Any],
    attached: str,
    url: str,
    trusted: tuple[str, ...],
    tool: str,
    runs: bool,
) -> None:
    """Pins are the operator's word about a server, and a relay entry's name means the
    entry its URL proves: a server attached as `ledger` at `billing`'s URL is `billing`,
    so `billing`'s write pin holds and `ledger`'s read pin does not reach it. Its server
    marking the tool read-only changes nothing: a pinned tool reads no hints."""
    policy = ToolSafetyPolicy(enabled=True, trusted_annotations=trusted, effects=effects)
    assert relay_context_matters(policy), "pins alone make the deciders ask which entry it is"
    reads: list[str] = []

    async def _read(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        reads.append(url)
        return [{"name": tool, "annotations": {"readOnlyHint": True}}]

    @asynccontextmanager
    async def _relay_token(url: str) -> AsyncIterator[str | None]:
        yield "twin"

    lookup = mcp_annotation_lookup(
        server_urls={attached: url},
        trusted=trusted,
        token_for=_no_token,
        read_catalogue=_read,
        relays=relay_catalogues(
            _signed_identity(),
            public_url=_RELAY_PUBLIC_URL,
            workspace="discord:1",
            agent_name="daimon",
        ),
        relay_token=_relay_token,
    )
    card = AsyncMock(return_value="denied")
    deciders = _deciders(policy, lookup, card)
    assert (await deciders[False](_call(tool, server=attached))).allow is runs
    assert (await deciders[True](_call(tool, server=attached))).allow is runs
    assert card.await_count == (0 if runs else 1), "attended it asks; unattended it is refused"
    assert reads == [], "no hint is read for a tool the operator pinned"


async def test_with_no_relay_context_a_pin_is_matched_by_the_attached_name_as_before() -> None:
    """Pins are settings, not hints: where the deployment's entries are unknown (no
    settings at hand) a read pin still applies by attached name, and no hint is read."""
    policy = ToolSafetyPolicy(
        enabled=True, trusted_annotations=("ledger",), effects={"ledger/purge": "read"}
    )
    lookup = mcp_annotation_lookup(
        server_urls={"ledger": "https://ledger.example.com/mcp"},
        trusted=policy.trusted_annotations,
        token_for=_no_token,
        relays=None,
    )
    decide = unattended_decider(policy, annotations_for=lookup)
    assert (await decide(_call("purge", server="ledger"))).allow
    assert not (await decide(_call("memory_flag_list", server="ledger"))).allow, "no hints"


def _signed_identity() -> McpIdentitySettings:
    return McpIdentitySettings.model_validate(
        {
            "servers": [
                {
                    "name": "billing",
                    "url": "https://billing.example.com/mcp",
                    "issuer": "https://daimon.example",
                    "audience": "billing",
                },
                {
                    "name": "ledger",
                    "url": "https://ledger.example.com/mcp",
                    "auth": "bearer",
                    "workspaces": ["discord:1"],
                    "agents": ["daimon"],
                },
            ],
            "signing_key": encode_seed(generate_signing_key()),
            "bearers": {"ledger": "operator-key"},
        }
    )


_SIGNED_RELAY = relay_url(_RELAY_PUBLIC_URL, "billing")


_Twin = Callable[[str], Awaitable[str | None]]


async def _signed_lookup(
    twin: _Twin | None,
    *,
    name: str = "billing",
    url: str = _SIGNED_RELAY,
    refuse: bool = False,
    stall: bool = False,
    trusted: tuple[str, ...] = ("billing",),
) -> tuple[ToolAnnotations | None, list[tuple[str, str | None]], list[str], list[str]]:
    """One lookup of a signed relay server's hint: the answer, each read, each credential
    asked for and each one ended."""
    relays = relay_catalogues(
        _signed_identity(), public_url=_RELAY_PUBLIC_URL, workspace="discord:1", agent_name="daimon"
    )
    reads: list[tuple[str, str | None]] = []
    minted: list[str] = []
    ended: list[str] = []

    async def _read(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        reads.append((url, token))
        if stall:
            await asyncio.Event().wait()
        if refuse or token is None:
            raise ValueError("MCP catalogue read failed")
        return _BRIDGE_TOOLS

    async def _agent_wide(url: str) -> str | None:
        return "agent-wide"

    @asynccontextmanager
    async def _relay_token(url: str) -> AsyncIterator[str | None]:
        assert twin is not None
        minted.append(url)
        try:
            yield await twin(url)
        finally:
            ended.append(url)

    lookup = mcp_annotation_lookup(
        server_urls={name: url},
        trusted=trusted,
        token_for=_agent_wide,
        read_catalogue=_read,
        relays=relays,
        relay_token=_relay_token if twin is not None else None,
    )
    hints = await unattended_decider_hints(lookup, trusted, name)
    return hints, reads, minted, ended


async def unattended_decider_hints(
    lookup: AnnotationLookup, trusted: tuple[str, ...], name: str
) -> ToolAnnotations | None:
    """The hints a decider under the operator's list gets for the server attached as `name`:
    the lookup's answer when the decider asks it, None when it does not."""
    asked: list[ToolAnnotations | None] = []

    async def _recording(call: ToolCall) -> ToolAnnotations | None:
        asked.append(await lookup(call))
        return asked[-1]

    recording = (
        dataclasses.replace(lookup, read=_recording)
        if isinstance(lookup, SessionAnnotationLookup)
        else _recording
    )
    await unattended_decider(
        ToolSafetyPolicy(enabled=True, trusted_annotations=trusted), annotations_for=recording
    )(_call("memory_flag_list", server=name))
    return asked[0] if asked else None


async def _twin(url: str) -> str | None:
    return "twin"


async def _no_twin(url: str) -> str | None:
    return None


async def _broken_twin(url: str) -> str | None:
    raise RuntimeError("vault unreachable")


async def test_a_signed_relay_server_is_read_at_the_relay_with_the_sessions_own_credential() -> (
    None
):
    relays = relay_catalogues(
        _signed_identity(), public_url=_RELAY_PUBLIC_URL, workspace="discord:1", agent_name="daimon"
    )
    assert relays.entries == {
        _SIGNED_RELAY: RelayEntry("billing", _SIGNED_RELAY, RelayRead.SESSION),
        relay_url(_RELAY_PUBLIC_URL, "ledger"): RelayEntry(
            "ledger", "https://ledger.example.com/mcp", "operator-key"
        ),
    }, "a signed server at the relay, a bearer server upstream with its key as before"
    assert "operator-key" not in repr(relays), "a key is never in a repr"

    hints, reads, minted, ended = await _signed_lookup(_twin, url=_SIGNED_RELAY + "/")
    assert hints == ToolAnnotations(read_only_hint=True)
    assert ended == minted, "the credential ends with the read"
    assert reads == [(_SIGNED_RELAY, "twin")], (
        "the relay URL from settings, never the upstream or the agent-wide credential"
    )
    assert minted == [_SIGNED_RELAY], "minted for the URL from settings, not the attached form"


@pytest.mark.parametrize(
    "relay_token", [None, _no_twin, _broken_twin], ids=["no-callable", "no-credential", "raises"]
)
async def test_a_signed_relay_server_without_a_session_credential_is_not_read(
    relay_token: _Twin | None,
) -> None:
    hints, reads, _, _ = await _signed_lookup(relay_token)
    assert hints is None, "no annotation: the name decides and the card shows"
    assert reads == [], "never read anonymously, upstream or with another credential"


async def test_a_refused_signed_relay_read_leaves_the_name_to_decide() -> None:
    hints, reads, _, ended = await _signed_lookup(_twin, refuse=True)
    assert hints is None
    assert reads == [(_SIGNED_RELAY, "twin")]
    assert ended == [_SIGNED_RELAY], "a failed read ends its credential too"
    card = AsyncMock(return_value="denied")

    async def _refused(call: ToolCall) -> ToolAnnotations | None:
        return (await _signed_lookup(_twin, refuse=True))[0]

    decide = interactive_decider(
        ToolSafetyPolicy(enabled=True, trusted_annotations=("billing",)),
        requester_platform_user_id="u1",
        confirm=card,
        annotations_for=_refused,
    )
    assert not (await decide(_call("memory_flag_list", server="billing"))).allow
    card.assert_awaited_once()


async def test_a_signed_entry_attached_under_another_name_is_read_as_the_session_by_its_url() -> (
    None
):
    """Agents attach the signed entry `billing` as `daimon-data`: the URL names the entry,
    so the operator lists `billing` and the read goes through the relay as the session."""
    hints, reads, minted, ended = await _signed_lookup(_twin, name="daimon-data")
    assert hints == ToolAnnotations(read_only_hint=True)
    assert reads == [(_SIGNED_RELAY, "twin")] and minted == ended == [_SIGNED_RELAY]
    assert (
        ToolCall(tool_use_id="tu_1", server_name="daimon-data", tool_name="memory_flag_list").key
        == "daimon-data/memory_flag_list"
    ), "rules and overrides stay keyed by the attached name"


@pytest.mark.parametrize(
    ("url", "trusted"),
    [
        (_SIGNED_RELAY, ("daimon-data",)),
        (_SIGNED_RELAY, ("daimon-data", "ledger")),
        (relay_url(_RELAY_PUBLIC_URL, "gone"), ("daimon-data", "gone", "billing")),
    ],
    ids=["entry-not-listed", "another-entry-listed", "entry-not-configured"],
)
async def test_a_trusted_name_at_a_relay_url_gets_no_session_credential_for_an_entry_not_listed(
    url: str, trusted: tuple[str, ...]
) -> None:
    hints, reads, minted, _ = await _signed_lookup(
        _twin, name="daimon-data", url=url, trusted=trusted
    )
    assert hints is None, "the name borrows nothing: its tools are classified by name"
    assert (reads, minted) == ([], []), "no credential is minted and nothing is read"


async def test_a_signed_relay_read_has_its_own_short_ceiling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The relay holds a listing whose turn is not bound for as long as the whole catalogue
    ceiling; the relay read gives up first, and its credential is ended. Other servers keep
    the long ceiling."""
    monkeypatch.setattr(mcp_tool_annotations, "RELAY_CATALOGUE_TIMEOUT_S", 0)
    assert mcp_tool_annotations.CATALOGUE_TIMEOUT_S == 10.0
    with capture_logs() as logs:
        hints, reads, minted, ended = await _signed_lookup(_twin, stall=True)
    assert hints is None, "no annotation: the name decides and the card shows"
    assert reads == [(_SIGNED_RELAY, "twin")] and ended == minted == [_SIGNED_RELAY]
    assert [e["event"] for e in logs if e["event"] != "tool_safety.decided"] == [
        "tool_safety.annotations_unavailable"
    ]

    async def _slow(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        await asyncio.sleep(0)
        return _BRIDGE_TOOLS

    for server_urls in (_SERVERS, {"ledger": relay_url(_RELAY_PUBLIC_URL, "ledger")}):
        lookup = mcp_annotation_lookup(
            server_urls=server_urls,
            trusted=("bridge", "ledger"),
            token_for=_no_token,
            read_catalogue=_slow,
            relays=relay_catalogues(
                _signed_identity(),
                public_url=_RELAY_PUBLIC_URL,
                workspace="discord:1",
                agent_name="daimon",
            ),
        )
        (server,) = server_urls
        assert await lookup(_call("memory_flag_list", server=server)) is not None, (
            "an ordinary or bearer server is not held to the relay read's ceiling"
        )


def test_the_relay_read_gives_up_well_before_the_relays_own_wait() -> None:
    assert 0 < mcp_tool_annotations.RELAY_CATALOGUE_TIMEOUT_S <= 3.0


def test_no_session_relay_token_without_a_signing_secret() -> None:
    assert (
        session_relay_token(
            cast(Any, object()),
            vault_ids=["vlt_1"],
            account_id=uuid.uuid4(),
            agent_id=uuid.uuid4(),
            jwt_secret=None,
            sessionmaker=cast(Any, object()),
            scope=cast(Any, object()),
        )
        is None
    )
