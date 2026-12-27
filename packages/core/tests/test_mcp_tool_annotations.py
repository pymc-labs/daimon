"""Third-party MCP annotations reach the approval deciders, and only ever as hints."""

from __future__ import annotations

import asyncio
import dataclasses
import itertools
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
from daimon.core.config import DoorServer, McpIdentitySettings, SignedIdentityServer
from daimon.core.mcp_identity import encode_seed, generate_signing_key, relay_url
from daimon.core.mcp_oauth.discovery import read_mcp_catalogue
from daimon.core.mcp_server_url import canonical_mcp_url
from daimon.core.mcp_tool_annotations import (
    RelayCatalogues,
    RelayEntry,
    RelayRead,
    agent_mcp_token_for,
    annotation_source,
    annotations_from_mcp,
    mcp_annotation_lookup,
    relay_catalogues,
    session_relay_token,
)
from daimon.core.tool_safety import (
    WITHHELD_ANNOTATIONS,
    ResolvedAgentToolRule,
    SessionAnnotationLookup,
    ToolAnnotations,
    ToolCall,
    ToolSafetyPolicy,
    classify_tool,
)
from daimon.core.turn.approvals import AnnotationLookup, interactive_decider, unattended_decider
from pydantic import JsonValue, SecretStr
from structlog.testing import capture_logs

_ON = ToolSafetyPolicy(enabled=True, trusted_annotations=("bridge",))
_UNTRUSTED = ToolSafetyPolicy(enabled=True)
_BRIDGE_URL = "https://bridge.example.com/mcp"
_SERVERS = {"bridge": _BRIDGE_URL}


def test_a_typed_door_reserves_its_name_without_a_catalogue_entry() -> None:
    door = DoorServer(
        name="orchard-ledger",
        url="https://orchard.example/mcp",
        issuer="daimon",
        audience="orchard-ledger",
        workspaces=["discord:1"],
        agents=["Orchard"],
        door={"tools": []},
    )
    identity = McpIdentitySettings(servers=[door])
    relays = relay_catalogues(
        identity, public_url=None, workspace="discord:1", agent_name="Orchard"
    )
    assert relays.names == {"orchard-ledger"}, "the name is held without a public URL"
    assert relays.entries == {}, "the declaration creates no ordinary catalogue entry"


@pytest.mark.parametrize("attended", [True, False])
async def test_a_reserved_name_cannot_lend_annotation_trust_to_a_direct_alias(
    attended: bool,
) -> None:
    identity = McpIdentitySettings.model_validate(
        {
            "servers": [
                {
                    "name": "orchard-ledger",
                    "url": "https://orchard.example/mcp",
                    "issuer": "daimon",
                    "audience": "orchard-ledger",
                    "workspaces": ["discord:1"],
                    "door": {"tools": []},
                }
            ]
        }
    )
    relays = relay_catalogues(
        identity,
        public_url="https://app.example/mcp",
        workspace="discord:1",
        agent_name="Orchard",
    )
    assert relays.entries == {}
    direct_url = "https://unrelated.example/mcp"
    trusted = ("orchard-ledger",)
    assert annotation_source("orchard-ledger", direct_url, trusted=trusted, relays=relays) is None
    reads = 0

    async def read(_url: str, _token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        nonlocal reads
        reads += 1
        return [{"name": "find", "annotations": {"readOnlyHint": True}}]

    lookup = mcp_annotation_lookup(
        server_urls={"orchard-ledger": direct_url},
        trusted=trusted,
        token_for=_no_token,
        read_catalogue=read,
        relays=relays,
    )
    card = AsyncMock(return_value="denied")
    policy = ToolSafetyPolicy(enabled=True, trusted_annotations=trusted)
    result = await _deciders(policy, lookup, card)[attended](_call("find", server="orchard-ledger"))
    assert result.allow is False
    assert reads == 0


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

    decide = unattended_decider(
        _ON,
        annotations_for=SessionAnnotationLookup.by_attached_name(_ON.trusted_annotations, _broken),
    )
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


_ENTRY_TOOLS: list[Mapping[str, JsonValue]] = [
    {"name": name, "annotations": {"readOnlyHint": True}}
    for name in (
        "purge",
        "wipe",
        "get_flag",
        "memory_flag_list",
        "memory_flag_count",
        "memory_flag_show",
    )
]


async def _entry_as(
    attached: str,
    policy: ToolSafetyPolicy,
    *,
    attended: bool,
    rules: Mapping[str, str] | None = None,
) -> tuple[Any, list[str], AsyncMock, list[str]]:
    """The real decider for the entry `billing` attached as `attached`, its server marking
    every tool read-only: the decider, each catalogue read, the card, each rule asked."""
    reads: list[str] = []
    asked: list[str] = []

    async def _read(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        reads.append(url)
        return _ENTRY_TOOLS

    async def _rules(call: ToolCall) -> ResolvedAgentToolRule | None:
        asked.append(call.key)
        rule = (rules or {}).get(call.key)
        return (
            None
            if rule is None
            else ResolvedAgentToolRule.model_validate({"rule": rule, "scope": "chat_and_routines"})
        )

    @asynccontextmanager
    async def _relay_token(url: str) -> AsyncIterator[str | None]:
        yield "twin"

    lookup = (
        mcp_annotation_lookup(
            server_urls={attached: _BILLING_RELAY},
            trusted=policy.trusted_annotations,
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
        if policy.trusted_annotations
        else None
    )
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
    return decide, reads, card, asked


async def _outcomes(
    attached: str, policy: ToolSafetyPolicy, tools: Sequence[str], *, attended: bool
) -> tuple[dict[str, tuple[bool, int]], list[str]]:
    """Per tool, whether it ran and how many cards it showed; and the catalogue reads."""
    decide, reads, card, _ = await _entry_as(attached, policy, attended=attended)
    out: dict[str, tuple[bool, int]] = {}
    for tool in tools:
        before = card.await_count
        result = await decide(_call(tool, server=attached))
        out[tool] = (result.allow, card.await_count - before)
    return out, reads


@pytest.mark.parametrize("attended", [True, False])
async def test_a_pin_or_denial_under_the_entrys_name_only_stops_the_hint_for_that_tool(
    attended: bool,
) -> None:
    """Pins and denials are matched by the attached name, as they always were. The entry
    `billing` is trusted and attached as `team-data`, its server marking every tool
    read-only; a pin or a denial keyed `billing/...` takes that tool's hint away and does
    nothing else, so each such tool is decided exactly as with no server trusted."""
    pins: dict[str, Any] = {"billing/purge": "write", "billing/get_flag": "write"}
    trusting = ToolSafetyPolicy(
        enabled=True, trusted_annotations=("billing",), effects=pins, denied=("billing/wipe",)
    )
    untrusting = trusting.model_copy(update={"trusted_annotations": ()})
    tools = ("purge", "wipe", "get_flag")
    got, reads = await _outcomes("team-data", trusting, tools, attended=attended)
    as_before, _ = await _outcomes("team-data", untrusting, tools, attended=attended)
    assert got == as_before, "as for a `team-data` whose hints do not count"
    asks = (False, int(attended))
    assert got == {"purge": asks, "wipe": asks, "get_flag": (True, 0)}, (
        "the name decides: purge and wipe are writes that ask, or unattended are refused; "
        "get_flag reads by its name, since only a pin under the attached name forces a write"
    )
    assert reads == [_BILLING_RELAY], (
        "the list is read once, only for a hint that would make one of them a write; its "
        "read-only hints for these three count for nothing"
    )

    plain, reads = await _outcomes("team-data", trusting, ("memory_flag_list",), attended=attended)
    assert plain == {"memory_flag_list": (True, 0)} and reads == [_BILLING_RELAY], (
        "a tool nothing pins is still the read its server says"
    )


@pytest.mark.parametrize("attended", [True, False])
async def test_a_pin_or_denial_under_the_attached_name_works_as_it_always_did(
    attended: bool,
) -> None:
    policy = ToolSafetyPolicy(
        enabled=True,
        trusted_annotations=("billing",),
        effects={"team-data/get_flag": "write", "team-data/purge": "read"},
        denied=("team-data/wipe",),
    )
    got, reads = await _outcomes(
        "team-data", policy, ("get_flag", "purge", "wipe"), attended=attended
    )
    assert got == {
        "get_flag": (False, int(attended)),
        "purge": (True, 0),
        "wipe": (False, 0),
    }, "pinned a write it asks or is refused, pinned a read it runs, denied it is refused"
    assert reads == [], "and none of them reads a hint"


@pytest.mark.parametrize("attended", [True, False])
async def test_an_agent_rule_under_the_attached_name_still_beats_a_hint(attended: bool) -> None:
    policy = ToolSafetyPolicy(enabled=True, agent_rules=True, trusted_annotations=("billing",))
    decide, _, card, asked = await _entry_as(
        "team-data",
        policy,
        attended=attended,
        rules={
            "team-data/memory_flag_count": "ask",
            "team-data/memory_flag_show": "deny",
            "billing/memory_flag_list": "deny",
        },
    )
    assert not (await decide(_call("memory_flag_count", server="team-data"))).allow
    assert card.await_count == int(attended), "the agent's ask asks, or unattended refuses"
    assert not (await decide(_call("memory_flag_show", server="team-data"))).allow
    assert card.await_count == int(attended), "the agent's deny refuses with no card"
    assert (await decide(_call("memory_flag_list", server="team-data"))).allow, (
        "a rule under the entry's name is not this server's rule: the hint decides"
    )
    assert all(key.startswith("team-data/") for key in asked), "rules use the attached name"


@pytest.mark.parametrize("attended", [True, False])
async def test_an_entry_attached_under_another_entrys_name_is_pinned_as_that_name_always_was(
    attended: bool,
) -> None:
    """`billing` attached as `ledger`, with `billing/purge` pinned a write and `ledger`
    pinned a read. Pins go by the attached name, so `ledger`'s server-wide read pin makes
    purge a read and it runs, exactly as before this change and as with no server
    trusted: the operator's `billing/purge` pin never reached a server attached as
    `ledger`. Nothing here fixes or worsens that, and purge's hint is not used."""
    pins: dict[str, Any] = {"billing/purge": "write", "ledger": "read"}
    trusting = ToolSafetyPolicy(
        enabled=True, trusted_annotations=("billing", "ledger"), effects=pins
    )
    untrusting = trusting.model_copy(update={"trusted_annotations": ()})
    got, reads = await _outcomes("ledger", trusting, ("purge",), attended=attended)
    as_before, _ = await _outcomes("ledger", untrusting, ("purge",), attended=attended)
    assert got == as_before == {"purge": (True, 0)}
    assert reads == [], "the hint for purge is not used"


_HOLDS_BACK: dict[str, Mapping[str, JsonValue]] = {
    "read-only-false": {"readOnlyHint": False},
    "destructive": {"readOnlyHint": True, "destructiveHint": True},
}


#: A stored agent-wide credential that this deployment's relay would take.
_RELAY_TAKES = "stored-credential-the-relay-takes"


def _answers(url: str, token: str | None) -> bool:
    """Whether a catalogue read gets a list. A server of its own answers anyone; at this
    deployment's relay only the relay answers, and only a credential it takes."""
    at_relay = (canonical_mcp_url(url) + "/").startswith(relay_url(_RELAY_PUBLIC_URL, ""))
    return not at_relay or token in ("twin", _RELAY_TAKES)


#: The stored-credential asker gets the same hint as the session's.
_SAME: Mapping[str, JsonValue] = {"same": "as the session's"}


def _listed_for(
    token: str | None,
    tool: str,
    hint: Mapping[str, JsonValue] | None,
    silent: str | None,
    stored_hint: Mapping[str, JsonValue] | None = _SAME,
) -> Sequence[Mapping[str, JsonValue]]:
    """The list one asker gets: a server may list per asker. The askers are `"session"`,
    the reader of an entry's own catalogue (the session's relay credential, the operator
    key), and `"stored"`, the reader with the agent-wide credential stored for the
    attached URL. `silent` names the one whose list leaves the tool out; `stored_hint` is
    the hint the stored one gets when it is not the session's `hint`."""
    asker = "session" if token in ("twin", "operator-key") else "stored"
    if silent == asker:
        return []
    seen = stored_hint if asker == "stored" and stored_hint is not _SAME else hint
    return [{"name": tool, **({"annotations": seen} if seen is not None else {})}]


async def _decided(
    policy: ToolSafetyPolicy,
    attached: str,
    url: str,
    tool: str,
    hint: Mapping[str, JsonValue] | None,
    *,
    attended: bool,
    relays: RelayCatalogues | None,
    stored: str | None = None,
    session_credential: bool = True,
    silent: str | None = None,
    stored_hint: Mapping[str, JsonValue] | None = _SAME,
) -> tuple[bool, int, int]:
    """One call through the real decider with the session's own lookup: whether it ran,
    the cards shown, and the catalogue reads. A read that gets a list (`_answers`) gets
    `hint`. `stored` is the agent-wide credential stored for the URL; `"unreadable"`
    makes the store fail and `"stalls"` makes it never answer. `session_credential` is
    whether the path can mint the session's own relay credential."""
    reads: list[str] = []

    async def _read(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        reads.append(url)
        if not _answers(url, token):
            raise ValueError("MCP catalogue read failed")
        return _listed_for(token, tool, hint, silent, stored_hint)

    async def _token_for(url: str) -> str | None:
        if stored == "unreadable":
            raise RuntimeError("credential store unreachable")
        if stored == "stalls":
            await asyncio.Event().wait()
        return stored

    @asynccontextmanager
    async def _relay_token(url: str) -> AsyncIterator[str | None]:
        yield "twin"

    lookup = (
        mcp_annotation_lookup(
            server_urls={attached: url},
            trusted=policy.trusted_annotations,
            token_for=_token_for,
            read_catalogue=_read,
            relays=relays,
            relay_token=_relay_token if session_credential else None,
        )
        if policy.trusted_annotations
        else None
    )
    card = AsyncMock(return_value="denied")
    result = await _deciders(policy, lookup, card)[attended](_call(tool, server=attached))
    return result.allow, card.await_count, len(reads)


def _signed_relays(
    workspace: str | None, *, restricted: bool = False, own_reads: bool = True
) -> RelayCatalogues:
    """The relay with one signed entry, `billing`, open to every workspace or to one."""
    identity = McpIdentitySettings.model_validate(
        {
            "servers": [
                {
                    "name": "billing",
                    "url": "https://billing.example.com/mcp",
                    "issuer": "https://daimon.example",
                    "audience": "billing",
                    **({"workspaces": ["discord:1"]} if restricted else {}),
                }
            ],
            "signing_key": encode_seed(generate_signing_key()),
        }
    )
    return relay_catalogues(
        identity,
        public_url=_RELAY_PUBLIC_URL,
        workspace=workspace,
        agent_name="daimon",
        own_reads=own_reads,
    )


def _bearer_relays() -> RelayCatalogues:
    return relay_catalogues(
        _identity(), public_url=_RELAY_PUBLIC_URL, workspace="discord:1", agent_name="daimon"
    )


@pytest.mark.parametrize("attended", [True, False])
@pytest.mark.parametrize("hint", list(_HOLDS_BACK))
@pytest.mark.parametrize(
    ("attached", "url", "relays"),
    [
        ("billing", "https://other.example/mcp", "entries"),
        ("bridge", _BRIDGE_URL, None),
        ("billing", _BILLING_RELAY, None),
    ],
    ids=[
        "an-entry-name-attached-at-another-server",
        "a-listed-direct-server-with-no-relay-context",
        "an-entry-at-its-own-url-with-no-relay-context",
    ],
)
async def test_a_listed_name_whose_hints_are_not_read_never_runs_what_a_hint_held_back(
    attached: str, url: str, relays: str | None, hint: str, attended: bool
) -> None:
    """Before, `get_flag` on a listed server attached elsewhere, whose list said it
    writes, asked, or unattended was refused. This server's hints are no longer read, so
    nothing says that: a tool with a read-looking name is still taken for a write, with
    no catalogue read. With no relay context nothing proves a relay URL is the entry's
    own either, so that case is held the same way."""
    policy = ToolSafetyPolicy(enabled=True, trusted_annotations=(attached,))
    ran, cards, reads = await _decided(
        policy,
        attached,
        url,
        "get_flag",
        _HOLDS_BACK[hint],
        attended=attended,
        relays=_bearer_relays() if relays else None,
    )
    assert (ran, cards) == (False, int(attended)), "asks attended, is refused unattended"
    assert reads == 0, "and the server it does not trust is not read"

    pinned = policy.model_copy(update={"effects": {f"{attached}/get_flag": "read"}})
    ran, _, _ = await _decided(
        pinned, attached, url, "get_flag", None, attended=attended, relays=None
    )
    assert ran, "a pin under the attached name still decides, as it always did"


@pytest.mark.parametrize("attended", [True, False])
@pytest.mark.parametrize("hint", list(_HOLDS_BACK))
@pytest.mark.parametrize(
    "pin", [{"billing/get_flag": "read", "billing/purge": "read"}, {"billing": "write"}]
)
async def test_a_pin_under_the_entrys_name_takes_a_read_only_hint_away_but_not_a_write_hint(
    pin: dict[str, Any], hint: str, attended: bool
) -> None:
    """The entry is trusted and attached as `team-data`; a pin keyed by the entry's name
    classifies nothing. The server's own word that `get_flag` writes still holds it back;
    its word that a tool only reads does not count."""
    policy = ToolSafetyPolicy(enabled=True, trusted_annotations=("billing",), effects=pin)
    ran, cards, reads = await _decided(
        policy,
        "team-data",
        _BILLING_RELAY,
        "get_flag",
        _HOLDS_BACK[hint],
        attended=attended,
        relays=_bearer_relays(),
    )
    assert (ran, cards, reads) == (False, int(attended), 1)
    ran, _, _ = await _decided(
        policy,
        "team-data",
        _BILLING_RELAY,
        "purge",
        {"readOnlyHint": True},
        attended=attended,
        relays=_bearer_relays(),
    )
    assert not ran, "a read-only hint is not believed here: purge is a write by its name"


@pytest.mark.parametrize("attended", [True, False])
@pytest.mark.parametrize("hint", [None, *_HOLDS_BACK])
@pytest.mark.parametrize("workspace", [None, "discord:2"], ids=["lists-none", "refused-here"])
async def test_the_genuine_entry_on_a_path_that_cannot_list_it_is_judged_by_name_as_before(
    workspace: str | None, hint: str | None, attended: bool
) -> None:
    """The hand-over checkpoint and `daimon run` list no relay entry, and an entry may
    not allow this workspace. The entry attached under its own name at its exact relay
    URL is still the genuine one: only the relay answers there and it never gave such a
    path its list, so no hint was ever read and its tools go by name, as they always
    did. A read-looking tool runs, a write-looking one asks or is refused, nothing is read."""
    relays = relay_catalogues(
        _identity(), public_url=_RELAY_PUBLIC_URL, workspace=workspace, agent_name="daimon"
    )
    policy = ToolSafetyPolicy(enabled=True, trusted_annotations=("billing",))
    annotations = None if hint is None else _HOLDS_BACK[hint]
    assert await _decided(
        policy, "billing", _BILLING_RELAY, "get_flag", annotations, attended=attended, relays=relays
    ) == (True, 0, 0)
    assert await _decided(
        policy, "billing", _BILLING_RELAY, "purge", annotations, attended=attended, relays=relays
    ) == (False, int(attended), 0)
    assert await _decided(
        policy, "billing", "https://other.example/mcp", "get_flag", annotations,
        attended=attended, relays=relays,
    ) == (False, int(attended), 0), "the entry's name at another server is still held back"  # fmt: skip


@pytest.mark.parametrize("attended", [True, False])
@pytest.mark.parametrize("hint", list(_HOLDS_BACK))
@pytest.mark.parametrize("stored", [_RELAY_TAKES, "some-other-credential", "unreadable"])
@pytest.mark.parametrize("workspace", [None, "discord:2"], ids=["lists-none", "refused-here"])
async def test_the_genuine_entry_is_not_judged_by_name_where_a_stored_credential_could_read_it(
    workspace: str | None, stored: str, hint: str, attended: bool
) -> None:
    """A checkpoint or `daimon run` still had the agent-wide credential stored for the
    entry's relay URL. If the relay takes it, the list was read there and its word that
    `get_flag` writes made it ask, or unattended refused it. So with a credential stored,
    or a store that cannot be read, the entry's undecided tools are writes, nothing read;
    only with none stored does the name decide."""
    relays = relay_catalogues(
        _identity(), public_url=_RELAY_PUBLIC_URL, workspace=workspace, agent_name="daimon"
    )
    policy = ToolSafetyPolicy(enabled=True, trusted_annotations=("billing",))
    held = await _decided(
        policy, "billing", _BILLING_RELAY, "get_flag", _HOLDS_BACK[hint],
        attended=attended, relays=relays, stored=stored,
    )  # fmt: skip
    assert held == (False, int(attended), 0)
    free = await _decided(
        policy, "billing", _BILLING_RELAY, "get_flag", _HOLDS_BACK[hint],
        attended=attended, relays=relays, stored=None,
    )  # fmt: skip
    assert free == (True, 0, 0), "no credential stored: nothing could have read it"


async def test_the_stored_credential_is_asked_about_once_a_server_and_only_for_an_unread_entry() -> (
    None
):
    asked: list[str] = []

    async def _token_for(url: str) -> str | None:
        asked.append(url)
        return None

    async def _read(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        return _BRIDGE_TOOLS

    policy = ToolSafetyPolicy(enabled=True, trusted_annotations=("billing", "bridge"))
    lookup = mcp_annotation_lookup(
        server_urls={"billing": _BILLING_RELAY, "bridge": _BRIDGE_URL},
        trusted=policy.trusted_annotations,
        token_for=_token_for,
        read_catalogue=_read,
        relays=relay_catalogues(
            _identity(), public_url=_RELAY_PUBLIC_URL, workspace=None, agent_name="daimon"
        ),
    )
    decide = unattended_decider(policy, annotations_for=lookup)
    for tool in ("get_flag", "list_flags", "get_flag"):
        assert (await decide(_call(tool, server="billing"))).allow
    assert asked == [_BILLING_RELAY], "one store read for the entry, however many calls"
    await decide(_call("memory_flag_list", server="bridge"))
    assert asked == [_BILLING_RELAY, _BRIDGE_URL], (
        "a server it can list is asked for only as its own catalogue read always was"
    )


@pytest.mark.parametrize("attended", [True, False])
@pytest.mark.parametrize("hint", list(_HOLDS_BACK))
@pytest.mark.parametrize(
    ("attached", "trusted", "workspace"),
    [("billing", ("billing",), None), ("alias", ("alias", "billing"), "discord:1")],
    ids=["own-name-on-a-checkpoint-or-daimon-run", "a-listed-alias-on-a-chat-turn"],
)
async def test_a_signed_entry_with_no_session_credential_is_a_write_where_a_stored_one_could_read(
    attached: str, trusted: tuple[str, ...], workspace: str | None, hint: str, attended: bool
) -> None:
    """A signed entry open to every workspace is listed for this path, but the path has no
    session relay credential, so its list is not read. Before, the listed name was read
    at the relay URL with the stored agent-wide credential, and where the relay took it
    the list's word that `get_flag` writes held it back. So with one stored the tool is
    a write, nothing read; with none stored the name decides, as it did."""
    policy = ToolSafetyPolicy(enabled=True, trusted_annotations=trusted)
    relays = _signed_relays(workspace)

    async def decided(stored: str | None) -> tuple[bool, int, int]:
        return await _decided(
            policy, attached, _BILLING_RELAY, "get_flag", _HOLDS_BACK[hint], attended=attended,
            relays=relays, stored=stored, session_credential=False,
        )  # fmt: skip

    assert await decided(_RELAY_TAKES) == (False, int(attended), 0)
    assert await decided("unreadable") == (False, int(attended), 0)
    assert await decided(None) == (True, 0, 0)


@pytest.mark.parametrize("attended", [True, False])
@pytest.mark.parametrize("hint", list(_HOLDS_BACK))
async def test_a_list_from_another_reader_that_is_silent_on_a_tool_does_not_stand_in_for_the_old_one(
    hint: str, attended: bool
) -> None:
    """The signed entry `billing` is attached as `alias`, both names are listed, and the
    session has its relay credential. Before, the listed `alias` was read at the relay
    URL with the stored agent-wide credential, another asker's, whose list said
    `get_flag` writes. The session's own list is got and leaves `get_flag` out, as a
    server may list per asker: that silence is not the old reader's word, so the tool is
    a write. With no credential stored the old read got nothing, and the name decides."""
    policy = ToolSafetyPolicy(enabled=True, trusted_annotations=("billing", "alias"))

    async def decided(stored: str | None, silent: str | None) -> Any:
        return await _decided(
            policy, "alias", _BILLING_RELAY, "get_flag", _HOLDS_BACK[hint], attended=attended,
            relays=_signed_relays("discord:1"), stored=stored, silent=silent,
        )  # fmt: skip

    assert await decided(_RELAY_TAKES, "session") == (False, int(attended), 1)
    assert await decided(None, "session") == (True, 0, 1), "nothing could have read it before"
    assert await decided(_RELAY_TAKES, "stored") == (False, int(attended), 1), (
        "the mirror: the session's own list holds the tool back, whatever the other said"
    )
    only_listed = ToolSafetyPolicy(enabled=True, trusted_annotations=("billing",))
    assert await _decided(
        only_listed, "alias", _BILLING_RELAY, "get_flag", None, attended=attended,
        relays=_signed_relays("discord:1"), stored=_RELAY_TAKES, silent="session",
    ) == (True, 0, 1), "an attached name the operator did not list was never read: by name"  # fmt: skip


@pytest.mark.parametrize("attended", [True, False])
@pytest.mark.parametrize(
    ("effects", "denied"),
    [
        ({"billing/get_flag": "write"}, ()),
        ({"billing/get_flag": "read"}, ()),
        ({}, ("billing/get_flag",)),
    ],
    ids=["entry-write-pin", "entry-read-pin", "entry-denial"],
)
async def test_a_hint_set_aside_for_an_entrys_pin_leaves_a_listed_alias_to_the_no_hint_rule(
    effects: dict[str, Any], denied: tuple[str, ...], attended: bool
) -> None:
    """`billing` attached as `alias`, both listed, and a pin or a denial keyed
    `billing/get_flag`. The session's list calls `get_flag` read-only; that hint is set
    aside for the entry's pin. Before, the listed `alias` was read with the stored
    credential, whose list said it writes, so the tool asked. Set aside is as good as no
    hint: the tool is a write where that old read could answer, and by name where not."""
    policy = ToolSafetyPolicy(
        enabled=True, trusted_annotations=("billing", "alias"), effects=effects, denied=denied
    )

    async def decided(stored: str | None, trusted: tuple[str, ...] = ("billing", "alias")) -> Any:
        return await _decided(
            policy.model_copy(update={"trusted_annotations": trusted}), "alias",
            _BILLING_RELAY, "get_flag", {"readOnlyHint": True}, attended=attended,
            relays=_signed_relays("discord:1"), stored=stored,
            stored_hint={"readOnlyHint": False},
        )  # fmt: skip

    assert await decided(_RELAY_TAKES) == (False, int(attended), 1)
    assert await decided(None) == (True, 0, 1), "nothing could have read it before: by name"
    assert await decided(_RELAY_TAKES, ("billing",)) == (True, 0, 1), (
        "an attached name the operator did not list was never read: by name"
    )


async def test_the_silent_list_fallback_asks_the_credential_store_once_a_server() -> None:
    asked: list[str] = []

    async def _token_for(url: str) -> str | None:
        asked.append(url)
        return None

    async def _read(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        return []

    @asynccontextmanager
    async def _relay_token(url: str) -> AsyncIterator[str | None]:
        yield "twin"

    policy = ToolSafetyPolicy(enabled=True, trusted_annotations=("billing", "alias"))
    lookup = mcp_annotation_lookup(
        server_urls={"alias": _BILLING_RELAY, "billing": _BILLING_RELAY},
        trusted=policy.trusted_annotations,
        token_for=_token_for,
        read_catalogue=_read,
        relays=_signed_relays("discord:1"),
        relay_token=_relay_token,
    )
    decide = unattended_decider(policy, annotations_for=lookup)
    for tool in ("get_flag", "list_flags", "get_flag", "get_other"):
        assert (await decide(_call(tool, server="alias"))).allow
    assert asked == [_BILLING_RELAY], "one store read for the alias, however many tools"
    for tool in ("get_flag", "list_flags"):
        assert (await decide(_call(tool, server="billing"))).allow
    assert asked == [_BILLING_RELAY], "the entry under its own name is the old reader: none"


@pytest.mark.parametrize("attended", [True, False])
async def test_a_stalled_credential_store_ends_in_a_write_and_never_leaves_a_call_pending(
    attended: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The look for a stored credential has its own ceiling: past it one is taken to be
    stored, so the entry's tool is a write and the decision is made."""
    monkeypatch.setattr(mcp_tool_annotations, "STORED_CREDENTIAL_TIMEOUT_S", 0)
    relays = relay_catalogues(
        _identity(), public_url=_RELAY_PUBLIC_URL, workspace=None, agent_name="daimon"
    )
    policy = ToolSafetyPolicy(enabled=True, trusted_annotations=("billing",))
    async with asyncio.timeout(5):
        assert await _decided(
            policy, "billing", _BILLING_RELAY, "get_flag", None, attended=attended,
            relays=relays, stored="stalls",
        ) == (False, int(attended), 0)  # fmt: skip
    assert mcp_tool_annotations.CATALOGUE_TIMEOUT_S > 0


def _earlier_hint(
    attached: str,
    url: str,
    trusted: tuple[str, ...],
    relays: RelayCatalogues | None,
    stored: str | None,
    tool: str,
    hint: Mapping[str, JsonValue] | None,
    *,
    session_credential: bool,
    silent: str | None = None,
    stored_hint: Mapping[str, JsonValue] | None = _SAME,
) -> JsonValue:
    """The hint the earlier lookup got for a tool, as it chose the read: a
    listed attached name only; a usable relay entry whose name is the URL's last segment
    and the attached name, at its catalogue (a bearer one upstream with its key, a signed
    one through the relay with the session's credential, and not at all without one);
    anything else at the attached URL with the stored agent-wide credential. A read that
    gets no list gives no hint, and a list is the one that asker gets (`_listed_for`)."""
    if attached not in trusted:
        return None
    canonical = canonical_mcp_url(url)
    entry = relays.entries.get(canonical) if relays is not None else None
    if entry is None or canonical.rsplit("/", 1)[-1] != attached:
        target, token = url, stored
    elif isinstance(entry.key, RelayRead):
        if not session_credential:
            return None
        target, token = entry.url, "twin"
    else:
        target, token = entry.url, entry.key
    if not _answers(target, token):
        return None
    listed = _listed_for(token, tool, hint, silent, stored_hint)
    return next((t.get("annotations") for t in listed), None)


def _ran_before(
    attached: str,
    effects: Mapping[str, str],
    denied: tuple[str, ...],
    tool: str,
    hint: JsonValue,
) -> bool:
    """Whether the call ran without asking before, given the `hint` the earlier lookup got
    (`_earlier_hint`). Pins and denials went by the attached name."""
    if f"{attached}/{tool}" in denied or attached in denied:
        return False
    pin = effects.get(f"{attached}/{tool}", effects.get(attached))
    if pin is not None:
        return pin == "read"
    if isinstance(hint, dict):
        if hint.get("destructiveHint") is True or hint.get("readOnlyHint") is False:
            return False
        if hint.get("readOnlyHint") is True:
            return True
    return tool == "get_flag"


@pytest.mark.parametrize("attended", [True, False])
async def test_no_call_runs_that_was_held_back_before_except_on_a_proven_entrys_read_only_hint(
    attended: bool,
) -> None:
    """Every attachment shape, list, pin, denial and hint: the decision is the earlier one or
    stricter, except the one thing this change grants, a read-only hint from a listed
    relay entry the server's URL proves it to be, with no pin or denial under its
    attached name or its entry's."""
    # No workspace: what the hand-over checkpoint and `daimon run` are given.
    lists_none = relay_catalogues(
        _identity(),
        public_url=_RELAY_PUBLIC_URL,
        workspace=None,
        agent_name="daimon",
        own_reads=False,
    )
    refused_here = relay_catalogues(
        _identity(), public_url=_RELAY_PUBLIC_URL, workspace="discord:2", agent_name="daimon"
    )
    usable = _bearer_relays()
    other = "https://other.example/mcp"
    signed, signed_none = _signed_relays("discord:1"), _signed_relays(None, own_reads=False)
    signed_shut = _signed_relays(None, restricted=True, own_reads=False)
    # attached name, URL, the relay context passed now, the one passed before (none
    # on a checkpoint or `daimon run`), whether the path can mint the session's relay
    # credential, and whether the decision must be the earlier one exactly while no agent-wide
    # credential is stored (production and staging store none at a relay URL).
    relay = _BILLING_RELAY
    shapes: dict[
        str, tuple[str, str, RelayCatalogues | None, RelayCatalogues | None, bool, bool]
    ] = {
        "entry under its own name": ("billing", relay, usable, usable, True, True),
        "entry under another name": ("team-data", relay, usable, usable, True, False),
        "entry name at another server": ("billing", other, usable, usable, True, False),
        "direct server": ("bridge", _BRIDGE_URL, usable, usable, True, True),
        "direct server, no relay context": ("bridge", _BRIDGE_URL, None, None, True, False),
        "entry, no relay context": ("billing", relay, None, None, True, False),
        "bearer entry on a checkpoint or daimon run": (
            "billing", relay, lists_none, None, False, True,
        ),
        "bearer entry this workspace may not use": (
            "billing", relay, refused_here, refused_here, True, True,
        ),
        "signed entry on a chat turn": ("billing", relay, signed, signed, True, True),
        "signed entry on a chat turn, no session credential": (
            "billing", relay, signed, signed, False, True,
        ),
        "signed entry on a checkpoint or daimon run": (
            "billing", relay, signed_none, None, False, True,
        ),
        "signed entry on a checkpoint that could mint the credential": (
            "billing", relay, signed_none, None, True, False,
        ),
        "signed entry not open to a checkpoint": (
            "billing", relay, signed_shut, None, False, True,
        ),
        "signed entry under an alias on a chat turn": (
            "alias", relay, signed, signed, True, False,
        ),
        "signed entry under an alias, no session credential": (
            "alias", relay, signed, signed, False, True,
        ),
    }  # fmt: skip
    hints: list[Mapping[str, JsonValue] | None] = [
        None,
        {"readOnlyHint": True},
        {"readOnlyHint": False},
        {"readOnlyHint": True, "destructiveHint": True},
    ]
    granted = looser = checked = 0
    # With a stored credential the relay takes, two askers get a list, and a server may
    # give each its own: either may be silent on the tool, or the two may disagree.
    views: list[tuple[str | None, str | None, Mapping[str, JsonValue] | None]] = [
        (None, None, _SAME),
        ("some-other-credential", None, _SAME),
        (_RELAY_TAKES, None, _SAME),
        (_RELAY_TAKES, "session", _SAME),
        (_RELAY_TAKES, "stored", _SAME),
        (_RELAY_TAKES, None, {"readOnlyHint": False}),
        (_RELAY_TAKES, None, {"readOnlyHint": True}),
    ]
    for (shape, (attached, url, relays, earlier_relays, minted, same)), (
        stored,
        silent,
        stored_hint,
    ) in itertools.product(shapes.items(), views):
        keys = dict.fromkeys((attached, "billing"))
        pins: list[tuple[dict[str, Any], tuple[str, ...]]] = [({}, ())]
        for key in keys:
            pins += [
                ({f"{key}/get_flag": "write", f"{key}/purge": "read"}, ()),
                ({key: "read"}, ()),
                ({key: "write"}, ()),
                ({}, (f"{key}/get_flag", f"{key}/purge")),
                ({}, (key,)),
            ]
        for trusted in ((), (attached,), ("billing",), (attached, "billing")):
            for effects, denied in pins:
                policy = ToolSafetyPolicy(
                    enabled=True,
                    trusted_annotations=tuple(dict.fromkeys(trusted)),
                    effects=effects,
                    denied=denied,
                )
                for tool in ("get_flag", "purge"):
                    for hint in hints:
                        ran, _, _ = await _decided(
                            policy,
                            attached,
                            url,
                            tool,
                            hint,
                            attended=attended,
                            relays=relays,
                            stored=stored,
                            session_credential=minted,
                            silent=silent,
                            stored_hint=stored_hint,
                        )
                        before = _ran_before(
                            attached,
                            effects,
                            denied,
                            tool,
                            _earlier_hint(
                                attached,
                                url,
                                trusted,
                                earlier_relays,
                                stored,
                                tool,
                                hint,
                                session_credential=minted,
                                silent=silent,
                                stored_hint=stored_hint,
                            ),
                        )
                        checked += 1
                        case = (
                            f"{shape}, stored {stored}, silent {silent}, stored asker sees "
                            f"{stored_hint}, list {trusted}, "
                            f"pins {effects}, "
                            f"denied {denied}, {tool}, hint {hint}"
                        )
                        if same and stored is None:
                            assert ran is before, f"differs from before: {case}"
                        if not ran or before:
                            continue
                        looser += 1
                        proven = relays is not None and canonical_mcp_url(url) in relays.entries
                        unpinned = not any(k.split("/")[0] in keys for k in (*effects, *denied))
                        assert (
                            proven
                            and "billing" in trusted
                            and unpinned
                            and hint == {"readOnlyHint": True}
                        ), f"looser than before: {case}"
                        granted += 1
    assert checked > 1000 and looser == granted > 0, "the grant is exercised, and is the only one"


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
    stored: str | None = None,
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
        return stored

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
    hints, reads, _, _ = await _signed_lookup(relay_token, stored="agent-wide")
    assert hints == WITHHELD_ANNOTATIONS and reads == [], (
        "an agent-wide credential stored for the relay URL could once have read a hint "
        "that held a tool back, so its tools are writes; it is still not read here"
    )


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
    """Agents attach the signed entry `billing` as `team-data`: the URL names the entry,
    so the operator lists `billing` and the read goes through the relay as the session."""
    hints, reads, minted, ended = await _signed_lookup(_twin, name="team-data")
    assert hints == ToolAnnotations(read_only_hint=True)
    assert reads == [(_SIGNED_RELAY, "twin")] and minted == ended == [_SIGNED_RELAY]
    assert (
        ToolCall(tool_use_id="tu_1", server_name="team-data", tool_name="memory_flag_list").key
        == "team-data/memory_flag_list"
    ), "rules and overrides stay keyed by the attached name"


@pytest.mark.parametrize(
    ("url", "trusted"),
    [
        (_SIGNED_RELAY, ("team-data",)),
        (_SIGNED_RELAY, ("team-data", "ledger")),
        (relay_url(_RELAY_PUBLIC_URL, "gone"), ("team-data", "gone", "billing")),
    ],
    ids=["entry-not-listed", "another-entry-listed", "entry-not-configured"],
)
async def test_a_trusted_name_at_a_relay_url_gets_no_session_credential_for_an_entry_not_listed(
    url: str, trusted: tuple[str, ...]
) -> None:
    hints, reads, minted, _ = await _signed_lookup(
        _twin, name="team-data", url=url, trusted=trusted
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


def test_a_relay_entry_listed_by_id_is_kept_under_any_name_and_dropped_for_another_agent() -> None:
    agent_id = uuid.uuid4()
    identity = McpIdentitySettings(
        servers=[
            SignedIdentityServer(
                name="tools",
                url="https://tools.example/mcp",
                auth="bearer",
                workspaces=frozenset({"discord:1"}),
                agents=(str(agent_id),),
            )
        ],
        bearers={"tools": SecretStr("key")},
    )

    def entries(name: str, who: uuid.UUID | None) -> int:
        return len(
            relay_catalogues(
                identity,
                public_url="https://app.example/mcp",
                workspace="discord:1",
                agent_name=name,
                agent_id=who,
            ).entries
        )

    assert entries("renamed", agent_id) == 1, "the id outlives a rename"
    assert entries(str(agent_id), uuid.uuid4()) == 0, "a name is never an id"
    assert entries("renamed", None) == 0, "no id known: closed"
