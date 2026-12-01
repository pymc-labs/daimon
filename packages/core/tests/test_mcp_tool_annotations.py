"""Third-party MCP annotations reach the approval deciders, and only ever as hints."""

from __future__ import annotations

import asyncio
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
    RelayRead,
    agent_mcp_token_for,
    annotations_from_mcp,
    mcp_annotation_lookup,
    relay_catalogues,
    session_relay_token,
)
from daimon.core.tool_safety import ToolAnnotations, ToolCall, ToolSafetyPolicy, classify_tool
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


_mcp_annotation_lookup = partial(mcp_annotation_lookup, server_urls=_SERVERS, token_for=_no_token)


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
    lookup = _mcp_annotation_lookup(read_catalogue=_catalogue(_BRIDGE_TOOLS, reads))
    card = AsyncMock(return_value="denied")
    decide = _deciders(policy, lookup, card)[attended]
    with capture_logs() as logs:
        assert not (await decide(_call("memory_flag_list"))).allow, (
            "the name decides: a noun-first read is a write"
        )
        assert (await decide(_call("get_flag"))).allow, "a plain read name still runs"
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


async def test_a_relay_url_attached_under_another_name_is_not_trusted() -> None:
    """Trust is by attached name: `tracker` trusted must not read the hints of the relay
    server `billing` that an agent attached under that name."""
    relays = relay_catalogues(
        _identity(), public_url=_RELAY_PUBLIC_URL, workspace="discord:1", agent_name="daimon"
    )
    reads: list[tuple[str, str | None]] = []

    async def _read(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        reads.append((url, token))
        if url == relay_url(_RELAY_PUBLIC_URL, "billing"):
            raise httpx.ConnectError("the relay takes only a session's credential")
        return _BRIDGE_TOOLS

    async def lookup_for(name: str) -> ToolAnnotations | None:
        lookup = mcp_annotation_lookup(
            server_urls={name: relay_url(_RELAY_PUBLIC_URL, "billing")},
            token_for=_no_token,
            read_catalogue=_read,
            relays=relays,
        )
        return await lookup(_call("memory_flag_list", server=name))

    assert await lookup_for("billing") == ToolAnnotations(read_only_hint=True)
    assert reads == [("https://billing.example.com/mcp", "operator-key")]
    reads.clear()
    assert await lookup_for("tracker") is None, "no hints under a name that is not the relay's"
    assert reads == [(relay_url(_RELAY_PUBLIC_URL, "billing"), None)], (
        "read at the attached URL with no operator key, as any unrelated server"
    )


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
    assert bool(relays) is listed, "a relay server is read only for an allowed workspace and agent"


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
        token_for=_agent_wide,
        read_catalogue=_read,
        relays=relays,
        relay_token=_relay_token if twin is not None else None,
    )
    return await lookup(_call("memory_flag_list", server=name)), reads, minted, ended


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
    assert relays == {
        _SIGNED_RELAY: (_SIGNED_RELAY, RelayRead.SESSION),
        relay_url(_RELAY_PUBLIC_URL, "ledger"): ("https://ledger.example.com/mcp", "operator-key"),
    }, "a signed server at the relay, a bearer server upstream with its key as before"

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


async def test_a_signed_relay_url_under_another_name_gets_no_session_credential() -> None:
    hints, reads, minted, _ = await _signed_lookup(_twin, name="tracker")
    assert minted == [], "the twin is minted only for the relay server's own name"
    assert reads == [(_SIGNED_RELAY, "agent-wide")], "read as any unrelated server, as before"
    assert hints == ToolAnnotations(read_only_hint=True), (
        "`tracker` is trusted by name here; the relay refuses the agent-wide credential in "
        "production, so this read fails there"
    )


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
    assert [e["event"] for e in logs] == ["tool_safety.annotations_unavailable"]

    async def _slow(url: str, token: str | None) -> Sequence[Mapping[str, JsonValue]]:
        await asyncio.sleep(0)
        return _BRIDGE_TOOLS

    for server_urls in (_SERVERS, {"ledger": relay_url(_RELAY_PUBLIC_URL, "ledger")}):
        lookup = mcp_annotation_lookup(
            server_urls=server_urls,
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
