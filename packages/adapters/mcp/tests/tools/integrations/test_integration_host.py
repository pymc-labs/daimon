"""The built-in integrations' host (`tools/integrations/_host.py`): one contract for every
integration tool, checked against every tool the pack registers.

Found from the code: the pack's tools (registered on a server of their own) are exactly
the registry's, each annotated as its row says, every write asks, and every tool's first
step is `_host.begin` with its own name. Then each check `begin` makes, in its order:
the switch, a write's proof, the place, the key.
"""

from __future__ import annotations

import ast
import datetime as dt
import re
import time
import typing
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools import integrations
from daimon.adapters.mcp.tools.integrations import _host, _vendor
from daimon.core import place_audience, private_answer
from daimon.core.call_place import CallPlace
from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
from daimon.core.confirmation import TOO_LONG_FOR_CARD, integration_card, prompt_for_tool_call
from daimon.core.features.model_input import SessionToolset
from daimon.core.features.registry import FEATURES
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot, resolve_one
from daimon.core.features.tool_gate import gated_tools
from daimon.core.host_calls import requested_call_card
from daimon.core.integration_registry import (
    BY_KEY,
    CANNOT_UNDO,
    INTEGRATION_OF,
    REGISTRY,
    TOOLS,
)
from daimon.core.key_home import NoKey, SavedKey
from daimon.core.posted_controls.confirmation import (
    build_confirmation_card,
    confirmation_card_text,
)
from daimon.core.private_answer import Withheld
from daimon.core.session_snapshot import session_tools
from daimon.core.spaces import Audience
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.host_call_cards import HostCallCardRow
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    INTEGRATION_CONFIRMED_TOOLS,
    ToolCall,
    ToolSafetyPolicy,
)
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.auth import AccessToken
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp.tools import FunctionTool, Tool
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import Rig, fake_vendor, room_place, save_key
from .test_dub import SECRET as DUB_SECRET
from .test_dub import _dub  # pyright: ignore[reportPrivateUsage]
from .test_hubspot import KEY as HUBSPOT_KEY
from .test_hubspot import HubSpot
from .test_hubspot import _grant as hubspot_grant  # pyright: ignore[reportPrivateUsage]
from .test_linkedin import GRANT as LINKEDIN_GRANT
from .test_linkedin import TOKEN as LINKEDIN_TOKEN
from .test_linkedin import LinkedIn
from .test_notion import TOKEN as NOTION_TOKEN
from .test_notion import Notion

PACK = Path(integrations.__file__).parent
KEY = SavedKey({"api_key": "k_test_0123456789"}, "shared", "v1")
NOW = dt.datetime(2026, 1, 5, 12, tzinfo=dt.UTC)
_HTTP_LIBRARIES = ("httpx", "requests", "aiohttp", "urllib3", "urllib.request", "http.client")


async def _pack_tools() -> dict[str, Tool]:
    mcp = FastMCP("pack")
    integrations.register_tools(mcp, cast(McpRuntime, SimpleNamespace(session_factory=None)))
    return {t.name: t for t in await mcp.local_provider.list_tools()}


def _arguments(tool: Tool) -> dict[str, Any]:
    """A value for each required parameter, by its schema's type."""
    by_type: dict[str, object] = {"string": "https://example.com/a", "integer": 1, "number": 1,
                                  "boolean": False, "array": []}  # fmt: skip
    props: dict[str, Any] = tool.parameters.get("properties", {})
    out: dict[str, Any] = {}
    for name in tool.parameters.get("required", []):
        schema = props[name]
        out[name] = schema["enum"][0] if "enum" in schema else by_type[schema.get("type", "string")]
    return out


async def test_the_pack_registers_the_registry_s_tools_each_as_its_row_says() -> None:
    tools = await _pack_tools()
    assert set(tools) == TOOLS, (
        "every registered tool is in a row, and every row's tool is registered"
    )
    assert TOOLS, "at least one integration is built"
    assert gated_tools(("builtin_integrations",)) >= TOOLS, "Off hides every one"
    for row in REGISTRY:
        assert row.writes == frozenset(row.confirmed), f"{row.key}: every write asks"
        assert row.destructive <= row.writes, f"{row.key}: only a write can't be undone"
        for tool in row.tools:
            hints = tools[tool].annotations
            assert hints is not None and hints.readOnlyHint is (tool not in row.writes), tool
            assert hints.openWorldHint is True, tool
            assert hints.destructiveHint is (tool in row.destructive), (
                f"{tool}: the hint says it can't be undone exactly when its row does"
            )
            person, _, agent = (tools[tool].description or "").partition(_host.FOR_AGENT)
            assert (_host.ROUTINE_WRITE in agent) is (tool in row.writes), (
                f"{tool}: a write tells the agent, alone, when it runs without a press"
            )
            assert tool not in row.writes or not set(re.findall(r"[a-z_]+", person)) & set(tools), (
                f"{tool}: a write names a tool only to the agent"
            )
        for tool, field in row.confirmed.items():
            assert field in tools[tool].parameters.get("required", []), (
                f"{tool}: every call names {field}, so every call asks"
            )


async def test_every_write_has_its_own_approval_card_in_plain_words() -> None:
    """Each write's card comes from its row (`integration_registry.CARDS`) through the one
    helper every card path reads (`confirmation.integration_card`): the chat card Discord,
    Slack and Teams draw (`prompt_for_tool_call`) and the call card of a turn with none of
    its own. It says what happens and shows the facts the decision needs, each an input of
    the call, and names no tool, none of the call's own inputs, and no other tool's input
    that is plainly code (one with an underscore). Another tool's input that is a plain word
    a person says ("page", Dub's page number) is that word on a card, not a name for code:
    banning it would leave Notion's cards no word for a Notion page."""
    tools = await _pack_tools()
    coded = {
        name for tool in tools.values() for name in tool.parameters.get("properties", {})
        if "_" in name
    }  # fmt: skip
    for row in REGISTRY:
        assert set(row.cards) == row.writes, f"{row.key}: every write has a card"
        for tool, card in row.cards.items():
            props = tools[tool].parameters.get("properties", {})
            names = set(props) | set(tools) | coded
            assert card.facts, f"{tool}: the card shows what the person approves"
            for fact in card.facts:
                assert fact.field in props, f"{tool}: {fact.label} shows an input of the call"
            shown = [card.action, card.denied, card.consequence]
            shown += [part for f in card.facts for part in (f.label, f.missing) if part]
            for text in shown:
                said = set(re.findall(r"[a-z_]+", text.lower()))
                assert not said & names, f"{tool}: {text!r} names a tool or an input"
            call = ToolCall(
                tool_use_id="t",
                server_name=DAIMON_SERVER_NAME,
                tool_name=tool,
                input=_arguments(tools[tool]),
            )
            prompt = prompt_for_tool_call(call, requester_platform_user_id="u", now=NOW)
            assert prompt.title == f"{card.action}?" and prompt.action == card.action
            assert prompt.denied_action == card.denied
            drawn = confirmation_card_text(
                build_confirmation_card(prompt, state="pending", token="tok")
            )
            assert card.consequence in drawn and tool not in drawn, drawn
            undo = card.cannot_undo or CANNOT_UNDO
            assert (undo in (prompt.consequence or "")) is (tool in row.destructive), (
                f"{tool}: the card says it can't be undone exactly when its row does"
            )
            assert all(f"{fact.label}: " in drawn for fact in card.facts if fact.missing), drawn
            # The call card of a turn with no card of its own (OpenAI, Gemini) says the same.
            posted = requested_call_card(_call_row(tool, dict(call.input)))
            assert posted.headline == prompt.title
            said = integration_card(tool, call.input)
            assert said is not None and said.consequence.startswith(card.consequence)
            assert (
                posted.facts
                == (said.consequence, *said.details)
                == (said.consequence, *prompt.detail_lines)
            ), "the call card's face and the chat card's Details show every fact whole"
            assert prompt.consequence == "\n".join((said.consequence, *said.facts))
            assert not any(tool in fact or "```" in fact for fact in posted.facts), posted.facts


async def test_a_write_too_long_for_a_whole_card_is_refused_before_any_card() -> None:
    """In a conversation, a write whose card can't show every fact whole is refused in
    plain words, and no card is asked for (the call card's path: `test_host_call_gate`)."""
    from unittest.mock import AsyncMock

    from daimon.core.tool_safety import OPEN_TOOL_SAFETY
    from daimon.core.turn.approvals import chat_tool_confirmation
    from daimon.core.turn.posture import PolicyApproval

    confirm = AsyncMock(return_value="approved")
    posture = chat_tool_confirmation(
        OPEN_TOOL_SAFETY,
        requester_platform_user_id="requester",
        confirm=confirm,
        trusted_servers=frozenset({DAIMON_SERVER_NAME}),
        confirmed_tools=INTEGRATION_CONFIRMED_TOOLS,
    )
    assert isinstance(posture, PolicyApproval)
    call = ToolCall(
        tool_use_id="t",
        server_name=DAIMON_SERVER_NAME,
        tool_name="dub_create",
        input={"url": "https://e.com/" + "a" * 3000},
    )
    result = await posture.decide(call)
    assert result.allow is False and result.deny_message == TOO_LONG_FOR_CARD
    confirm.assert_not_awaited()


def _call_row(tool: str, args: dict[str, object]) -> HostCallCardRow:
    return HostCallCardRow(
        id=uuid.uuid4(), tenant_id=uuid.uuid4(), origin_id=uuid.uuid4(),
        requester_account_id=uuid.uuid4(), requester_platform_user_id="u", platform="discord",
        channel_id="C1", thread_id="T1", executing_agent_id=uuid.uuid4(),
        executing_ma_agent_id="agt", agent_name="Researcher", tool_name=tool, args_digest="d",
        reference={"route": "daimon", "args": args, "title": None}, status="pending",
        outcome=None, message_id=None, expires_at=NOW,
    )  # fmt: skip


def test_dub_s_card_shows_where_the_link_goes_and_its_short_name() -> None:
    def card(**given: object) -> str:
        call = ToolCall(
            tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name="dub_create", input=given
        )
        prompt = prompt_for_tool_call(call, requester_platform_user_id="u", now=NOW)
        return confirmation_card_text(build_confirmation_card(prompt, state="pending", token="tok"))

    given = {"url": "https://www.example.com/blog/a-post", "key": "spring", "tag_names": "x"}
    posted = requested_call_card(_call_row("dub_create", given))
    assert posted.facts == (
        "Anyone who has the short link is sent on to where it goes.",
        "Goes to: https://www.example.com/blog/a-post",
        "Short name: spring",
        "Tags: x",
    ), "the call card of a turn with none of its own"
    named = card(**given)
    assert "Make a Dub short link?" in named
    assert "Goes to: https://www.example.com/blog/a-post" in named
    assert "Short name: spring" in named
    assert "Short name: Chosen by Dub" in card(url="https://www.example.com/")
    long = "https://www.example.com/" + "a" * 300 + "/end"
    assert "/end" in card(url=long), "a long destination keeps its end in view"


def _tool_functions() -> list[tuple[Path, ast.AsyncFunctionDef]]:
    found: list[tuple[Path, ast.AsyncFunctionDef]] = []
    for path in sorted(PACK.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.AsyncFunctionDef) and any(
                isinstance(d, ast.Call) and ast.unparse(d.func) == "mcp.tool"
                for d in node.decorator_list
            ):
                found.append((path, node))
    return found


def _first_await(node: ast.AsyncFunctionDef) -> ast.Call | None:
    awaits = [n for n in ast.walk(node) if isinstance(n, ast.Await)]
    first = min(awaits, key=lambda n: (n.lineno, n.col_offset), default=None)
    return first.value if first is not None and isinstance(first.value, ast.Call) else None


def test_every_tool_s_first_step_is_begin_with_its_own_name() -> None:
    """Found from the source: a tool reaches its vendor only through `begin`, and reads its
    annotations from its own row."""
    functions = _tool_functions()
    assert {f.name for _, f in functions} == TOOLS
    for path, function in functions:
        [decorator] = [d for d in function.decorator_list if isinstance(d, ast.Call)]
        expected = f"_host.tool_annotations({function.name!r})"
        hints = [ast.unparse(k.value) for k in decorator.keywords if k.arg == "annotations"]
        assert hints == [expected], (path, function.name, hints)
        first = _first_await(function)
        assert first is not None and ast.unparse(first.func) == "_host.begin", (path, function.name)  # fmt: skip
        name = first.args[3]
        assert isinstance(name, ast.Constant) and name.value == function.name, (path, function.name)  # fmt: skip


async def test_every_tool_answers_through_the_host_s_result_with_the_untrusted_marker() -> None:
    """Every registered tool returns the host's result (`_host.Answer`), so every result a
    model reads carries the marker: its declared type, the schema clients see, and each
    `return` in its source, which builds that type."""
    tools = await _pack_tools()
    for path, function in _tool_functions():
        tool = cast(FunctionTool, tools[function.name])
        answer = typing.get_type_hints(tool.fn)["return"]
        assert isinstance(answer, type) and issubclass(answer, _host.Answer), function.name
        props = (tool.output_schema or {}).get("properties", {})
        assert props.get("trust", {}).get("default") == "untrusted", function.name
        assert props.get("trust", {}).get("const", "untrusted") == "untrusted", function.name
        returns = [n for n in ast.walk(function) if isinstance(n, ast.Return)]
        assert returns, (path, function.name)
        for node in returns:
            built = node.value
            assert isinstance(built, ast.Call) and ast.unparse(built.func) == answer.__name__, (
                path,
                function.name,
                ast.unparse(node),
            )


def test_every_vendor_call_goes_through_the_shared_boundary() -> None:
    """Only `_vendor` speaks HTTP, so its size limit and key hiding hold for every
    integration; each integration's package calls `_vendor.send`."""
    for path in sorted(PACK.rglob("*.py")):
        if path.name == "_vendor.py":
            continue
        source = path.read_text()
        tree = ast.parse(source)
        imported = {
            alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.Import | ast.ImportFrom)
            for alias in node.names
        } | {node.module or "" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)}
        speaks = {n for n in imported for lib in _HTTP_LIBRARIES if (n + ".").startswith(lib + ".")}
        assert not speaks, (path, speaks)
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and ast.unparse(node.value) == "_vendor":
                assert node.attr not in {"client", "TRANSPORT"}, (path, node.attr)
    for row in REGISTRY:
        if not row.tools:
            continue
        family = PACK / row.key
        sends = [
            node
            for path in family.rglob("*.py")
            for node in ast.walk(ast.parse(path.read_text()))
            if isinstance(node, ast.Call) and ast.unparse(node.func) == "_vendor.send"
        ]
        assert sends, f"{row.key} calls its vendor through _vendor.send"


_ID = re.compile(r"(^|_)ids?$|^(segment|list|workflow|campaign|link|tag)_?id$", re.IGNORECASE)


def test_no_title_or_label_is_built_from_an_id() -> None:
    """A title or a label is what a person reads: it names the thing, or says plainly that
    it has no name. Ids stay in the structured fields the agent reads."""
    for path in sorted(PACK.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text())):
            shown: list[ast.expr] = []
            if isinstance(node, ast.keyword) and node.arg in {"title", "label"}:
                shown.append(node.value)
            if isinstance(node, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id in {"title", "label"} for t in node.targets
            ):
                shown.append(node.value)
            for value in shown:
                used = [
                    n.id if isinstance(n, ast.Name) else n.attr
                    for n in ast.walk(value)
                    if isinstance(n, ast.Name | ast.Attribute)
                ]
                assert not [u for u in used if _ID.search(u)], (path, ast.unparse(value))


async def test_the_boundary_stops_reading_an_answer_at_its_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A vendor that would send far more: reading stops just past `LIMIT`, and the person
    hears what to do; a write also says whether it was done is unknown."""
    sent: list[int] = []

    async def endless() -> AsyncIterator[bytes]:
        for _ in range(10_000):
            sent.append(1)
            yield b"x" * 1000

    monkeypatch.setattr(_vendor, "LIMIT", 5000)
    fake_vendor(monkeypatch, "api.example.com", lambda _: httpx.Response(200, content=endless()))
    for method, says in (
        ("GET", "Example sent back more than Daimon reads at once. Ask for less"),
        ("POST", "Example sent back more than Daimon reads at once, so Daimon can't tell "
         "whether it was done. For you, not to pass on: look first."),
    ):  # fmt: skip
        sent.clear()
        with pytest.raises(ToolError) as caught:
            await _vendor.send(
                "Example", "https://api.example.com", method, "/x", secret="s3cr3t",
                check="look first.",
            )  # fmt: skip
        assert str(caught.value).startswith(says), str(caught.value)
        assert len(sent) <= 7, f"read {len(sent)} chunks past a limit of 5"


def _dropped(_envelope: object) -> None:
    """Sentry's transport in a test: sends nothing."""


async def test_no_trace_header_reaches_a_vendor(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sentry's httpx integration adds its trace headers to every call a traced process
    makes, with the deployment's environment and release; the boundary sends none of them."""
    import sentry_sdk
    from sentry_sdk.integrations.httpx import HttpxIntegration

    vendor = fake_vendor(monkeypatch, "api.example.com", lambda _: httpx.Response(200, json={}))
    sentry_sdk.init(
        dsn="https://key@sentry.example/1", traces_sample_rate=1.0, default_integrations=False,
        integrations=[HttpxIntegration()], transport=_dropped,
    )  # fmt: skip
    try:
        with sentry_sdk.start_transaction(name="call"):
            async with httpx.AsyncClient(transport=_vendor.TRANSPORT) as plain:
                await plain.get("https://api.example.com/traced")
            await _vendor.send(
                "Example", "https://api.example.com", "GET", "/x", secret="s", check=""
            )
    finally:
        sentry_sdk.init()
    traced, sent = vendor.calls
    assert "sentry-trace" in traced.headers, "the process is traced"
    assert not set(_vendor.TRACE_HEADERS) & set(sent.headers)


def test_vendor_text_hides_the_key_before_it_is_clipped() -> None:
    secret = "k_live_0123456789"
    for at in range(0, 40):
        said = _vendor.plain("x" * at + secret + " tail", secret, 30)
        assert not any(secret[:n] in said for n in range(4, len(secret) + 1)), said
    assert _vendor.plain(f"a\n\n b {secret}", secret, 80) == "a b [hidden]"


async def _refused(rig: Rig, tool: str, arguments: dict[str, Any]) -> str:
    with pytest.raises(ToolError) as caught:
        await rig.call(tool, arguments)
    return str(caught.value)


@pytest.mark.parametrize("value", ["off", "shadow"], ids=["off", "report-only"])
async def test_below_on_every_tool_stops_before_its_key_and_vendor(rig: Rig, value: str) -> None:
    """The capability gate refuses first (below); a path that reached the tool still stops."""
    await rig.switch("builtin_integrations", value)
    tools = await _pack_tools()
    for name in sorted(TOOLS):
        family = BY_KEY[INTEGRATION_OF[name]]
        message = await _refused(rig, name, _arguments(tools[name]))
        assert message.startswith("Built-in integrations are turned off here"), message
        assert family.key not in [k for _, k in rig.home.asks], f"{name} opened a key"
    assert rig.gaps == [], "no write's proof was asked"


async def test_every_write_runs_only_on_its_proof(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Found from the registry: with no card, no routine approval, or as a workflow step,
    each write is refused before any key is opened (the vendor guard fails any call)."""
    tools = await _pack_tools()
    writes = sorted(tool for row in REGISTRY for tool in row.writes)
    assert writes
    callers = {
        "no card": rig.auth,
        "routine": AuthIdentity(
            account_id=uuid.uuid4(), tenant_id=rig.tenant_id, role=Role.USER,
            routine_id=uuid.uuid4(), execution_id=uuid.uuid4(),
        ),
        "half a routine": AuthIdentity(
            account_id=uuid.uuid4(), tenant_id=rig.tenant_id, role=Role.USER,
            execution_id=uuid.uuid4(),
        ),
        "workflow step": AuthIdentity(
            account_id=uuid.uuid4(), tenant_id=rig.tenant_id, role=Role.USER,
            workflow_run_id=uuid.uuid4(), execution_id=uuid.uuid4(),
        ),
        "provider turn without its press": AuthIdentity(
            account_id=uuid.uuid4(), tenant_id=rig.tenant_id, role=Role.USER,
            no_confirmation_surface=True,
        ),
    }  # fmt: skip
    rig.card = False
    for who, auth in callers.items():
        monkeypatch.setattr(rig, "auth", auth)
        for tool in writes:
            message = await _refused(rig, tool, _arguments(tools[tool]))
            expected = _host.ROUTINE_UNAPPROVED if "routine" in who else _host.NEEDS_CARD
            assert message == expected, (who, tool, message)
    assert rig.home.asks == [], "no key was opened for an unproven write"
    assert rig.gaps == writes, "only the chat caller's card was asked about"


@pytest.mark.parametrize(
    ("place", "found", "says"),
    [
        ("unknown", KEY, _host.UNPLACED),
        ("room", NoKey(), _host.NOT_CONNECTED),
        ("room", NoKey(kept_apart=True), _host.KEPT_APART),
    ],
    ids=["unknown-place", "no-key", "kept-apart"],
)
async def test_a_place_with_no_key_is_told_what_to_do(
    rig: Rig, place: str, found: SavedKey | NoKey, says: str
) -> None:
    rig.home.keys["dub"] = found
    if place == "unknown":
        rig.place = room_place(rig.tenant_id, entry="unknown")
    message = await _refused(rig, "dub_links", {})
    assert message == says.format(name="Dub")
    assert len(rig.home.asks) == (0 if place == "unknown" else 1), "an unknown place asks no home"


async def test_the_key_is_the_one_saved_for_the_call_s_place(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The home is asked with the call's own place: who, where, and whether others read; at
    `begin` and again just before the call (`token_renewal.current`), the same place each
    time."""
    fake_vendor(monkeypatch, "api.dub.co", lambda _: httpx.Response(200, json=[]))
    rig.home.keys["dub"] = KEY
    await rig.switch("spaces", "off")
    assert await _refused(rig, "dub_links", {}) == _host.NOT_CONNECTED.format(name="Dub"), (
        "before Spaces, today's key home holds no integration key"
    )
    assert rig.home.asks == []
    await rig.switch("spaces", "on")
    assert (await rig.call("dub_links", {}))["links"] == []
    assert len(rig.home.asks) == 2, "read at begin, and again just before the call"
    for asked, integration in rig.home.asks:
        assert asked is rig.place and integration == "dub"
        assert asked.hide_personal, "a shared room hides a person's own sign-in"


async def test_content_held_back_is_said_and_offered_privately(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Log:
        def __init__(self) -> None:
            self.notes: list[Withheld] = []

        async def record(self, session: AsyncSession, note: Withheld) -> None:
            self.notes.append(note)

        async def withheld(self, session: AsyncSession, note: Withheld) -> bool:
            return note in self.notes

    log = Log()
    monkeypatch.setattr(private_answer, "WITHHELD", log)
    assert await _host.held_back(rig.runtime, rig.place) == _host.HELD_BACK
    assert log.notes == [], "kept only while history search is On"
    await rig.switch("history_search", "on")
    assert await _host.held_back(rig.runtime, rig.place) == _host.HELD_BACK
    assert log.notes == [Withheld(rig.tenant_id, "discord", "C1", "u-ana")]


# --- the real server -------------------------------------------------------------------


#: What a person might search the tools for: every integration's words.
async def _search(client: Client[Any]) -> str:
    """What `search_tools` finds for each pack tool's own words: it returns five at most,
    so one query can't find them all."""
    found = [
        await client.call_tool("search_tools", {"query": name.replace("_", " ")})
        for name in sorted(TOOLS)
    ]
    return " ".join(str(f.content) for f in found)


def _server(sessionmaker: async_sessionmaker[AsyncSession]) -> FastMCP:
    app = create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(
                legacy_token_cutoff=dt.datetime.now(dt.UTC) + dt.timedelta(hours=1),
                jwt_secret=SecretStr("a" * 32),
                public_url=HttpUrl("https://x/mcp"),
            ),
        ),
        sessionmaker=sessionmaker,
        auth=StaticTokenVerifier(tokens={}),
    )
    return app.state.mcp


async def test_off_the_tools_are_not_offered_and_none_of_their_code_runs(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Through the real server: Off and Report only neither list nor find an integration
    tool for a client, and the gate refuses each call before `begin`; On offers them, and a
    call Daimon cannot place reaches no key."""
    began: list[str] = []
    real_begin = _host.begin

    async def begin(*args: Any, **kwargs: Any) -> Any:
        began.append(args[3])
        return await real_begin(*args, **kwargs)

    monkeypatch.setattr(_host, "begin", begin)
    tenant = (await make_tenant(db_session)).id
    await db_session.commit()
    token = AccessToken(
        token="t", client_id="c", scopes=[],
        claims={"sub": str(uuid.uuid4()), "role": "user", "tenant_id": str(tenant), "platform": "cli"},
    )  # fmt: skip
    monkeypatch.setattr(
        "daimon.adapters.mcp.middleware.mcp_identity.get_access_token", lambda: token
    )
    mcp = _server(db_session_factory)
    tools = await _pack_tools()
    listed: dict[str, set[str]] = {}
    refusals: dict[str, set[str]] = {}
    async with Client(mcp) as client:
        for value in ("off", "shadow", "on"):
            if value != "off":
                async with db_session_factory() as session, session.begin():
                    await set_feature_value(
                        session, tenant_id=tenant, target=FeatureTarget("workspace"),
                        key="builtin_integrations", value=value, set_by=None, surface="cli",
                    )  # fmt: skip
            found = await _search(client)
            shown = {t.name for t in await client.list_tools()} | {
                name for name in TOOLS if name in found
            }
            listed[value] = shown & TOOLS
            refusals[value] = set()
            for name in sorted(TOOLS):
                try:
                    await client.call_tool(name, _arguments(tools[name]))
                except ToolError as exc:
                    refusals[value].add(str(exc))
            if value != "on":
                assert began == [], f"{value}: a tool's code ran"
    assert listed == {"off": set(), "shadow": set(), "on": set(TOOLS)}
    for value in ("off", "shadow"):
        assert all("is turned off here" in r for r in refusals[value]), refusals[value]
    assert began == sorted(TOOLS), "On, each call reaches its tool"
    unplaced = _host.UNPLACED.split(",", 1)[0]
    assert all(r == _host.NEEDS_CARD or r.startswith(unplaced) for r in refusals["on"]), refusals[
        "on"
    ]


@pytest.mark.parametrize("safety", [False, True], ids=["safety-off", "safety-on"])
def test_off_by_default_a_session_offers_the_model_no_integration_tool(safety: bool) -> None:
    """At every feature's default the switch is Off, and a session's Daimon toolset names
    each integration tool once, turned off: what a session bound before them gains. The
    session gate still proves such an older bind's cards (`_session_gate`, tested in
    `test_session_gate_rules`)."""
    place = FeaturePlace(uuid.uuid4(), "slack", "c1", agent_id="agt", backend="anthropic")
    found = {key: resolve_one(spec, None, place, []) for key, spec in FEATURES.items()}
    toolset = SessionToolset.of(FeatureSnapshot(place, 1, found), {})
    assert found["builtin_integrations"].value == "off"
    allow = {"enabled": True, "permission_policy": {"type": "always_allow"}}
    agent = ma_agent(
        id="agt",
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": allow,
                "configs": [],
            },
        ],
        mcp_servers=[{"name": "daimon-mcp", "type": "url", "url": "https://x/mcp"}],
    )
    tools = session_tools(
        agent,
        frozenset[str](),
        tool_safety=ToolSafetyPolicy(enabled=safety),
        public_url="https://x/mcp",
        confirmed_tools=INTEGRATION_CONFIRMED_TOOLS,
        toolset=toolset,
    )
    configs = [c for t in tools for c in t.model_dump(mode="json").get("configs") or []]
    named = sorted(c["name"] for c in configs if c["name"] in TOOLS)
    assert named == sorted(TOOLS), "each one named once"
    assert all(c["enabled"] is False for c in configs if c["name"] in TOOLS), configs


async def test_off_a_chat_s_catalogue_keeps_the_writes_and_nothing_runs(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A chat credential's list is the catalogue a pinned provider install keeps exactly, so
    it never follows a switch (`capability_gate._lists_everything`): Off, it holds the
    writes, which are listed directly, while search finds no read and no call reaches its
    tool. The model is offered none of them: its session turns each one off."""
    began: list[str] = []

    async def begin(*args: Any, **kwargs: Any) -> Any:
        began.append(args[3])
        raise AssertionError("reached a tool's code")

    monkeypatch.setattr(_host, "begin", begin)
    tenant = (await make_tenant(db_session)).id
    await db_session.commit()
    token = AccessToken(
        token="t", client_id="c", scopes=[],
        claims={
            "sub": str(uuid.uuid4()), "role": "user", "tenant_id": str(tenant),
            "platform": "discord", "chat_agent_id": str(uuid.uuid4()),
        },
    )  # fmt: skip
    monkeypatch.setattr(
        "daimon.adapters.mcp.middleware.mcp_identity.get_access_token", lambda: token
    )
    tools = await _pack_tools()
    writes = frozenset(w for row in REGISTRY for w in row.writes)
    async with Client(_server(db_session_factory)) as client:
        listed = {t.name for t in await client.list_tools()} & TOOLS
        found = await _search(client)
        for name in sorted(TOOLS):
            with pytest.raises(ToolError):
                await client.call_tool(name, _arguments(tools[name]))
    assert listed == writes, listed
    assert not [name for name in TOOLS - writes if name in found], found
    assert began == []


_EXPIRED = {"expires_at": int(time.time()) - 10}


@pytest.mark.parametrize(
    ("tool", "renews"),
    [("dub_links", False), ("linkedin_posts", False), ("linkedin_posts", True),
     ("hubspot_find", False), ("hubspot_find", True), ("notion_find", False)],
)  # fmt: skip
async def test_one_call_decides_its_place_once_with_or_without_a_renewal(
    home_rig: Rig, monkeypatch: pytest.MonkeyPatch, tool: str, renews: bool
) -> None:
    """`begin` makes the call's Spaces decision once (`key_home.decided`) and keeps it on
    `Use.ask`; every later read and write of the key, a renewal's included, reads at that
    decided place and decides nothing again."""
    decided: list[CallPlace] = []
    decide = place_audience.decide_place

    async def counted(
        sessions: async_sessionmaker[AsyncSession], place: CallPlace, **more: typing.Any
    ) -> Audience:
        decided.append(place)
        return await decide(sessions, place, **more)

    monkeypatch.setattr(place_audience, "decide_place", counted)
    renewals: typing.Callable[[], int]
    if tool == "dub_links":
        await save_key(home_rig, "dub", {"api_key": DUB_SECRET})
        fake_vendor(monkeypatch, "api.dub.co", _dub)
        renewals = lambda: 0  # noqa: E731
        args: dict[str, Any] = {}
    elif tool == "linkedin_posts":
        values = {"organization": "42", "access_token": LINKEDIN_TOKEN}
        await save_key(home_rig, "linkedin", {**values, **LINKEDIN_GRANT, **_EXPIRED} if renews else values)  # fmt: skip
        linkedin = LinkedIn(monkeypatch)
        renewals = lambda: len(linkedin.token_calls)  # noqa: E731
        args = {}
    elif tool == "notion_find":
        await save_key(home_rig, "notion", {"token": NOTION_TOKEN})
        Notion(monkeypatch)
        renewals = lambda: 0  # noqa: E731
        args = {"query": "tasks"}
    else:
        await save_key(home_rig, "hubspot", hubspot_grant(**_EXPIRED) if renews else HUBSPOT_KEY)
        hubspot = HubSpot(monkeypatch)
        renewals = lambda: len(hubspot.token_calls)  # noqa: E731
        args = {"object_type": "contacts"}
    await home_rig.call(tool, args)
    assert renewals() == (1 if renews else 0)
    assert len(decided) == 1, "one Spaces decision for the whole call"
