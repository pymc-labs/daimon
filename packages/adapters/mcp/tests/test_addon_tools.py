"""Add-on tools, through the server's own registration, gates and tool.

Everything below the server is real: main's rows (the workspace, accounts, links, the file's
revisions and the operator's binding), the store's directory and its receipts, and the made-up
notes add-on, which the `dev` group installs. The server is built in-process with the same
registration and gates that `create_mcp_app` adds (`addon_server`); the base has no booted
demo server to run them in. A stand-in family, where a test
needs one, is passed in as the catalogue the server finds (``found``).
"""

from __future__ import annotations

import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import anyio
import daimon_addon_notes as notes
import mcp.types as mt
import pytest
import pytest_asyncio
import structlog
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.demo_ports import CALL_DEADLINE_S, READ_DEADLINE_S, DemoPorts, Retry
from daimon.adapters.mcp.middleware.not_offered import (
    NOT_OFFERED,
    NotOffered,
    NotOfferedMiddleware,
)
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app  # pyright: ignore[reportUnknownVariableType]
from daimon.adapters.mcp.tools.addons import (
    ADMISSION_INPUTS,
    CHANGED,
    FAILED,
    NOT_LINKED,
    NOTHING_HERE,
    read_addon,
    register_addon_tools,
    registered_names,
)
from daimon.adapters.mcp.tools.demo_refusals import (
    ADDON_APP,
    ADDON_LASTING,
    ADDON_NO_ROLES,
    ADDON_POLICY_UNREADABLE,
    ADDON_REFRESHING,
)
from daimon.core.access_policy import AccessPolicyUnreadable, TenantAccessPolicy
from daimon.core.audience import AudienceContext
from daimon.core.config import Settings
from daimon.core.extend import (
    API_VERSION,
    CALL_SECONDS,
    MAX_FETCHED_ITEMS,
    Binding,
    FamilyDecl,
    Item,
    Loaded,
    ReadCall,
    ReadTool,
    installed,
)
from daimon.core.features.addon_catalogue import accepted
from daimon.core.features.tool_gate import GATED_KEYS, gated_tools, server_gate_key
from daimon.core.ids import AccountId, IdentityRef, TenantId
from daimon.core.notebooks import take_down
from daimon.core.purge import purge_account
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import account_identities as links
from daimon.core.stores.addon_bindings import OperatorBinding, remove_binding, set_binding
from daimon.core.stores.domain import FeatureTarget, TurnStarter
from daimon.core.stores.feature_values import clear_feature_value, set_feature_value
from daimon.core.stores.workspace_file_revisions import NewRevision, add_revision
from daimon.data import live_read
from daimon.data.live_read import LiveRead, Shown, live_call
from daimon.data.store import MainMoved, StaleRead
from daimon.testing.addon_server import addon_server, tool_text
from daimon.testing.data_world import DataDb, StoredReceipt, stored_receipts
from daimon.testing.sources.chat_world import NOW
from fastmcp import Client, FastMCP
from fastmcp.exceptions import AuthorizationError, NotFoundError, ToolError
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import ToolResult
from mux.testing.drivers.anthropic.ma import build_stub_anthropic
from pydantic import JsonValue, field_validator
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from .harness import fully_configured_settings
from .test_demo_workspace_tool import (
    ALICES_DM,
    GENERAL,
    IDENTITY_CHANGES,
    NOT_BUILT,
    TEAM,
    Workspace,
    _stored_world,  # pyright: ignore[reportPrivateUsage]
    asking,
)
from .test_demo_workspace_tool import store_db as store_db  # the module's database
from .test_sealed_settings_sweep import ADDON_EXEMPT

pytestmark = pytest.mark.asyncio

BOBS_DM = "5002"
TOOL = "find_notes"
#: Add-on tools on, with a data store. Server history stays off: add-ons have a switch of their own,
#: so every case here also shows them working with the copied history's switch off.
ON = Settings.model_validate(
    {
        "database": {"url": "postgresql+asyncpg://u:p@localhost/d"},
        "data_store": {"url": "postgresql+asyncpg://data:p@localhost/d"},
        "features": {"addon_tools": "on"},
    }
)
OFF = ON.model_copy(update={"features": {}})
#: Server history on and Add-on tools off: the copied history answers, and no add-on is offered.
HISTORY_ONLY = ON.model_copy(update={"features": {"server_history": "on"}})
LINE: JsonValue = {"key": "notes", "connection": "notes-demo"}
DEALS_READ_BY_FINANCE: Mapping[str, Sequence[str]] = {"notes:deals": ["finance"]}


@dataclass
class Built:
    """Each binding the stand-in adapters were built with."""

    bindings: list[Binding] = field(default_factory=list[Binding])


def recorded(built: Built, family: FamilyDecl = notes.FAMILY) -> Loaded:
    """The notes family as the server finds it, recording each adapter it builds."""

    def make(binding: Binding) -> object:
        built.bindings.append(binding)
        return family.make_adapter(binding)

    decl = replace(family, make_adapter=make)
    return Loaded((decl,), (), {tool.name: decl.key for tool in decl.tools})


@dataclass
class Notes:
    """One workspace of the test world, with the notes family's rows in main."""

    main: async_sessionmaker[AsyncSession]
    store: AsyncEngine
    owner: AsyncEngine
    ws: Workspace
    revision: int = 0

    @property
    def tenant_id(self) -> TenantId:
        return TenantId(self.ws.tenant.id)

    async def apply(
        self,
        finance: Sequence[str] = ("alice",),
        families: Sequence[JsonValue] = (LINE,),
        readers: Mapping[str, Sequence[str]] = DEALS_READ_BY_FINANCE,
    ) -> None:
        """The file's next revision: ``finance`` in its group, ``families`` on, ``readers``."""
        self.revision += 1
        new = NewRevision(
            tenant_id=self.tenant_id, revision=self.revision, parent=self.revision - 1 or None,
            body={"tool_families": list(families)},
            groups={"finance": [self.ws.members[name].id for name in finance]},
            readers={label: list(groups) for label, groups in readers.items()}, people={},
            digest=f"d{self.revision}", applied_by="test",
        )  # fmt: skip
        async with self.main.begin() as db:
            assert await add_revision(db, new)

    async def bind(self, family: str = "notes", endpoint: str | None = "notes://demo") -> None:
        """The operator binds the connection to ``family``: with ``endpoint``, or with no
        settings at all."""
        settings: dict[str, JsonValue] = {} if endpoint is None else {"endpoint": endpoint}
        bound = OperatorBinding(self.tenant_id, "notes-demo", family, settings)
        async with self.main.begin() as db:
            await set_binding(db, bound, set_by="test")

    async def unbind(self) -> None:
        """The operator removes the connection's binding."""
        async with self.main.begin() as db:
            assert await remove_binding(db, self.tenant_id, "notes-demo")

    async def feature(self, value: str | None) -> None:
        """Set Add-on tools' switch at the workspace, or clear it there (None) so it inherits."""
        target, tenant_id = FeatureTarget("workspace"), self.ws.tenant.id
        async with self.main.begin() as db:
            if value is None:
                await clear_feature_value(db, tenant_id=tenant_id, target=target, key="addon_tools")
            else:
                await set_feature_value(
                    db, tenant_id=tenant_id, target=target, key="addon_tools", value=value,
                    set_by=None, surface="chat",
                )  # fmt: skip

    async def link(self, name: str) -> None:
        async with self.main.begin() as db:
            made = await links.link_account(
                db, self.tenant_id, AccountId(self.ws.members[name].id),
                IdentityRef.parse(f"notes::u-{name}"), came_from="test",
            )  # fmt: skip
        assert isinstance(made, links.Link)

    def runtime(self, settings: Settings = ON, ports: DemoPorts | None = None) -> McpRuntime:
        return McpRuntime(
            session_factory=self.main,
            client=AsyncAnthropic(api_key="test"),
            settings=settings,
            deployment_default=DeploymentDefault(),
            data_engine=self.store,
            demo=ports or DemoPorts(now=lambda: NOW),
        )

    async def ask(
        self,
        name: str,
        place: str,
        *,
        found: Loaded | None = None,
        settings: Settings = ON,
        ports: DemoPorts | None = None,
    ) -> str:
        """``name`` calls the notes tool from ``place`` in a turn they started."""
        session = f"s-{uuid.uuid4().hex[:8]}"
        server = addon_server(self.runtime(settings, ports), self.ws.auth(name, session), found)
        async with asking(self.main, self.ws, name, place, session), Client(server) as client:
            return tool_text(await client.call_tool(TOOL, {"query": ""}))

    async def receipts(self) -> list[StoredReceipt]:
        return await stored_receipts(self.owner, self.tenant_id)


@pytest_asyncio.fixture
async def workspace(store_db: DataDb) -> AsyncIterator[Notes]:
    """A new workspace of the test world with alice's and bob's direct chats, and nothing of
    the notes family yet: no file, no binding, no link."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        dms = {"alice": ALICES_DM, "bob": BOBS_DM}
        yield Notes(main, store, owner, (await _stored_world(main, store, owner, dms=dms))[0])
    finally:
        await owner.dispose()
        await store.dispose()


async def turned_on(workspace: Notes, *linked: str) -> Notes:
    """The notes family on: finance (alice) reads deals, the connection bound to the demo
    notes, and ``linked`` linked to their notes accounts."""
    await workspace.apply()
    await workspace.bind()
    for name in linked:
        await workspace.link(name)
    return workspace


async def test_each_person_reads_their_own_and_their_groups_notes(workspace: Notes) -> None:
    """alice in her DM gets her draft plan and the deal sheet, not bob's todo list, with one
    ``released`` receipt naming her account and the label. bob in his DM gets his todo list
    only. alice in general, read by people outside finance, gets the nothing-here line."""
    w = await turned_on(workspace, "alice", "bob")
    alice = await w.ask("alice", ALICES_DM)
    assert ("draft plan" in alice, "deal sheet" in alice, "todo list" in alice) == (
        True,
        True,
        False,
    )
    [receipt] = await w.receipts()
    assert (receipt.tool, receipt.outcome, receipt.account_id) == (
        TOOL,
        "released",
        w.ws.members["alice"].id,
    )
    assert [(i.ref, i.why, i.label) for i in receipt.items] == [
        ("n-1", "owner", None),
        ("n-3", "label", "deals"),
    ]
    bob = await w.ask("bob", BOBS_DM)
    assert "todo list" in bob and "deal sheet" not in bob and "draft plan" not in bob
    assert await w.ask("alice", GENERAL) == NOTHING_HERE


async def test_an_owner_erased_while_the_read_runs_is_in_none_of_its_receipt(
    workspace: Notes, monkeypatch: pytest.MonkeyPatch
) -> None:
    """alice's account is erased (main's purge commits) after her read in her DM decided to
    release her own draft plan and before its receipt is written: the receipt keeps the item,
    and her id neither as the asker nor as the item's owner."""
    w = await turned_on(workspace, "alice")
    real = live_read.write_read_receipt

    async def erase_then_write(conn: AsyncConnection, *args: Any, **kwargs: Any) -> None:
        await purge_account(sm=w.main, account_id=w.ws.members["alice"].id)
        await real(conn, *args, **kwargs)

    monkeypatch.setattr(live_read, "write_read_receipt", erase_then_write)
    assert "draft plan" in await w.ask("alice", ALICES_DM)
    [receipt] = await w.receipts()
    assert (receipt.outcome, receipt.account_id) == ("released", None)
    assert [(i.ref, i.why, i.owner_account_id) for i in receipt.items] == [
        ("n-1", "owner", None),
        ("n-3", "label", None),
    ]


async def test_an_unlinked_person_gets_shared_notes_and_is_told_to_connect(
    workspace: Notes,
) -> None:
    """bob, not linked, outside finance, gets no note and the line that his notes account
    isn't connected yet. Once a revision adds him to finance he gets the deal sheet, and the
    same line, and never another person's note."""
    w = await turned_on(workspace, "alice")
    connect = NOT_LINKED.format(title="notes")
    assert await w.ask("bob", BOBS_DM) == f"{NOTHING_HERE}\n\n{connect}"
    await w.apply(finance=("alice", "bob"))
    after = await w.ask("bob", BOBS_DM)
    assert after.startswith("deal sheet\n") and after.endswith(f"\n\n{connect}")
    assert "draft plan" not in after and "todo list" not in after


async def test_a_family_dropped_from_the_file_leaves_the_same_chat_session(
    workspace: Notes,
) -> None:
    """In one chat session, alice finds the notes tool by tool search and uses it. A revision
    then drops notes from the file: the same session no longer finds it, and a call, through
    the search's own call or by name, is refused with the plain not-on line."""
    w = await turned_on(workspace, "alice")
    rt = w.runtime()
    proxied = {"name": TOOL, "arguments": {"query": ""}}
    async with (
        asking(w.main, w.ws, "alice", ALICES_DM, "s-same"),
        Client(addon_server(rt, w.ws.auth("alice", "s-same"), search=True)) as client,
    ):
        assert TOOL in tool_text(await client.call_tool("search_tools", {"query": "notes"}))
        assert "draft plan" in tool_text(await client.call_tool("call_tool", proxied))
        await w.apply(families=[])
        assert TOOL not in tool_text(await client.call_tool("search_tools", {"query": "notes"}))
        with pytest.raises(ToolError, match=re.escape(NOT_OFFERED)):
            await client.call_tool("call_tool", proxied)
        with pytest.raises(ToolError, match=re.escape(NOT_OFFERED)):
            await client.call_tool(TOOL, {"query": ""})


#: How a name is called: by itself, or through the tool search's own call.
PATHS: Mapping[str, Callable[[str], tuple[str, dict[str, Any]]]] = {
    "direct": lambda name: (name, {"query": ""}),
    "through the tool search": lambda name: ("call_tool", {"name": name, "arguments": {}}),
}
#: A name no tool has.
MADE_UP = "find_everything_ever"


class _Audited(Middleware):
    """Where the identity middleware sits (just inside the not-offered answer), what it
    audits for each call by its name: ``denied`` when the call raised `NotFoundError` or
    `AuthorizationError`, ``error`` for anything else raised, else ``allowed``."""

    def __init__(self) -> None:
        self.outcomes: dict[str, str] = {}

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        name = context.message.name
        try:
            result = await call_next(context)
        except (AuthorizationError, NotFoundError):
            self.outcomes[name] = "denied"
            raise
        except Exception:
            self.outcomes[name] = "error"
            raise
        self.outcomes[name] = "allowed"
        return result


class _RemovedAfterTheGate(Middleware):
    """Innermost, so it runs once the family gate has passed the call: the file's next
    revision drops the notes family before the tool rechecks it."""

    def __init__(self, workspace: Notes) -> None:
        self._workspace = workspace

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name == TOOL:
            await self._workspace.apply(families=[])
        return await call_next(context)


#: How the notes tool comes to be not offered to alice: the settings it is read under, and
#: whether the family is removed after the family gate passed the call.
HIDDEN: Mapping[str, tuple[Settings, bool]] = {
    "add-on tools and server history are off": (OFF, False),
    "add-on tools are off, server history is on": (HISTORY_ONLY, False),
    "removed between the gate and the binding recheck": (ON, True),
}


@pytest.mark.parametrize("how", list(HIDDEN))
@pytest.mark.parametrize("path", list(PATHS))
async def test_a_hidden_add_on_tool_answers_exactly_as_a_tool_that_does_not_exist(
    workspace: Notes, path: str, how: str
) -> None:
    """alice calls the notes tool, installed and accepted but not offered to her, and a name
    no tool has. The two whole responses are the same, byte for byte, in plain words, and
    both are audited as denied, so nothing shows that a family is installed. That holds when
    the gate refuses the call, and when the family is removed after the gate passed it and
    the tool's own recheck refuses it (its receipt says ``refused``). With Server history off,
    Daimon's own Server history tool keeps its own turned-off line: Daimon's tools are public, and
    that line tells the person what to ask for. With Server history on and Add-on tools off, that
    tool answers while the add-on stays hidden: the two switches are apart."""
    settings, removed = HIDDEN[how]
    w = await turned_on(workspace, "alice")
    session = f"s-{uuid.uuid4().hex[:8]}"
    server = addon_server(w.runtime(settings), w.ws.auth("alice", session), search=True)
    audited = _Audited()
    outermost = next(
        i for i, m in enumerate(server.middleware) if isinstance(m, NotOfferedMiddleware)
    )
    server.middleware.insert(outermost + 1, audited)
    if removed:
        server.add_middleware(_RemovedAfterTheGate(w))
    names = (TOOL, MADE_UP) if removed else (TOOL, MADE_UP, "search_server_history")
    async with asking(w.main, w.ws, "alice", ALICES_DM, session), Client(server) as client:
        answers = {name: await client.call_tool_mcp(*PATHS[path](name)) for name in names}
    assert answers[TOOL].model_dump_json() == answers[MADE_UP].model_dump_json()
    assert (answers[TOOL].isError, tool_text(answers[TOOL])) == (True, NOT_OFFERED)
    assert (audited.outcomes[TOOL], audited.outcomes[MADE_UP]) == ("denied", "denied")
    if removed:
        assert [r.outcome for r in await w.receipts()] == ["refused"]
        return
    daimons = answers["search_server_history"]
    turned_off = daimons.isError and "is turned off here" in tool_text(daimons)
    assert turned_off == (settings is OFF), tool_text(daimons)


class _TakesNoSettings:
    """The outside tool of a family that declares no settings: every note behind the demo
    endpoint, whoever asks. Its binding carries none."""

    def __init__(self, binding: Binding) -> None:
        assert binding.settings is None

    async def read(self, tool: str, call: ReadCall) -> list[Item]:
        return list(notes.NOTES["notes://demo"])


#: Where the notes family is offered to alice: the family as installed, and the endpoint its
#: connection is bound with (None: bound with no settings).
OFFERED: Mapping[str, tuple[FamilyDecl, str | None]] = {
    "on": (notes.FAMILY, "notes://demo"),
    "on, for a family that takes no settings": (
        replace(notes.FAMILY, settings=None, make_adapter=_TakesNoSettings),
        None,
    ),
}
#: Where the notes family is not offered to alice, though it is installed: what is missing.
UNOFFERED: Mapping[str, Mapping[str, Any]] = {
    "the file does not name it": {"families": []},
    "no operator binding for its connection": {"bound": None},
    "its connection is bound to another family": {"bound": "other"},
    "add-on tools are off, server history is on": {"settings": HISTORY_ONLY},
    "add-on tools and server history are off": {"settings": OFF},
    "a provider turn": {"auth": {"no_confirmation_surface": True}},
    "a self-hosted turn": {"auth": {"anthropic_disabled": True}},
}


@pytest.mark.parametrize("case", [*OFFERED, *UNOFFERED])
async def test_a_family_is_offered_only_where_it_is_on(workspace: Notes, case: str) -> None:
    """The family is listed and runs where the file names it, its connection is bound to it,
    Add-on tools is on and the turn is not native, whether or not the family takes settings.
    Server history's switch plays no part: it is off where the family runs, and on alone it offers
    nothing.
    Anywhere else it is not listed, and a call by
    its name is refused in plain words before any adapter is built. The tool itself, called
    past the gate, decides the same and raises the same refusal, whichever leaves the family
    off."""
    family, endpoint = OFFERED.get(case, OFFERED["on"])
    missing = UNOFFERED.get(case, {})
    await workspace.apply(families=missing.get("families", [LINE]))
    bound = missing.get("bound", "notes")
    if bound is not None:
        await workspace.bind(family=bound, endpoint=endpoint)
    await workspace.link("alice")
    built = Built()
    rt = workspace.runtime(missing.get("settings", ON))
    auth = replace(workspace.ws.auth("alice", "s-offer"), **missing.get("auth", {}))
    found = recorded(built, family)
    async with (
        asking(workspace.main, workspace.ws, "alice", ALICES_DM, "s-offer"),
        Client(addon_server(rt, auth, found)) as client,
    ):
        listed = {tool.name for tool in await client.list_tools()}
        if case in OFFERED:
            assert TOOL in listed
            daimons = await client.call_tool_mcp("search_server_history", {})
            assert "is turned off here" in tool_text(daimons), "Server history is off"
            assert "draft plan" in tool_text(await client.call_tool(TOOL, {"query": ""}))
            assert len(built.bindings) == 1
            return
        assert TOOL not in listed
        with pytest.raises(ToolError, match=re.escape(NOT_OFFERED)):
            await client.call_tool(TOOL, {"query": ""})
        [decl] = found.families
        with pytest.raises(NotOffered):
            await read_addon(rt, auth, decl, decl.tools[0], {})
    assert built.bindings == []


async def test_two_workspaces_naming_one_connection_read_through_their_own_binding(
    store_db: DataDb,
) -> None:
    """Two workspaces name the same connection, link alice as the same outside account and
    put her in the same group. Each operator bound it to another endpoint: each workspace's
    alice reads her own workspace's notes, from an adapter built with its own settings."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    built = Built()
    answers: list[str] = []
    try:
        for endpoint in ("notes://demo", "notes://demo-2"):
            w = Notes(main, store, owner, (await _stored_world(main, store, owner))[0])
            await w.apply()
            await w.bind(endpoint=endpoint)
            await w.link("alice")
            answers.append(await w.ask("alice", ALICES_DM, found=recorded(built)))
    finally:
        await owner.dispose()
        await store.dispose()
    assert ["draft plan" in a and "deal sheet" in a for a in answers] == [True, False]
    assert ["draft budget" in a and "price list" in a for a in answers] == [False, True]
    endpoints = [
        b.settings.endpoint for b in built.bindings if isinstance(b.settings, notes.NotesSettings)
    ]
    assert endpoints == ["notes://demo", "notes://demo-2"]
    assert len({b.tenant_id for b in built.bindings}) == 2


class _EveryNote:
    """A careless outside tool: every note behind the endpoint, whoever asks."""

    def __init__(self, binding: Binding) -> None:
        self._settings = binding.settings

    async def read(self, tool: str, call: ReadCall) -> list[Item]:
        assert isinstance(self._settings, notes.NotesSettings)
        return list(notes.NOTES[self._settings.endpoint])


async def test_another_persons_record_is_not_shown(workspace: Notes) -> None:
    """The outside tool hands alice's call bob's todo list too. alice in her DM does not get
    it: an owned note is read by its owner's account at the binding's provider and namespace,
    never by who asked."""
    w = await turned_on(workspace, "alice", "bob")
    careless = replace(notes.FAMILY, make_adapter=_EveryNote)
    found = Loaded((careless,), (), {TOOL: "notes"})
    alice = await w.ask("alice", ALICES_DM, found=found)
    assert "draft plan" in alice and "deal sheet" in alice and "todo list" not in alice


class _TooMuch:
    """An outside tool that returns one note more than a call may fetch."""

    def __init__(self, binding: Binding) -> None:
        self._inner = notes.NotesAdapter(binding)

    async def read(self, tool: str, call: ReadCall) -> list[Item]:
        found = await self._inner.read(tool, call)
        return [found[0]] * (MAX_FETCHED_ITEMS + 1)


def _in(namespace: str) -> JsonValue:
    return {"key": "notes", "connection": "notes-demo", "namespace": namespace}


#: A value only the add-on or the file holds, which no answer, tool error or log may carry.
MARKER = "alices secret plan"


class _Raising:
    """An outside tool whose read raises with what it read in the message."""

    def __init__(self, binding: Binding) -> None:
        pass

    async def read(self, tool: str, call: ReadCall) -> list[Item]:
        raise RuntimeError(MARKER)


class _Unencodable:
    """An outside tool that returns alice's note with a title no text encoding takes."""

    def __init__(self, binding: Binding) -> None:
        pass

    async def read(self, tool: str, call: ReadCall) -> list[Item]:
        return [Item("n-1", f"{MARKER}\ud800", "x", owner="u-alice")]


class _CheckedSettings(notes.NotesSettings):
    """Settings whose own check raises a plain exception that carries the value."""

    @field_validator("endpoint")
    @classmethod
    def _known(cls, endpoint: str) -> str:
        raise RuntimeError(f"{MARKER} {endpoint}")


class _CheckedSearch(notes.NotesSearch):
    """Arguments whose own check raises a plain exception that carries a marker."""

    @field_validator("query")
    @classmethod
    def _known(cls, query: str) -> str:
        raise RuntimeError(MARKER)


def _adapter(make: Callable[[Binding], object]) -> Callable[[FamilyDecl], FamilyDecl]:
    return lambda family: replace(family, make_adapter=make)


def _searched_by(model: type[notes.NotesSearch]) -> Callable[[FamilyDecl], FamilyDecl]:
    return lambda family: replace(family, tools=(replace(family.tools[0], args=model),))


#: Each way a call fails: the file's families and reader lines, how the notes family is
#: changed (a careless outside tool returns every owner's notes), and whether its adapter is
#: built at all.
FAILURES: Mapping[
    str,
    tuple[
        Sequence[JsonValue], Mapping[str, Sequence[str]], Callable[[FamilyDecl], FamilyDecl], bool
    ],
] = {
    "the outside tool raises": ((LINE,), DEALS_READ_BY_FINANCE, _adapter(_Raising), True),
    "a namespace no key can hold": (
        (_in("team a"),),
        DEALS_READ_BY_FINANCE,
        _adapter(_EveryNote),
        False,
    ),
    "a group no key can hold": ((LINE,), {"notes:deals": [MARKER]}, _adapter(_EveryNote), False),
    "a result past the fetch ceiling": ((LINE,), DEALS_READ_BY_FINANCE, _adapter(_TooMuch), True),
    "a title no text encoding takes": (
        (LINE,),
        DEALS_READ_BY_FINANCE,
        _adapter(_Unencodable),
        True,
    ),
    "a settings check that raises": (
        (LINE,),
        DEALS_READ_BY_FINANCE,
        lambda family: replace(family, settings=_CheckedSettings),
        False,
    ),
    "an arguments check that raises": (
        (LINE,),
        DEALS_READ_BY_FINANCE,
        _searched_by(_CheckedSearch),
        False,
    ),
}


@pytest.mark.parametrize("case", list(FAILURES))
async def test_a_failing_call_gives_the_failure_line_and_a_failed_receipt_and_logs_no_record(
    workspace: Notes, case: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Whatever fails inside the add-on boundary, from its settings and argument checks to
    counting what is shown, the agent gets the one failure line, nothing is shared, and the
    receipt says ``failed``. No value the add-on or the file holds (an owner, a title, what a
    check put in its message) reaches the answer, a tool error or any log, the server's own
    included. A binding no holder key can write is refused before its adapter is built."""
    families, readers, change, builds = FAILURES[case]
    w = await turned_on(workspace, "alice")
    await w.apply(families=families, readers=readers)
    built = Built()
    with structlog.testing.capture_logs() as logs:
        answer = await w.ask("alice", ALICES_DM, found=recorded(built, change(notes.FAMILY)))
    assert answer == FAILED.format(title="notes")
    assert [(r.outcome, r.items) for r in await w.receipts()] == [("failed", [])]
    assert bool(built.bindings) is builds
    said = f"{answer} {logs!r} {caplog.text}"
    assert not [value for value in (MARKER, "u-alice", "u-bob", "draft plan") if value in said]


@pytest.mark.parametrize("when", ["during the fetch", "after its receipt"])
async def test_a_call_cut_short_leaves_one_receipt(workspace: Notes, when: str) -> None:
    """A call held where the test holds it, then cancelled as the server cancels a call whose
    client left: its task group's scope. Cut during the outside call, it leaves one
    ``failed`` receipt and releases nothing. Cut after its receipt committed, its ``released``
    receipt stands, with no second one."""
    w = await turned_on(workspace, "alice")
    reached, hold = anyio.Event(), anyio.Event()

    class Held:
        def __init__(self, binding: Binding) -> None:
            self._inner = notes.NotesAdapter(binding)

        async def read(self, tool: str, call: ReadCall) -> list[Item]:
            reached.set()
            await hold.wait()
            return await self._inner.read(tool, call)

    async def held_after(engine: AsyncEngine, request: LiveRead) -> Shown:
        shown = await live_call(engine, request)
        reached.set()
        await hold.wait()
        return shown

    during = when == "during the fetch"
    family = replace(notes.FAMILY, make_adapter=Held) if during else notes.FAMILY
    ports = (
        DemoPorts(now=lambda: NOW) if during else DemoPorts(now=lambda: NOW, live_read=held_after)
    )
    rt = w.runtime(ports=ports)
    async with (
        asking(w.main, w.ws, "alice", ALICES_DM, "s-cut"),
        anyio.create_task_group() as calls,
    ):
        no_arguments = dict[str, object]()
        calls.start_soon(
            read_addon, rt, w.ws.auth("alice", "s-cut"), family, family.tools[0], no_arguments
        )
        await reached.wait()
        calls.cancel_scope.cancel()
    [receipt] = await w.receipts()
    expected = ("failed", 0) if during else ("released", 2)
    assert (receipt.outcome, len(receipt.items)) == expected


@pytest.mark.parametrize("path", sorted(NOT_BUILT))
async def test_each_path_that_is_not_built_reads_nothing_through_an_add_on(
    workspace: Notes, path: str
) -> None:
    """bob, linked and in finance, calls the notes tool from a path server history is not
    built for: nothing is read, no adapter is built, and the call leaves one ``refused``
    receipt with its token."""
    origin = NOT_BUILT[path]
    platform, started_by, thread = origin.platform, origin.started_by, origin.thread
    w = await turned_on(workspace, "bob")
    await w.apply(finance=("alice", "bob"))
    built = Built()
    [family] = recorded(built).families
    auth = w.ws.auth("bob", "s-path" if origin.turn else None, platform=platform)
    async with AsyncExitStack() as turn:
        if origin.turn:
            starter: TurnStarter | None = started_by
            await turn.enter_async_context(
                asking(
                    w.main,
                    w.ws,
                    "bob",
                    GENERAL,
                    "s-path",
                    platform=platform,
                    started_by=starter,
                    thread=thread,
                )  # fmt: skip
            )
        answer = await read_addon(w.runtime(), auth, family, family.tools[0], {})
    assert (answer, built.bindings) == (NOTHING_HERE, []), path
    assert [(r.outcome, r.token_id) for r in await w.receipts()] == [("refused", auth.token_jti)]


async def test_arguments_the_tool_refuses_are_named_in_daimons_words(workspace: Notes) -> None:
    """Arguments the tool's model refuses refuse the call with a ``refused`` receipt. The
    agent is told each field the model declares and what is wrong, never a value or the
    model's own message; a name the model does not declare is named as the arguments."""
    w = await turned_on(workspace, "alice")
    session = "s-arguments"
    server = addon_server(w.runtime(), w.ws.auth("alice", session))
    async with asking(w.main, w.ws, "alice", ALICES_DM, session), Client(server) as client:
        with pytest.raises(ToolError) as refused:
            await client.call_tool(TOOL, {"query": 5, "secret": "notes://hidden"})
    assert str(refused.value) == (
        "find_notes can't take these arguments: query: has the wrong kind of value; "
        "arguments: is not one it takes."
    )
    assert [r.outcome for r in await w.receipts()] == ["refused"]


async def test_a_moving_directory_is_answered_with_the_changed_line(workspace: Notes) -> None:
    """Every attempt's read goes stale: nothing is shared, the agent is told who can read
    changed, and the receipt says ``stale``."""
    w = await turned_on(workspace, "alice")

    async def always_stale(engine: AsyncEngine, request: LiveRead) -> Shown:
        raise StaleRead("the directory moved")

    rt = w.runtime(ports=DemoPorts(now=lambda: NOW, live_read=always_stale))
    async with asking(w.main, w.ws, "alice", ALICES_DM, "s-stale"):
        answer = await read_addon(
            rt, w.ws.auth("alice", "s-stale"), notes.FAMILY, notes.FAMILY.tools[0], {}
        )
    assert answer == CHANGED
    assert [r.outcome for r in await w.receipts()] == ["stale"]


@dataclass
class _Refused:
    """One way an add-on call is refused before anything is shared, as the ports make it: the
    place asked from, the live read's refusal of main's facts (raised each time), whether the
    directory says the asker is an app, and whether the room rules cannot be read."""

    place: str = ALICES_DM
    refusal: MainMoved | None = None
    app: bool = False
    unreadable: bool = False
    fetched: int = 0

    def ports(self) -> DemoPorts:
        base = DemoPorts(now=lambda: NOW)
        build = base.build_audience

        async def built(*args: Any, **kwargs: Any) -> AudienceContext | None:
            audience = await build(*args, **kwargs)
            return audience if audience is None or not self.app else replace(audience, app=True)

        async def unreadable(conn: Any, tenant_id: TenantId, *, now: Any) -> TenantAccessPolicy:
            raise AccessPolicyUnreadable(tenant_id=tenant_id)

        async def refused(engine: AsyncEngine, request: LiveRead) -> Shown:
            self.fetched += 1
            assert self.refusal is not None
            raise self.refusal

        async def no_wait(seconds: float) -> None:
            return None

        return replace(
            base,
            build_audience=built,
            room_policy=unreadable if self.unreadable else base.room_policy,
            live_read=refused if self.refusal else base.live_read,
            sleep=no_wait,
        )


@pytest.mark.parametrize(
    ("refused", "answer", "outcome", "fetched"),
    [
        (_Refused(app=True), ADDON_APP, "refused", 0),
        (_Refused(place=TEAM, unreadable=True), ADDON_POLICY_UNREADABLE, "refused", 0),
        (_Refused(refusal=MainMoved("no_roles")), ADDON_NO_ROLES, "refused", 1),
        (_Refused(refusal=MainMoved("no_state", lasting=True)), ADDON_LASTING, "refused", 1),
        (_Refused(refusal=MainMoved("moved")), ADDON_REFRESHING, "stale", Retry().attempts),
    ],
    ids=[
        "an app asking",
        "settings unreadable",
        "no internal roles",
        "facts unusable too long",
        "permissions changing",
    ],  # fmt: skip
)
async def test_an_add_on_refused_before_it_shares_says_so_in_its_own_words(
    workspace: Notes, refused: _Refused, answer: str, outcome: str, fetched: int
) -> None:
    """Through the real add-on call: an app asking reads nothing, as for copied history, since
    shared add-on results are for people in the organisation's groups; settings that cannot
    be read, a server with no internal roles named and main's facts unusable too long say who
    must act, at once; permissions still changing once the waits are over say so. Each answer
    is the add-on's own, about its shared results: none speaks of history. Nothing is shared,
    and the one receipt says why."""
    w = await turned_on(workspace, "alice")
    said = await w.ask("alice", refused.place, ports=refused.ports())
    assert said == answer
    assert "history" not in said.lower()
    assert refused.fetched == fetched
    assert [r.outcome for r in await w.receipts()] == [outcome]


@dataclass(frozen=True)
class Midway:
    """A change committed while the outside tool fetches: ``deployment_on`` whether the
    deployment turns Add-on tools On, ``before`` set up before the call. ``refused``: the call is refused as not offered;
    otherwise it builds again and reads through the binding as it now stands."""

    commit: Callable[[Notes], Awaitable[None]]
    deployment_on: bool = True
    before: Callable[[Notes], Awaitable[None]] | None = None
    refused: bool = True


async def _on_here(w: Notes) -> None:
    await w.feature("on")


#: Each input of ``ADMISSION_INPUTS``, by how a case changes it during the fetch. A new input
#: fails at collection until it has a case here.
MIDWAY: Mapping[str, Mapping[str, Midway]] = {
    "addon_tools": {
        "the workspace's On set Off": Midway(
            lambda w: w.feature("off"), deployment_on=False, before=_on_here
        ),
        "no workspace value, then Off": Midway(lambda w: w.feature("off")),
        "the workspace's On cleared to the deployment's Off": Midway(
            lambda w: w.feature(None), deployment_on=False, before=_on_here
        ),
    },
    "file_families": {"notes dropped from the file": Midway(lambda w: w.apply(families=[]))},
    "operator_binding": {
        "the connection unbound": Midway(lambda w: w.unbind()),
        "the connection's settings changed": Midway(
            lambda w: w.bind(endpoint="notes://demo-2"), refused=False
        ),
    },
    "binding_family": {
        "the connection bound to another family": Midway(lambda w: w.bind(family="other"))
    },
}
MIDWAY_CASES = [(name, case) for name in ADMISSION_INPUTS for case in MIDWAY[name]]


@pytest.mark.parametrize(
    ("name", "case"),
    [*MIDWAY_CASES, ("", "nothing")],
    ids=[*map("/".join, MIDWAY_CASES), "nothing"],
)
async def test_a_change_of_any_admission_input_during_the_fetch_lets_nothing_out(
    workspace: Notes, name: str, case: str
) -> None:
    """Through the server's own call, alice asks for her notes in her DM, and each input of
    the call's admission is changed while the outside tool fetches, once. Add-on tools switched
    Off at any tier, the family dropped from the file, its connection unbound or bound to
    another family: the call is refused as the gate refuses it, with one ``refused`` receipt
    and nothing let out. The operator's settings changed: what was fetched is dropped and the
    call reads again through the new binding. With nothing changed she reads her notes."""
    midway = MIDWAY[name][case] if name else None
    w = await turned_on(workspace, "alice")
    if midway is not None and midway.before is not None:
        await midway.before(w)
    pending = [midway] if midway is not None else []

    class ChangedMidway:
        def __init__(self, binding: Binding) -> None:
            self._inner = notes.NotesAdapter(binding)

        async def read(self, tool: str, call: ReadCall) -> list[Item]:
            fetched = await self._inner.read(tool, call)
            while pending:
                await pending.pop().commit(w)
            return fetched

    built = Built()
    found = recorded(built, replace(notes.FAMILY, make_adapter=ChangedMidway))
    settings = ON if midway is None or midway.deployment_on else OFF
    if midway is not None and midway.refused:
        with pytest.raises(ToolError, match=re.escape(NOT_OFFERED)):
            await w.ask("alice", ALICES_DM, found=found, settings=settings)
        assert [(r.outcome, r.items) for r in await w.receipts()] == [("refused", [])]
        return
    answer = await w.ask("alice", ALICES_DM, found=found, settings=settings)
    [receipt] = await w.receipts()
    endpoints = [
        b.settings.endpoint for b in built.bindings if isinstance(b.settings, notes.NotesSettings)
    ]
    if midway is None:
        assert [item.split("\n")[0] for item in answer.split("\n\n")] == [
            "draft plan",
            "deal sheet",
        ]
        assert (receipt.outcome, receipt.attempts, endpoints) == ("released", 1, ["notes://demo"])
    else:
        assert [item.split("\n")[0] for item in answer.split("\n\n")] == [
            "draft budget",
            "price list",
        ]
        assert (receipt.outcome, receipt.attempts, endpoints) == (
            "released",
            2,
            ["notes://demo", "notes://demo-2"],
        )


@pytest.mark.parametrize("name", list(IDENTITY_CHANGES))
async def test_a_stored_fact_of_the_caller_changed_during_the_fetch_lets_nothing_out(
    workspace: Notes, name: str
) -> None:
    """Through the server's own call, alice asks for her notes in her DM, and a stored fact of
    hers that each build reads again changes while the outside tool fetches. Nothing is let
    out: the call, building once, says who can read changed, and its receipt says ``stale``."""
    w = await turned_on(workspace, "alice")
    pending = [IDENTITY_CHANGES[name]]

    class ChangedMidway:
        def __init__(self, binding: Binding) -> None:
            self._inner = notes.NotesAdapter(binding)

        async def read(self, tool: str, call: ReadCall) -> list[Item]:
            fetched = await self._inner.read(tool, call)
            while pending:
                await pending.pop()(w.main, w.ws)
            return fetched

    found = recorded(Built(), replace(notes.FAMILY, make_adapter=ChangedMidway))
    ports = DemoPorts(now=lambda: NOW, retry=Retry(attempts=1))
    answer = await w.ask("alice", ALICES_DM, found=found, ports=ports)
    assert not pending, "changed during the fetch"
    assert answer == CHANGED
    assert [(r.outcome, r.items) for r in await w.receipts()] == [("stale", [])]


async def test_an_add_on_call_ends_by_its_deadline(workspace: Notes) -> None:
    """Through the server's own call, with a whole-call deadline of 0.3 s and an outside tool
    that would answer after a minute: the call ends at its deadline with the failure line,
    nothing is let out, and its one receipt says ``failed``."""
    w = await turned_on(workspace, "alice")

    class Slow:
        def __init__(self, binding: Binding) -> None:
            pass

        async def read(self, tool: str, call: ReadCall) -> list[Item]:
            await anyio.sleep(60)
            return []

    found = recorded(Built(), replace(notes.FAMILY, make_adapter=Slow))
    ports = DemoPorts(now=lambda: NOW, call_deadline_s=0.3)
    with anyio.fail_after(5):
        answer = await w.ask("alice", ALICES_DM, found=found, ports=ports)
    assert answer == FAILED.format(title="notes")
    assert [(r.outcome, r.items) for r in await w.receipts()] == [("failed", [])]
    assert CALL_DEADLINE_S == CALL_SECONDS + READ_DEADLINE_S == 25, "the 25 s the page says"
    assert take_down.IN_CALL <= CALL_DEADLINE_S, "an undo's notebook take-down fits in its call"


async def test_an_add_on_call_whose_clock_passes_its_deadline_before_its_commit_lets_nothing_out(
    workspace: Notes,
) -> None:
    """Through the server's own call, with an outside tool that moves the call's clock far past
    its deadline and then answers: the fetch finishes with no cancellation delivered, and the
    deadline's one check, just before the commit that carries the receipt, rolls the call
    back. Nothing is let out, and its one receipt says ``failed``."""
    w = await turned_on(workspace, "alice")
    now = [0.0]

    class Late:
        def __init__(self, binding: Binding) -> None:
            self._inner = notes.NotesAdapter(binding)

        async def read(self, tool: str, call: ReadCall) -> list[Item]:
            now[0] += 1000.0
            return await self._inner.read(tool, call)

    found = recorded(Built(), replace(notes.FAMILY, make_adapter=Late))
    ports = DemoPorts(now=lambda: NOW, clock=lambda: now[0], retry=Retry(attempts=1))
    answer = await w.ask("alice", ALICES_DM, found=found, ports=ports)
    assert answer == FAILED.format(title="notes")
    assert [(r.outcome, r.items) for r in await w.receipts()] == [("failed", [])]


def _planted(*names: str) -> Loaded:
    """A family that claims ``names``, each a name Daimon has."""
    decl = FamilyDecl(
        key="planted",
        title="planted",
        provider="planted",
        api_version=API_VERSION,
        tools=tuple(ReadTool(name, "Finds things.", notes.NotesSearch) for name in names),
        labels=frozenset(),
        make_adapter=notes.NotesAdapter,
    )
    return Loaded((decl,), (), dict.fromkeys(names, decl.key))


@pytest.fixture(scope="module")
def server() -> Any:
    """The production server, built as `create_mcp_app` builds it, with a data store; built
    only, so it connects to no database."""
    return create_mcp_app(
        settings=fully_configured_settings(),
        sessionmaker=async_sessionmaker(),
        auth=StaticTokenVerifier(tokens={}),
        anthropic=build_stub_anthropic(),
    )


async def test_registered_names_are_what_the_server_answers_to(server: Any) -> None:
    """`registered_names` reads the server's own components: every tool it lists, and the
    two the tool search adds."""
    mcp: FastMCP = server.state.mcp
    listed = {tool.name for tool in await mcp.local_provider.list_tools()}
    assert registered_names(mcp) == listed | {"search_tools", "call_tool"}


@pytest.mark.parametrize(
    "claimed",
    [
        ("where_am_i",),
        ("search_tools",),
        ("search_server_history",),
        ("rename_server_history_day", "undo_change"),
        ("where_am_i", "find_more"),
    ],
    ids=[
        "an ungated tool",
        "the tool search",
        "a gated tool",
        "the change tool",
        "one name of several",
    ],
)
async def test_a_planted_family_claiming_a_product_tools_name_is_not_accepted(
    server: Any, claimed: tuple[str, ...]
) -> None:
    """Walking the production server's registered names, a family that claims one of them
    is not accepted, whole: the gate still classes each name as Daimon's (gated or not, by
    its own map), and a server that refuses duplicates still starts with the family found."""
    mcp: FastMCP = server.state.mcp
    names = registered_names(mcp) - frozenset(server.state.addons.owners)
    assert set(claimed) - {"find_more"} <= names
    planted = _planted(*claimed)
    catalogue = accepted(names, planted)
    assert catalogue.families == () and dict(catalogue.owners) == {}
    for name in claimed:
        assert server_gate_key(name, catalogue) == server_gate_key(name)
    assert gated_tools(["addon_tools"], catalogue) == gated_tools(["addon_tools"])
    nowhere = create_async_engine("postgresql+asyncpg://nobody@127.0.0.1:1/none")
    rt = McpRuntime(
        session_factory=async_sessionmaker(),
        client=AsyncAnthropic(api_key="test"),
        settings=ON,
        deployment_default=DeploymentDefault(),
        data_engine=nowhere,
    )
    fresh = FastMCP("daimon", on_duplicate="error")
    fresh.tool(lambda: "Daimon's own", name=claimed[0])
    register_addon_tools(fresh, rt, planted)
    await nowhere.dispose()
    async with Client(fresh) as client:
        assert tool_text(await client.call_tool(claimed[0], {})) == "Daimon's own"


def test_every_add_on_tool_is_derived_where_a_product_tool_is_listed(server: Any) -> None:
    """Each installed add-on tool, from `installed()`: the server registered it from the
    accepted catalogue, whose tools the gate classes as Add-on tools'; the sealed-settings sweep
    classes it as a read; the schema snapshot leaves it to its own package. A session's hidden
    tools carry no add-on tool: the process that builds them registers none, so the server's
    family gate takes it off the list where Add-on tools is off
    (`test_a_family_is_offered_only_where_it_is_on`)."""
    catalogue: Loaded = server.state.addons
    snapshots = Path(__file__).parent / "__snapshots__" / "test_tool_schema_snapshot"
    for family in installed().families:
        for tool in family.tools:
            name = tool.name
            assert catalogue.owners.get(name) == family.key
            assert server_gate_key(name, catalogue) == "addon_tools"
            assert name in gated_tools(["addon_tools"], catalogue)
            assert name not in gated_tools(GATED_KEYS)
            assert ADDON_EXEMPT[name]
            assert not (
                snapshots / f"test_rendered_tool_schema_matches_snapshot[{name}].json"
            ).exists()
