"""Saving an agent's keys by Space (`daimon.core.key_saves`), and every path that does.

Found from the code (AST): every writer of an agent's keys either asks the `spaces` switch
in the same module before it writes by agent (today's code Off and Report only, by Space
On), keeps its key by agent with a reason, or waits on the key forms with a reason; the
writers by Space are called from `key_saves` alone.

Against the database, On, in a workspace that names two Spaces with rooms of their own:

- In a room a key goes to the room's Space: its member saves there; anyone else is told
  whose room it is, and a workspace admin who is no member saves there too.
- In a private place a person in one Space saves there without a choice; a person in two
  must choose, among their own Spaces only.
- A list shows what the place reaches, each key with its version; a replace or removal on
  an old version is refused, and acts on the version listed; a save without a version only
  adds.
- A name two of a person's Spaces hold: the place's list hides it and a removal by name
  alone is refused; the agent page lists it once per Space, and each copy changes alone.
- A key shared across Spaces is changed by an admin only.
- A place Daimon cannot prove, and a room outside every Space, save nothing.
- The web app's agent page (`daimon.core.agent_keys`) at On, Off and with no value.
"""

from __future__ import annotations

import ast
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from daimon.core import agent_keys, key_saves, space_reads
from daimon.core._models import AgentFile
from daimon.core.agent_editing import AgentActor, AgentEditDeps, AgentEditError
from daimon.core.agent_target import AgentTarget
from daimon.core.authz import Subject, Surface
from daimon.core.call_place import CallPlace
from daimon.core.stores.agent_files import put_space_file
from daimon.core.stores.spaces import named_space_id, workspace_space_id
from daimon.core.turn.approvals import SWITCH_UNREAD_STEP, SWITCH_UNREAD_WHAT
from sqlalchemy import select, update

from . import test_space_reads
from .test_space_reads import (
    CORE_ROOM,
    GENERAL,
    _ana_in_both,  # pyright: ignore[reportPrivateUsage]
    _call,  # pyright: ignore[reportPrivateUsage]
    _Named,  # pyright: ignore[reportPrivateUsage]
)

#: The world of `test_space_reads`: two named Spaces with rooms of their own, the switch On.
named = test_space_reads.named

ROOT = Path(__file__).parents[3] / "packages"
KEY_SAVES = "core/daimon/core/key_saves.py"

# ---- Every writer, found from the code -----------------------------------------------------

#: A writer of an agent's keys by agent (`stores.agent_files`).
BY_AGENT = frozenset(
    {"put_agent_file", "put_agent_file_if_unchanged", "delete_agent_file", "lock_agent_keys"}
)
#: A writer by Space: `key_saves` alone calls one.
BY_SPACE = frozenset({"put_space_file", "delete_space_file", "lock_space_keys"})

Unit = tuple[str, str]
"""(file under `packages/`, enclosing function)."""

#: Writers by agent that ask the switch first, and the path each is.
ASKS_THE_SWITCH: dict[Unit, str] = {
    ("core/daimon/core/agent_keys.py", "set_key"): "the web app's agent page: add or replace",
    ("core/daimon/core/agent_keys.py", "remove_key"): "the web app's agent page: remove",
    ("adapters/mcp/daimon/adapters/mcp/tools/agent_removal.py", "_remove_agent_key_impl"): (
        "the MCP tool `remove_agent_key`"
    ),
}
#: The key lists that ask the switch first (each a read by agent Off,
#: `test_space_reads.TODAYS_ANSWER`).
LISTS_ASK_THE_SWITCH: dict[Unit, str] = {
    ("core/daimon/core/agent_keys.py", "list_key_names"): "the web app's agent page",
    ("core/daimon/core/agent_keys.py", "key_spaces"): "where a key from the agent page can go",
    ("adapters/mcp/daimon/adapters/mcp/tools/agent_removal.py", "_list_agent_keys_impl"): (
        "the MCP tool `list_agent_keys`"
    ),
}
_NOTES = "keys an agent saves itself stay with the agent: its own private notes"
_FORMS = "a key form's write (Discord, Slack, Teams, the web chat): moves with the key forms"
#: Writers by agent that do not ask, and why.
KEEPS_THE_AGENT: dict[Unit, str] = {
    ("adapters/mcp/daimon/adapters/mcp/tools/self_edit.py", "_self_write_file_impl"): _NOTES,
    ("adapters/mcp/daimon/adapters/mcp/tools/self_edit.py", "_self_delete_file_impl"): _NOTES,
    ("core/daimon/core/credential_submit.py", "apply_env_submit"): _FORMS,
    ("core/daimon/core/credential_submit.py", "_write_entries"): _FORMS,
    ("core/daimon/core/credential_submit.py", "apply_env_file_submit"): _FORMS,
}


def _product_files() -> list[Path]:
    return [
        *(ROOT / "core").glob("daimon/**/*.py"),
        *(ROOT / "adapters").glob("*/daimon/**/*.py"),
    ]


def _name(func: ast.expr) -> str | None:
    if isinstance(func, ast.Attribute):
        return func.attr
    return func.id if isinstance(func, ast.Name) else None


def _calls(source: str) -> dict[str, set[str]]:
    """Each top-level function or method (`Class.method`, nested functions folded into
    theirs) and the names it calls."""
    found: dict[str, set[str]] = {}

    def walk(node: ast.AST, unit: str | None) -> None:
        for child in ast.iter_child_nodes(node):
            here = unit
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef) and unit is None:
                here = child.name
            elif isinstance(child, ast.ClassDef) and unit is None:
                for item in child.body:
                    if isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef):
                        walk(item, f"{child.name}.{item.name}")
                continue
            if isinstance(child, ast.Call) and here is not None:
                name = _name(child.func)
                if name is not None:
                    found.setdefault(here, set()).add(name)
            walk(child, here)

    walk(ast.parse(source), None)
    return found


def _asks(calls: dict[str, set[str]], unit: str) -> bool:
    """`unit` asks the switch's key mode, itself or through a function of its module."""
    askers = {u for u, names in calls.items() if "key_mode" in names}
    return bool(calls.get(unit, set()) & ({"key_mode"} | askers))


def test_every_key_writer_asks_the_switch_keeps_the_agent_or_waits_with_a_reason() -> None:
    by_agent: set[Unit] = set()
    by_space: set[Unit] = set()
    lists: dict[Unit, dict[str, set[str]]] = {}
    for path in _product_files():
        text = path.read_text()
        rel = str(path.relative_to(ROOT))
        if not any(n in text for n in (*BY_AGENT, *BY_SPACE, "key_mode")):
            continue
        calls = _calls(text)
        for unit, names in calls.items():
            if names & BY_AGENT:
                by_agent.add((rel, unit))
            if names & BY_SPACE:
                by_space.add((rel, unit))
        lists[(rel, "")] = calls
    assert {unit for unit, _ in by_space} <= {KEY_SAVES}, "a write by Space goes through key_saves"
    assert by_agent == set(ASKS_THE_SWITCH) | set(KEEPS_THE_AGENT), (
        "ask the switch first (`space_reads.key_mode`), or list the writer with why"
    )
    for rel, unit in (*ASKS_THE_SWITCH, *LISTS_ASK_THE_SWITCH):
        assert _asks(lists[(rel, "")], unit), (rel, unit, "asks the switch before by agent")
    for rel, unit in KEEPS_THE_AGENT:
        assert not _asks(lists[(rel, "")], unit), (rel, unit, "routed: move it to the askers")


# ---- Against the database, On --------------------------------------------------------------


def _allow(_replaces: bool) -> None:
    return None


async def _here(world: _Named, call: CallPlace, *, admin: bool = False) -> key_saves.Here:
    return await key_saves.here_at(world.sessions, call, admin=admin)


async def _save(world: _Named, here: key_saves.Here, key: str, value: str = "v", **kw: Any) -> Any:
    fields: dict[str, Any] = {"space": None, "version": None, "allowed": _allow} | kw
    return await key_saves.save(
        world.sessions, here, key=key, content=value, set_by=world.ana, **fields
    )


async def _list(world: _Named, here: key_saves.Here) -> list[key_saves.Listed]:
    async with world.sessions() as s:
        return await key_saves.listed(s, here)


async def _rows(world: _Named, key: str) -> list[tuple[uuid.UUID | None, uuid.UUID]]:
    async with world.sessions() as s:
        found = await s.execute(
            select(AgentFile.space_id, AgentFile.agent_id).where(
                AgentFile.tenant_id == world.tenant, AgentFile.key == key
            )
        )
        return [(space, agent) for space, agent in found]


async def test_in_a_room_a_member_or_an_admin_saves_into_its_space(named: _Named) -> None:
    """Spaces On, in a room a key goes to the room's Space. A member saves there; anyone
    else is told whose room it is and saves nothing; a workspace admin who is no member
    saves there too, and lists what is there."""
    core = named_space_id(named.tenant, "core")
    ana = await _here(named, _call(named, room=CORE_ROOM))
    await _save(named, ana, "CORE_TOKEN")
    assert await _rows(named, "CORE_TOKEN") == [(core, core)], "the Space and its stand-in"
    ben = await _here(named, _call(named, room=CORE_ROOM, ben=True))
    with pytest.raises(key_saves.KeySaveRefused) as refused:
        await _save(named, ben, "BEN_TOKEN")
    assert (refused.value.what, refused.value.step) == (
        "Only people in core can change keys here.",
        "Ask someone in core, or an admin.",
    )
    assert await _list(named, ben) == [], "a member of another Space lists nothing here"
    assert await _rows(named, "BEN_TOKEN") == []
    admin = await _here(named, _call(named, room=CORE_ROOM, ben=True), admin=True)
    await _save(named, admin, "ADMIN_TOKEN")
    assert await _rows(named, "ADMIN_TOKEN") == [(core, core)]
    assert [(k.key, k.changeable) for k in await _list(named, admin)] == [
        ("ADMIN_TOKEN", True),
        ("CORE_TOKEN", True),
    ]


async def test_privately_one_space_needs_no_choice_and_two_need_one_of_theirs(
    named: _Named,
) -> None:
    core, ops = named_space_id(named.tenant, "core"), named_space_id(named.tenant, "ops")
    dm = await _here(named, _call(named, room=None))
    assert [c.label for c in dm.choices] == ["People in core"]
    await _save(named, dm, "ONE_SPACE")
    assert await _rows(named, "ONE_SPACE") == [(core, core)]
    await _ana_in_both(named)
    both = await _here(named, _call(named, room=None))
    assert [(c.space_id, c.label) for c in both.choices] == [
        (core, "People in core"),
        (ops, "People in ops"),
    ]
    for chosen in (None, uuid.uuid4()):
        with pytest.raises(key_saves.KeySaveRefused) as refused:
            await _save(named, both, "TWO_SPACES", space=chosen)
        assert (refused.value.kind, refused.value.what) == (
            "choose",
            "Choose who can use this key.",
        )
    await _save(named, both, "TWO_SPACES", space=ops)
    assert await _rows(named, "TWO_SPACES") == [(ops, ops)]


async def test_a_list_carries_versions_and_a_change_acts_on_the_version_listed(
    named: _Named,
) -> None:
    here = await _here(named, _call(named, room=CORE_ROOM))
    told: list[bool] = []
    await _save(named, here, "API_KEY", "one", allowed=told.append)
    [first] = await _list(named, here)
    with pytest.raises(key_saves.KeySaveRefused) as exists:
        await _save(named, here, "API_KEY", "unseen")
    assert str(exists.value) == (
        "API_KEY is already saved for people in core. To change it, replace it from the list."
    ), "a save without the version it replaces only adds"
    assert [k.version for k in await _list(named, here)] == [first.version]
    await _save(named, here, "API_KEY", "two", version=first.version, allowed=told.append)
    assert told == [False, True], "the path's own rule hears whether it replaces"
    [second] = await _list(named, here)
    assert second.version != first.version, "every write leaves a new version"
    for change in (
        _save(named, here, "API_KEY", "three", version=first.version),
        key_saves.remove(named.sessions, here, key="API_KEY", version=first.version),
    ):
        with pytest.raises(key_saves.KeySaveRefused) as refused:
            await change
        assert (refused.value.kind, str(refused.value)) == (
            "stale",
            "API_KEY changed meanwhile. Reload and try again.",
        )
    assert await key_saves.remove(named.sessions, here, key="API_KEY", version=second.version)
    assert await _list(named, here) == []
    assert not await key_saves.remove(named.sessions, here, key="API_KEY", version=None)


async def test_a_key_shared_across_spaces_is_changed_by_an_admin_only(named: _Named) -> None:
    workspace = workspace_space_id(named.tenant)
    async with named.sessions.begin() as s:
        await put_space_file(
            s,
            tenant_id=named.tenant,
            space_id=workspace,
            key="SHARED",
            content="all",
            set_by_account_id=None,
            expected_updated_at=None,
        )
        await s.execute(
            update(AgentFile)
            .where(AgentFile.space_id == workspace, AgentFile.key == "SHARED")
            .values(shared_across_spaces=True)
        )
    ana = await _here(named, _call(named, room=CORE_ROOM))
    [listed] = await _list(named, ana)
    assert (listed.key, listed.changeable, listed.note) == ("SHARED", False, key_saves.SHARED_NOTE)
    with pytest.raises(key_saves.KeySaveRefused) as refused:
        await key_saves.remove(named.sessions, ana, key="SHARED", version=listed.version)
    assert str(refused.value) == "SHARED is shared with every Space. Only an admin can change it."
    admin = await _here(named, _call(named, room=CORE_ROOM), admin=True)
    [mine] = await _list(named, admin)
    assert mine.changeable
    assert await key_saves.remove(named.sessions, admin, key="SHARED", version=mine.version)
    assert await _rows(named, "SHARED") == []


async def test_nowhere_a_key_would_reach_saves_nothing(named: _Named) -> None:
    """A place Daimon cannot prove, and a room outside every Space: nothing listed, nothing
    saved, and the person is told why."""
    unknown = await _here(named, CallPlace.unknown(named.tenant), admin=True)
    outside = await _here(named, _call(named, room=GENERAL), admin=True)
    for here, what in (
        (unknown, "Daimon couldn't tell where you are, so it saved nothing."),
        (outside, "This room isn't in a Space, so a key saved here would reach nobody."),
    ):
        assert await _list(named, here) == [] and here.choices == ()
        with pytest.raises(key_saves.KeySaveRefused) as refused:
            await _save(named, here, "NOWHERE")
        assert refused.value.what == what
    assert await _rows(named, "NOWHERE") == []


async def test_a_name_two_of_a_persons_spaces_hold_changes_only_where_it_lives(
    named: _Named, monkeypatch: pytest.MonkeyPatch
) -> None:
    core, ops = named_space_id(named.tenant, "core"), named_space_id(named.tenant, "ops")
    await _ana_in_both(named)
    dm = await _here(named, _call(named, room=None))
    for space in (core, ops):
        await _save(named, dm, "TWICE_TOKEN", space=space)
    assert await _list(named, dm) == [], "the place's list hides a name two Spaces hold"
    with pytest.raises(key_saves.KeySaveRefused) as refused:
        await key_saves.remove(named.sessions, dm, key="TWICE_TOKEN", version=None)
    assert refused.value.what == (
        "TWICE_TOKEN is saved in more than one of your Spaces, so Daimon can't tell which one."
    )
    page = _page(named, monkeypatch)
    call = {"deps": page.deps, "actor": page.actor, "ma_agent_id": page.ma}
    in_core, in_ops = await agent_keys.list_key_names(**call)
    assert [(k.key, k.space, k.space_label) for k in (in_core, in_ops)] == [
        ("TWICE_TOKEN", core, "People in core"),
        ("TWICE_TOKEN", ops, "People in ops"),
    ], "the page lists each copy with its Space"
    with pytest.raises(AgentEditError) as unseen:
        await agent_keys.set_key(**call, key="TWICE_TOKEN", value="new", space=ops)
    assert unseen.value.kind == "forbidden"
    await agent_keys.set_key(
        **call, key="TWICE_TOKEN", value="new", space=ops, version=in_ops.version
    )
    assert await agent_keys.remove_key(**call, key="TWICE_TOKEN", version=in_core.version)
    [left] = await agent_keys.list_key_names(**call)
    assert (left.space, left.version != in_ops.version) == (ops, True), "each copy alone"


# ---- The web app's agent page --------------------------------------------------------------


def _page(world: _Named, monkeypatch: pytest.MonkeyPatch, *, admin: bool = False) -> Any:
    """The agent page's key functions, as Ana, the agent's owner, for an agent of her own."""
    agent = uuid.uuid4()
    target = AgentTarget(
        agent=SimpleNamespace(name="helper"),  # pyright: ignore[reportArgumentType]
        agent_id=agent,
        owned=True,
        managed=False,
        sees_setup=True,
        views_setup=True,
    )

    async def load(*_a: object, **_k: object) -> AgentTarget:
        return target

    monkeypatch.setattr(agent_keys, "load_target", load)
    deps = AgentEditDeps(client=None, session_factory=world.sessions, public_url=None)  # pyright: ignore[reportArgumentType]
    actor = AgentActor(world.tenant, world.ana, Subject(is_admin=admin), Surface.HUB)
    return SimpleNamespace(deps=deps, actor=actor, agent=agent, ma="ag_page")


async def test_the_agent_page_saves_by_space_on_and_by_agent_off(
    named: _Named, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The page is the person's own place. On, it lists their Spaces' keys with versions,
    offers a choice only for two Spaces, and saves into the one chosen; Off, every call is
    today's by agent, and the list carries nothing more; with no value, it refuses in the
    one wording."""
    page = _page(named, monkeypatch)
    core, ops = named_space_id(named.tenant, "core"), named_space_id(named.tenant, "ops")
    call = {"deps": page.deps, "actor": page.actor, "ma_agent_id": page.ma}
    assert await agent_keys.key_spaces(**call) == [
        agent_keys.KeySpace(id=core, label="People in core")
    ]
    await agent_keys.set_key(**call, key="SERVICE_API_KEY", value="one")
    [listed] = await agent_keys.list_key_names(**call)
    assert (listed.key, listed.can_change) == ("SERVICE_API_KEY", True) and listed.version
    await _ana_in_both(named)
    assert [s.label for s in await agent_keys.key_spaces(**call)] == [
        "People in core",
        "People in ops",
    ]
    with pytest.raises(AgentEditError) as refused:
        await agent_keys.set_key(**call, key="OPS_API_KEY", value="two")
    assert (refused.value.kind, str(refused.value)) == (
        "invalid",
        "Choose who can use this key. Pick one of your Spaces, then save.",
    )
    await agent_keys.set_key(**call, key="OPS_API_KEY", value="two", space=ops)
    assert await _rows(named, "OPS_API_KEY") == [(ops, ops)]
    assert await agent_keys.remove_key(**call, key="SERVICE_API_KEY", version=listed.version)
    assert await _rows(named, "SERVICE_API_KEY") == []

    def mode(value: str) -> Any:
        async def key_mode(_switch: object) -> str:
            return value

        return key_mode

    monkeypatch.setattr(space_reads, "key_mode", mode("by agent"))
    assert await agent_keys.key_spaces(**call) == []
    await agent_keys.set_key(**call, key="AGENT_API_KEY", value="three", space=ops)
    [(_, agent)] = await _rows(named, "AGENT_API_KEY")
    assert agent == page.agent, "Off: by agent, whatever Space is sent"
    assert [(k.key, k.version) for k in await agent_keys.list_key_names(**call)] == [
        ("AGENT_API_KEY", None)
    ]

    monkeypatch.setattr(space_reads, "key_mode", mode("none"))
    for change in (
        agent_keys.list_key_names(**call),
        agent_keys.set_key(**call, key="AGENT_API_KEY", value="four"),
        agent_keys.remove_key(**call, key="AGENT_API_KEY"),
    ):
        with pytest.raises(AgentEditError) as unread:
            await change
        assert (unread.value.kind, str(unread.value)) == (
            "unavailable",
            f"{SWITCH_UNREAD_WHAT} {SWITCH_UNREAD_STEP}",
        )
