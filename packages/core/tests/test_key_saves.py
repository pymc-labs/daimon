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
from daimon.core.continuity.messages import YOU_CHOOSE
from daimon.core.stores import discord_raw_facts as raw_facts
from daimon.core.stores.agent_files import put_space_file
from daimon.core.stores.discord_raw_facts import Member
from daimon.core.stores.spaces import named_space_id, workspace_space_id
from daimon.core.turn.approvals import SWITCH_UNREAD_STEP, SWITCH_UNREAD_WHAT
from sqlalchemy import select, update

from . import test_space_reads
from .test_space_reads import (
    CORE_ROLE,
    CORE_ROOM,
    GENERAL,
    GUILD,
    STAFF,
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
    ("core/daimon/core/credential_submit.py", "apply_env_submit"): (
        "a key form's one key (Discord, Slack, Teams, the web chat)"
    ),
    ("core/daimon/core/credential_submit.py", "apply_env_file_submit"): (
        "a key form's .env file (Discord, Slack, Teams)"
    ),
    ("core/daimon/core/credential_submit.py", "_write_entries"): (
        "the .env file's keys, for `apply_env_file_submit`, which asked"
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
#: Writers by agent that do not ask, and why.
KEEPS_THE_AGENT: dict[Unit, str] = {
    ("adapters/mcp/daimon/adapters/mcp/tools/self_edit.py", "_self_write_file_impl"): _NOTES,
    ("adapters/mcp/daimon/adapters/mcp/tools/self_edit.py", "_self_delete_file_impl"): _NOTES,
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
    """`unit` asks the switch's key mode, itself or through a function of its module, or
    is called in its module only by functions that do (and is handed their answer)."""
    asking = {"key_mode"} | {u for u, names in calls.items() if "key_mode" in names}
    if calls.get(unit, set()) & asking:
        return True
    callers = [names for u, names in calls.items() if u != unit and unit in names]
    return bool(callers) and all(names & asking for names in callers)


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


# ---- The key forms (Discord, Slack, Teams, the web chat), On --------------------------------


def _form(world: _Named, *, room: str | None, ben: bool = False, **kw: Any) -> Any:
    """A key form the agent posted in `room`, or in the person's DM, for Ana (or Ben)."""
    from datetime import UTC, datetime, timedelta

    from daimon.core.stores.domain import CredentialRequestRow

    now = datetime.now(UTC)
    fields: dict[str, Any] = {
        "token": f"tok-{uuid.uuid4()}",
        "kind": "env",
        "tenant_id": world.tenant,
        "agent_id": uuid.uuid4(),
        "account_id": world.ben if ben else world.ana,
        "target": "SERVICE_API_KEY",
        "mcp_server_url": None,
        "requester_platform_user_id": test_space_reads.BEN_D if ben else test_space_reads.ANA_D,
        "channel_id": room or "dm-channel",
        "platform": "discord",
        "parent_channel_id": room or "dm-channel",
        "origin_thread_id": room or f"dm:{uuid.uuid4()}",
        "idempotency_key": uuid.uuid4(),
        "target_name": "helper",
        "responder_name": "Daimon",
        "created_at": now,
        "expires_at": now + timedelta(hours=1),
        "used_at": None,
    } | kw
    return CredentialRequestRow(**fields)


async def _submit(world: _Named, row: Any, value: str = "v", **keys: Any) -> Any:
    from datetime import UTC, datetime

    from daimon.core import credential_submit

    async def never() -> bool:
        return False

    options: dict[str, Any] = {"admin": False} | keys

    plan = await credential_submit.prepare_env_submit(
        world.sessions,
        row=row,
        replacement_refused=never,
        keys=credential_submit.form_keys(world.sessions, row, **options),
    )
    if plan.refused is not None:
        return plan.refused
    return await credential_submit.apply_env_submit(
        world.sessions,
        row=row,
        agent=SimpleNamespace(),  # pyright: ignore[reportArgumentType]
        platform=None,
        value=value,
        plan=plan,
        now=datetime.now(UTC),
    )


async def test_a_key_form_saves_into_its_places_space_on_and_by_agent_off(
    named: _Named, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A key form (one shared core flow for every chat app) saves where it was posted: a
    room's Space for its member or an admin; a DM's one Space; in two, the Space chosen in
    the form, which offers only then. A refusal spends nothing; a stale copy is left alone;
    a .env file adds into the Space; Off writes by agent; with no value, nothing."""
    from datetime import UTC, datetime

    from daimon.core import credential_submit
    from daimon.core.env_file import EnvEntry

    async def spend(_s: object, *, row: Any, **_k: object) -> Any:
        return row

    monkeypatch.setattr(credential_submit, "consume_form_unless_pinned", spend)
    core, ops = named_space_id(named.tenant, "core"), named_space_id(named.tenant, "ops")

    ask = credential_submit.FormAsk
    room = _form(named, room=CORE_ROOM)
    assert await credential_submit.form_ask(named.sessions, room) == ask((), "People in core")
    assert (await _submit(named, room)).state == "applied"
    assert await _rows(named, "SERVICE_API_KEY") == [(core, core)]
    again = await _submit(named, _form(named, room=CORE_ROOM))
    assert again.kind == "forbidden" and again.what.startswith("SERVICE_API_KEY is already saved")
    assert again.step == "To change it, ask helper to replace it.", "a way that exists in chat"
    async with named.sessions() as s:
        [listed] = await key_saves.listed(s, await _here(named, _call(named, room=CORE_ROOM)))
    old = _form(named, room=CORE_ROOM, replaces_updated_at=listed.updated_at)
    assert (await _submit(named, old, "new")).state == "applied", "over the copy it was asked for"
    assert (await _submit(named, old, "newer")).state == "superseded", "a newer copy is left"

    ben = await _submit(named, _form(named, room=CORE_ROOM, ben=True, target="BEN_API_KEY"))
    assert ben.what == "Only people in core can change keys here."

    async def no() -> bool:
        return False

    async def yes() -> bool:
        return True

    ben_form = _form(named, room=CORE_ROOM, ben=True, target="BEN_API_KEY")
    with pytest.raises(key_saves.KeySaveRefused, match="Only people in core"):
        await credential_submit.form_ask(named.sessions, ben_form, admin=no)
    assert await credential_submit.form_ask(named.sessions, ben_form, admin=yes) == ask(
        (), "People in core"
    ), "an admin who is no member still saves in the room's Space"
    assert await _rows(named, "BEN_API_KEY") == [], "a refusal spends nothing"
    admin = _form(named, room=CORE_ROOM, ben=True, target="BEN_API_KEY")
    assert (await _submit(named, admin, admin=True)).state == "applied"

    dm = _form(named, room=None, target="DM_API_KEY")
    assert await credential_submit.form_ask(named.sessions, dm) == ask((), "People in core")
    assert (await _submit(named, dm)).state == "applied"
    assert await _rows(named, "DM_API_KEY") == [(core, core)]
    await _ana_in_both(named)
    both = _form(named, room=None, target="OPS_API_KEY")
    asked = await credential_submit.form_ask(named.sessions, both)
    assert [c.label for c in asked.choices] == ["People in core", "People in ops"]
    assert asked.audience == YOU_CHOOSE
    assert (await _submit(named, both)).kind == "choose"
    assert (await _submit(named, both, chosen=ops)).state == "applied"
    assert await _rows(named, "OPS_API_KEY") == [(ops, ops)]

    file = _form(named, room=None, kind="env_file", target=".env")
    entries = (EnvEntry(name="FILE_API_KEY", value="f", line=1),)
    imported = await credential_submit.apply_env_file_submit(
        named.sessions,
        row=file,
        agent=SimpleNamespace(),  # pyright: ignore[reportArgumentType]
        platform="discord",
        entries=entries,
        now=datetime.now(UTC),
        keys=credential_submit.form_keys(named.sessions, file, admin=False, chosen=ops),
    )
    assert imported[1] == () and await _rows(named, "FILE_API_KEY") == [(ops, ops)]

    def mode(value: str) -> Any:
        async def key_mode(_switch: object) -> str:
            return value

        return key_mode

    monkeypatch.setattr(space_reads, "key_mode", mode("none"))
    unread = _form(named, room=CORE_ROOM, target="UNREAD_API_KEY")
    with pytest.raises(key_saves.SwitchUnread):
        await credential_submit.form_ask(named.sessions, unread)
    assert (await _submit(named, unread)).kind == "unread"
    monkeypatch.setattr(space_reads, "key_mode", mode("by agent"))
    off = _form(named, room=None, target="OFF_API_KEY")
    assert await credential_submit.form_ask(named.sessions, off) == ask()
    assert (await _submit(named, off, chosen=ops)).state == "applied"
    [(_, agent)] = await _rows(named, "OFF_API_KEY")
    assert agent == off.agent_id, "Off: by agent, whatever Space is sent"


async def test_a_key_form_saves_on_the_policy_the_members_and_the_copy_it_was_asked_for(
    named: _Named, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A key form's Space is decided before it is saved: a policy change or a role removed
    in between refuses it, under the policy lock, before the form is spent. Asked of two
    Spaces, it replaces exactly the version of the one copy it was asked for (the
    replacement check runs only then), adds where there was none, and leaves any other
    copy; with copies in both, no form is posted."""
    from datetime import UTC, datetime, timedelta

    from daimon.core import credential_submit
    from daimon.core.stores.access_policy import record_policy_revision

    spent: list[str] = []

    async def spend(_s: object, *, row: Any, **_k: object) -> Any:
        spent.append(row.token)
        return row

    monkeypatch.setattr(credential_submit, "consume_form_unless_pinned", spend)
    core, ops = named_space_id(named.tenant, "core"), named_space_id(named.tenant, "ops")
    gated: list[str] = []

    async def gate() -> bool:
        gated.append("asked")
        return False

    async def plan(row: Any, chosen: uuid.UUID | None = None) -> Any:
        keys = credential_submit.form_keys(named.sessions, row, admin=False, chosen=chosen)
        return await credential_submit.prepare_env_submit(
            named.sessions, row=row, replacement_refused=gate, keys=keys
        )

    async def apply(row: Any, planned: Any, value: str = "v") -> Any:
        return await credential_submit.apply_env_submit(
            named.sessions,
            row=row,
            agent=SimpleNamespace(),  # pyright: ignore[reportArgumentType]
            platform=None,
            value=value,
            plan=planned,
            now=datetime.now(UTC),
        )

    late = _form(named, room=CORE_ROOM, target="LATE_API_KEY")
    planned = await plan(late)
    async with named.sessions.begin() as s:
        await record_policy_revision(s, tenant_id=named.tenant)
    with pytest.raises(key_saves.KeySaveRefused) as moved:
        await apply(late, planned)
    assert moved.value.kind == "stale" and moved.value.what.startswith("Who can use keys here")
    assert spent == [] and await _rows(named, "LATE_API_KEY") == [], "nothing spent or saved"

    first = _form(named, room=CORE_ROOM, target="TWO_API_KEY")
    assert (await apply(first, await plan(first))).state == "applied"
    await _ana_in_both(named)

    # A role removed after the form was decided: the locked check decides again on the
    # stored member facts and refuses, nothing spent.
    left = _form(named, room=None, target="LEFT_API_KEY")
    planned = await plan(left, ops)
    async with named.sessions.begin() as s:
        only_core = Member(test_space_reads.ANA_D, (GUILD, STAFF, CORE_ROLE))
        await raw_facts.put_members(s, tenant_id=named.tenant, members=(only_core,))
    with pytest.raises(key_saves.KeySaveRefused) as gone:
        await apply(left, planned)
    assert gone.value.kind == "stale" and gone.value.what.startswith("Who can use keys here")
    assert left.token not in spent and await _rows(named, "LEFT_API_KEY") == [], "nothing spent"
    await _ana_in_both(named)

    here = await _here(named, _call(named, room=None))
    assert await key_saves.asked_version(named.sessions, here, "NONE_API_KEY") is None
    version = await key_saves.asked_version(named.sessions, here, "TWO_API_KEY")
    assert version is not None

    # Exactly the version asked for: a copy at another time is not it, whatever the clock.
    later = version + timedelta(microseconds=1)
    off = _form(named, room=None, target="TWO_API_KEY", replaces_updated_at=later)
    assert (await apply(off, await plan(off, core))).state == "superseded"
    over = _form(named, room=None, target="TWO_API_KEY", replaces_updated_at=version)
    planned = await plan(over, core)
    assert gated == ["asked"], "replacing core's copy is checked"
    assert (await apply(over, planned, "new")).state == "applied"
    assert credential_submit.form_audience(planned.keys) == "People in core"
    added = _form(named, room=None, target="TWO_API_KEY", replaces_updated_at=version)
    planned = await plan(added, ops)
    assert gated == ["asked"], "adding to ops replaces nothing"
    assert (await apply(added, planned)).state == "applied"
    assert sorted(await _rows(named, "TWO_API_KEY")) == sorted([(core, core), (ops, ops)])
    stale = _form(named, room=None, target="TWO_API_KEY", replaces_updated_at=version)
    assert (await apply(stale, await plan(stale, core))).state == "superseded", (
        "core's copy changed after the form was asked for"
    )
    with pytest.raises(key_saves.KeySaveRefused, match="in a room of the Space that holds it"):
        await key_saves.asked_version(named.sessions, here, "TWO_API_KEY")
