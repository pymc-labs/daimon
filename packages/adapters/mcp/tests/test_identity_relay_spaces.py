"""Every path that signs a `room` claim takes it from one rule at On, and none other.

Where the workspace's `spaces` switch is On, the claim is the Spaces answer for the call's
verified place (`daimon.core.signed_room.spaces_room`, filled by
`daimon.core.space_access.SIGNED_ROOM`). Off and Report only, every path signs what it
signed before. The paths are found from the relay's code (`SIGNERS`), and each is driven
here with a credential minted before the switch went On, as a session already running.
The rule itself is tested in `packages/core/tests/test_signed_room.py`.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import datetime as dt
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, cast

import pytest
from daimon.core import space_access
from daimon.core.call_place import CallPlace
from daimon.core.channel_visibility import (
    DISCORD_MANAGE_THREADS,
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
)
from daimon.core.config import SignedIdentityServer
from daimon.core.features import snapshot
from daimon.core.lead_intake_execution import lane_grant
from daimon.core.mcp_identity import RelayBinding, generate_signing_key, routine_destination_key
from daimon.core.signed_room import SignedRoom
from daimon.core.stores.audience_facts import publish_facts
from daimon.core.stores.discord_raw_facts import (
    MEMBER,
    Channel,
    Member,
    Overwrite,
    RawFacts,
    replace_raw_facts,
)
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import get_routine
from daimon.core.turn_hold import TurnHold
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_identity_relay import (
    OWNER,
    SERVER,
    _call,
    _chat_session,
    _dm_fire,
    _identity,
    _owner,
    _person,
    _post,
    _relay,
    _token,
    _tool_call,
    _Upstream,
)
from .test_identity_relay_room import (
    DM_SERVER,
    NARROW,
    ROUTINE_SERVER,
    TEAM,
    _facts,
    _routine_token,
)
from .test_identity_relay_room import _routine as _new_routine
from .test_identity_relay_wake import (
    DM_WAKE_SERVER,
    WAKE_SERVER,
    _continuation,
    _dm_report,
    _report_world,
)
from .test_identity_relay_workflow import DM_SERVER as STEP_SERVER
from .test_identity_relay_workflow import _person as _step_person
from .test_identity_relay_workflow import _running

ROOT = Path(__file__).parents[4]
RELAY = ROOT / "packages/adapters/mcp/daimon/adapters/mcp/identity_relay.py"
#: Claims that differ on every token.
_PER_TOKEN = {"iat", "exp", "jti"}
#: What the stand-in Spaces answer signs: no path signs it below On in these worlds.
ANSWER: SignedRoom = "contained"

#: Each call in the relay that makes a `room` claim, by enclosing function and callee, and
#: the paths of `CASES` that take it. A new call fails here until it is listed and driven.
_HANDLER = "build_identity_relay_route.handler"
SIGNERS: dict[tuple[str, str], tuple[str, ...]] = {
    (_HANDLER, "turn_room"): ("turn", "held turn"),
    (_HANDLER, "routine_room"): ("routine", "agent step"),
    (_HANDLER, "dm_room"): ("DM routine", "private agent step", "watch report to a DM"),
    (_HANDLER, "_thread_wake"): ("continuation",),
    ("_thread_wake", "routine_room"): ("continuation",),
}
#: How many calls each listed (function, callee) has.
SIGNER_CALLS: dict[tuple[str, str], int] = {
    (_HANDLER, "turn_room"): 1,
    (_HANDLER, "routine_room"): 2,
    (_HANDLER, "dm_room"): 3,
    (_HANDLER, "_thread_wake"): 1,
    ("_thread_wake", "routine_room"): 1,
}
#: Every product call of `caller_claims` that is not the relay's signing above, and why it
#: signs no room.
NO_ROOM: dict[tuple[str, str], str] = {
    (
        "packages/adapters/mcp/daimon/adapters/mcp/tools/skill_uploads.py",
        "_load_mcp_skill.relay_token",
    ): (
        "a skill file fetched from a signed server names its turn's place and person, never "
        "a room, so a server reading it opens nothing by room"
    ),
}
#: The relay's own paths that sign no room, and why (`caller_claims` refuses a room there).
SIGNS_NO_ROOM: dict[str, str] = {
    "agent chat": "names its person and `chat: agent`, never a place",
    "watch poll": "a poll's credential has no turn record and no routine, so no place",
}


# ---- The paths, found from the code --------------------------------------------------------


def _calls(path: Path, names: frozenset[str]) -> Iterator[tuple[str, str, ast.Call]]:
    def walk(node: ast.AST, where: list[str]) -> Iterator[tuple[str, str, ast.Call]]:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef):
                yield from walk(child, [*where, child.name])
                continue
            if isinstance(child, ast.Call):
                func = child.func
                name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
                if name in names:
                    yield ".".join(where), name, child
            yield from walk(child, where)

    yield from walk(ast.parse(path.read_text()), [])


def test_every_room_claim_in_the_relay_comes_from_one_rule_with_its_verified_place() -> None:
    """Each call that makes a room is listed, passes the request's switch and the place
    it verified (or the signed hold it builds one from), and nothing else sets `room`."""
    found = Counter(
        (where, name)
        for where, name, _ in _calls(
            RELAY, frozenset({"turn_room", "routine_room", "dm_room", "_thread_wake"})
        )
    )
    assert dict(found) == SIGNER_CALLS, "list each new room call in SIGNERS and drive it"
    assert set(SIGNERS) == set(SIGNER_CALLS)
    assert {p for paths in SIGNERS.values() for p in paths} == set(CASES)
    for where, name, call in _calls(
        RELAY, frozenset({"turn_room", "routine_room", "dm_room", "_thread_wake"})
    ):
        keywords = {k.arg for k in call.keywords}
        assert "switch" in keywords, f"{where} calls {name} without the request's switch"
        needs = {"turn_room": {"held"}, "routine_room": {"at"}, "_thread_wake": {"held"}}
        assert needs.get(name, set()) <= keywords, f"{where}: {name} without its place"
        if name == "dm_room":
            assert len(call.args) == 2, f"{where}: dm_room without its place"

    def sets_room(target: ast.expr) -> bool:
        if isinstance(target, ast.Tuple):
            return any(sets_room(t) for t in target.elts)
        return isinstance(target, ast.Name) and target.id == "room"

    for node in ast.walk(ast.parse(RELAY.read_text())):
        if isinstance(node, ast.Assign) and any(sets_room(t) for t in node.targets):
            values = node.value.elts if isinstance(node.value, ast.Tuple) else [node.value]
            assert not any(isinstance(v, ast.Constant) and v.value is not None for v in values), (
                f"line {node.lineno}: a room written as a literal, not from the rule"
            )


def test_every_other_claim_maker_is_listed_and_signs_no_room() -> None:
    sites: dict[tuple[str, str], ast.Call] = {}
    for path in (ROOT / "packages").glob("*/**/daimon/**/*.py"):
        if "caller_claims" not in path.read_text() or path.name == "mcp_identity.py":
            continue
        for where, _, call in _calls(path, frozenset({"caller_claims"})):
            sites[(str(path.relative_to(ROOT)), where)] = call
    relay = (str(RELAY.relative_to(ROOT)), _HANDLER)
    assert set(sites) == {relay, *NO_ROOM}, "list each new signer here, with its reason"
    for site in NO_ROOM:
        assert "room" not in {k.arg for k in sites[site].keywords}, site
    assert "room" in {k.arg for k in sites[relay].keywords}


# ---- Each path, driven -----------------------------------------------------------------------


@dataclass(frozen=True)
class _Case:
    sessions: async_sessionmaker[AsyncSession]
    tenant: uuid.UUID
    token: str
    server: SignedIdentityServer
    #: The place the rule must be asked about: (entry, kind, room, thread, asker, held).
    place: tuple[str, str | None, str | None, str | None, str | None, str | None]
    body: str | None = None


type _Make = Callable[[async_sessionmaker[AsyncSession], AsyncSession, pytest.MonkeyPatch], Awaitable[_Case]]  # fmt: skip


async def _turn(sm: async_sessionmaker[AsyncSession], *_unused: object) -> _Case:
    person = await _person(sm)
    await _facts(sm, person, {"chan-1": TEAM})
    token, _ = await _chat_session(sm, person, "chan-1")
    return _Case(
        sm, person.tenant_id, token, SERVER, ("turn", "channel", "chan-1", None, "user-1", None)
    )


async def _held_turn(sm: async_sessionmaker[AsyncSession], *_unused: object) -> _Case:
    """A turn whose credential is held to another room: the hold Daimon signed goes in."""
    person = await _person(sm)
    await _facts(sm, person, {"chan-1": TEAM})
    _, mapping = await _chat_session(sm, person, "chan-1")
    hold = TurnHold("discord", "chan-7", client=False)
    token = await _token(sm, person, RelayBinding("Agent A", mapping), hold)
    return _Case(
        sm, person.tenant_id, token, SERVER, ("turn", "channel", "chan-1", None, "user-1", "chan-7")
    )


async def _routine(sm: async_sessionmaker[AsyncSession], *_unused: object) -> _Case:
    person = await _person(sm)
    await _facts(sm, person, {"chan-1": TEAM})
    routine_id = await _new_routine(sm, person, destination_kind="channel", destination_id="chan-1")
    async with sm() as db:
        row = await get_routine(db, routine_id, tenant_id=person.tenant_id)
    assert row is not None
    token = await _routine_token(
        sm, person, routine_id, owner="user-1", destination=routine_destination_key(row)
    )
    return _Case(
        sm, person.tenant_id, token, ROUTINE_SERVER,
        ("routine", "channel", "chan-1", None, "user-1", None),
    )  # fmt: skip


async def _dm_routine(sm: async_sessionmaker[AsyncSession], *_unused: object) -> _Case:
    person = await _owner(sm)
    _, token, _ = await _dm_fire(sm, person)
    return _Case(sm, person.tenant_id, token, DM_SERVER, ("routine", "dm", None, None, OWNER, None))


async def _step(_: object, db_session: AsyncSession, __: object, *, private: bool = False) -> _Case:
    world, run_id, lane = await _running(
        db_session, {"memory": "personal"} if private else {"at": "home"}
    )
    sm, person = world.sm, _step_person(world)
    await _facts(sm, person, {"555": TEAM})
    binding = RelayBinding(
        "helper", workflow_run_id=run_id, execution=lane_grant(run_id, lane), owner=OWNER,
        dm_channel="777" if private else None,
    )  # fmt: skip
    place = ("run", "dm", None, None, OWNER, None) if private else (
        "routine", "channel", "555", None, OWNER, None
    )  # fmt: skip
    body = _tool_call(requester_platform_user_id="666", requester_kind="person")
    return _Case(sm, world.tenant_id, await _token(sm, person, binding), STEP_SERVER, place, body)


async def _private_step(_: object, db_session: AsyncSession, __: object) -> _Case:
    return await _step(_, db_session, __, private=True)


async def _continuation_wake(sm: async_sessionmaker[AsyncSession], *_unused: object) -> _Case:
    person = await _person(sm)
    await _facts(sm, person, {"chan-1": TEAM, "thr-1": NARROW})
    token = await _continuation(sm, person, reason="timer")
    return _Case(
        sm, person.tenant_id, token, WAKE_SERVER,
        ("turn", "channel", "chan-1", "thr-1", "user-1", None),
    )  # fmt: skip


async def _watch_report(
    sm: async_sessionmaker[AsyncSession], _: object, monkeypatch: pytest.MonkeyPatch
) -> _Case:
    person = await _person(sm)
    token = await _dm_report(sm, person)
    _report_world(monkeypatch, delivery="dm", session="sess_g-dm")
    return _Case(
        sm, person.tenant_id, token, DM_WAKE_SERVER, ("run", "dm", None, None, "user-1", None)
    )


CASES: dict[str, _Make] = {
    "turn": _turn,
    "held turn": _held_turn,
    "routine": _routine,
    "DM routine": _dm_routine,
    "agent step": cast("_Make", _step),
    "private agent step": _private_step,
    "continuation": _continuation_wake,
    "watch report to a DM": _watch_report,
}


class _Answer:
    """A stand-in Spaces answer: records each place it is asked about."""

    def __init__(self) -> None:
        self.asked: list[CallPlace] = []

    async def room_at(self, _: object, place: CallPlace, *, now: object) -> SignedRoom:
        self.asked.append(place)
        return ANSWER


async def _claims(case: _Case) -> dict[str, object]:
    snapshot.CACHE.clear()
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(case.sessions, upstream, key, case.server) as client:
        await (
            _call(client, case.token) if case.body is None else _post(client, case.token, case.body)
        )
    (sent,) = upstream.requests
    return {k: v for k, v in _identity(sent, key).items() if k not in _PER_TOKEN}


async def _switch(case: _Case, value: str) -> None:
    async with case.sessions() as s, s.begin():
        await set_feature_value(
            s, tenant_id=case.tenant, target=FeatureTarget("workspace"), key="spaces",
            value=value, set_by=None, surface="cli",
        )  # fmt: skip


@pytest.mark.parametrize("path", list(CASES))
async def test_each_path_signs_today_s_room_below_on_and_the_rule_s_answer_at_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    path: str,
) -> None:
    """One credential, minted while the switch is Off, as a session already running: Off
    and Report only sign byte for byte what they signed with no Spaces answer at all; at On
    the claim is the answer for the place the relay verified, and the rule is asked once
    per place (a continuation's turn and its thread are one place)."""
    case = await CASES[path](db_session_factory, db_session, monkeypatch)
    monkeypatch.setattr(space_access, "SIGNED_ROOM", None)
    today = await _claims(case)
    assert today["room"] != ANSWER, "the world signs another room today"
    answer = _Answer()
    monkeypatch.setattr(space_access, "SIGNED_ROOM", answer)
    assert await _claims(case) == today, "Off"
    await _switch(case, "shadow")
    assert await _claims(case) == today, "Report only"
    assert answer.asked == [], "below On the rule is never asked"
    await _switch(case, "on")
    on = await _claims(case)
    assert on["room"] == ANSWER and on["channel"] == today["channel"], on
    entry, kind, room, thread, asker, held = case.place
    expected = CallPlace(
        case.tenant, cast("Any", entry), "discord", kind, None, asker, room, thread, held=held
    )
    assert {replace(p, person=None, public_thread=False, reach=False, attended=False,
                    routine_id=None) for p in answer.asked} == {expected}  # fmt: skip


@pytest.mark.parametrize("path", list(CASES))
async def test_off_adds_only_the_switch_read_and_reads_no_place(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    path: str,
) -> None:
    """At Off the answer is set but never asked: on every path, one signed call adds the
    request's one switch read (`space_reads.Switch.read`, 2 statements with no cached
    features) and nothing of the place decision."""
    case = await CASES[path](db_session_factory, db_session, monkeypatch)
    answer = space_access.SIGNED_ROOM
    statements: list[str] = []

    def count(*args: Any) -> None:
        statements.append(str(args[2]))

    connection = cast("Any", db_session.bind).sync_connection
    event.listen(connection, "before_cursor_execute", count)
    try:
        monkeypatch.setattr(space_access, "SIGNED_ROOM", None)
        await _claims(case)
        today = list(statements)
        statements.clear()
        monkeypatch.setattr(space_access, "SIGNED_ROOM", answer)
        await _claims(case)
    finally:
        event.remove(connection, "before_cursor_execute", count)
    assert today, "the call's statements are counted"
    added = Counter(statements) - Counter(today)
    assert sum(added.values()) == 2, added
    assert all("feature" in s for s in added), added
    for read in ("access_polic", "discord_raw", "space"):
        assert not any(read in s for s in added), read


@pytest.mark.parametrize("path", list(CASES))
async def test_a_switch_that_cannot_be_read_signs_contained_on_every_path(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    path: str,
) -> None:
    """A failed switch read is not Off: a credential minted earlier signs `contained`, never
    today's wider claim, and the call itself goes through."""
    case = await CASES[path](db_session_factory, db_session, monkeypatch)
    real = snapshot.resolve_features

    async def resolve(*args: Any, **kwargs: Any) -> Any:
        if kwargs.get("keys") == ("spaces",):
            raise OSError("the database is away")
        return await real(*args, **kwargs)

    monkeypatch.setattr(snapshot, "resolve_features", resolve)
    claims = await _claims(case)
    assert claims["room"] == "contained", claims
    if path in SIGNERS[(_HANDLER, "dm_room")]:
        # A DM run names its owner as `sub` only with `room: dm`; signed `contained`, a
        # routine or a step names them as `owner` and a watch report names nobody.
        assert "sub" not in claims, claims
        assert ("owner" in claims) == (path != "watch report to a DM"), claims


# ---- The real decision, over real facts ------------------------------------------------------

_VR = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY


async def _raw_facts(
    case: _Case, *, lost: bool, parent: str, kind: int = 11, manages: bool = False
) -> None:
    """The server's facts, fresh, in a workspace that names no Space: everyone views every
    room, `user-1` loses `chan-1` when `lost` and manages its threads when `manages`, and
    `thr-1` is a thread of `parent` of Discord channel type `kind` (11 public, 12 private)."""
    grant = DISCORD_MANAGE_THREADS if manages else 0
    own = (Overwrite(MEMBER, "user-1", grant, _VR if lost else 0),) if lost or manages else ()
    facts = RawFacts(
        "guild-1",
        "owner-0",
        {"guild-1": _VR},
        (
            Channel("chan-1", 0, None, "one", own),
            Channel("chan-2", 0, None, "two"),
            Channel("thr-1", kind, parent),
        ),
        (Member("user-1", ("guild-1",)), Member("user-2", ("guild-1",))),
    )
    now = dt.datetime.now(dt.UTC)
    async with case.sessions() as s, s.begin():
        generation = await publish_facts(
            s, tenant_id=case.tenant, rooms={}, now=now, fresh_until=now + dt.timedelta(hours=1)
        )
        await replace_raw_facts(
            s, tenant_id=case.tenant, facts=facts, generation=generation, now=now
        )


async def _held_dm(sm: async_sessionmaker[AsyncSession], *_unused: object) -> _Case:
    """A DM turn whose credential is held to `chan-1`: decided as from inside that room."""
    person = await _person(sm)
    _, mapping = await _chat_session(sm, person, "dm:user-1")
    hold = TurnHold("discord", "chan-1", client=False)
    token = await _token(sm, person, RelayBinding("Agent A", mapping), hold)
    return _Case(
        sm, person.tenant_id, token, SERVER, ("turn", "dm", None, None, "user-1", "chan-1")
    )


async def _thread_turn(sm: async_sessionmaker[AsyncSession], *_unused: object) -> _Case:
    person = await _person(sm)
    token, _ = await _chat_session(sm, person, "thr-1")
    return _Case(
        sm, person.tenant_id, token, SERVER, ("turn", "channel", "chan-1", "thr-1", "user-1", None)
    )


#: Signer kinds where the person's view of the room or the thread's parent decides, with
#: the claim for (the person views the room, the person lost it, the thread is recorded
#: under another parent).
REAL: dict[str, tuple[_Make, str, str, str]] = {
    "turn": (_turn, "team", "contained", "team"),
    "turn in a thread": (_thread_turn, "team", "contained", "contained"),
    "held turn": (_held_dm, "team", "contained", "team"),
    "continuation": (_continuation_wake, "team", "contained", "contained"),
    "routine": (_routine, "team", "contained", "team"),
    "turn in a private thread": (_thread_turn, "contained", "contained", "contained"),
    "turn in a private thread by one who manages its threads": (
        _thread_turn,
        "narrow",
        "contained",
        "contained",
    ),
}
#: The thread's Discord channel type and whether the person manages the room's threads, for
#: the paths that are not about a public thread. Viewing a private thread's parent is not
#: viewing the thread, and the facts do not say who was added to it.
THREAD_OF: dict[str, tuple[int, bool]] = {
    "turn in a private thread": (12, False),
    "turn in a private thread by one who manages its threads": (12, True),
}


@pytest.mark.parametrize("path", list(REAL))
@pytest.mark.parametrize("world", ["views", "lost", "moved"])
async def test_the_real_decision_rechecks_the_person_s_view_and_the_thread_s_parent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    path: str,
    world: str,
) -> None:
    """At On, over the server's own facts: a person who keeps every role but can no longer
    view the room, and a thread the facts record under another parent, sign `contained`."""
    make, views, lost, moved = REAL[path]
    case = await make(db_session_factory, db_session, monkeypatch)
    kind, manages = THREAD_OF.get(path, (11, False))
    await _raw_facts(
        case,
        lost=world == "lost",
        parent="chan-2" if world == "moved" else "chan-1",
        kind=kind,
        manages=manages,
    )
    await _switch(case, "on")
    expected = {"views": views, "lost": lost, "moved": moved}[world]
    assert (await _claims(case))["room"] == expected
