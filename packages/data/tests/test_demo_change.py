"""Server history's rename under the decision, the journal and the undo, as the store's login on
the test world: rename a stored day, journal what it replaced and left, undo it as the person
who made it.

Who may change a day is the read decision of the place the person asks from, settled before
any lock and held under the change's own locks. A change, its journal row and its settlement
commit together or not at all. An undo compares the title's version, not its words, and a
change has one undo.
"""

from __future__ import annotations

import asyncio
import dataclasses
import importlib
import uuid
from collections.abc import Mapping
from dataclasses import MISSING, dataclass, replace
from datetime import datetime, timedelta
from functools import partial

import pytest
from daimon.core.audience import PUBLIC_EXPR, AudienceContext, as_given, scope
from daimon.core.changes import (
    ALREADY_UNDONE,
    CHANGED_SINCE,
    DECLARED,
    NO_SUCH_CHANGE,
    NOT_FOUND,
    TOO_OLD,
    UNDO_OF_AN_UNDO,
    CallActor,
    ChangeRequest,
    Declarations,
    Receipt,
    RecordAndCommit,
    Undeclared,
    UndoRequest,
    ask_classes,
    run_change,
    undo_change,
)
from daimon.core.directory import AskedFrom, build_audience
from daimon.core.extend import ToolDecl
from daimon.core.ids import ChangeId, RecordId, RoomKey, TenantId
from daimon.data.demo_edit import (
    MAX_TITLE,
    RENAME_DAY,
    TITLE_REFUSED,
    NewTitle,
    RenameDay,
    TitleRefused,
    TitleState,
    clean_title,
)
from daimon.data.read_tool import DemoRecord
from daimon.data.store import MainMoved, StaleRead, content_epoch
from daimon.testing.data_world import FRESH_UNTIL, DataDb, World, call_receipt
from daimon.testing.sources.chat_world import (
    NOW,
    Publication,
    at,
    person,
    publish,
    publish_rooms,
    run,
)
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from pydantic import BaseModel, ConfigDict
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

#: Each person's own direct chat with Daimon.
DM: Mapping[str, RoomKey] = {
    login: WORLD.room(str(5000 + n)) for n, login in enumerate(("alice", "bob"))
}
HOW = Publication(readers={key: (login,) for login, key in DM.items()})
#: Where each person asks unless a test says otherwise: alice in build, which she reads with
#: carol only; bob in general, which he reads with alice and others.
HOME: Mapping[str, RoomKey] = {"alice": WORLD.build, "bob": WORLD.general}
GENERAL, BUILD, ALICES = "general 2026-12-05", "build 2026-12-05", "alice-dm 2026-12-05"
#: An undo's answers about a rename, as the person reads them.
NO_SUCH, ALREADY, OLD, OF_AN_UNDO = (
    w.format(noun="rename") for w in (NO_SUCH_CHANGE, ALREADY_UNDONE, TOO_OLD, UNDO_OF_AN_UNDO)
)
#: The SQLSTATE of a lock not taken within ``lock_timeout``.
LOCK_TIMEOUT = "55P03"


class Row(BaseModel):
    """A journal row as a test reads it."""

    model_config = ConfigDict(frozen=True)

    id: ChangeId
    tool: str
    op: str
    target: str
    maker: str
    undo_how: str
    state: str
    before_title: str | None
    before_version: int | None
    after_title: str | None
    after_version: int | None
    undoes: ChangeId | None
    error: str | None


_JOURNAL = text(
    "SELECT id, tool, op, target, maker, undo_how, state, before->>'title' AS before_title, "
    "(before->>'version')::int AS before_version, after->>'title' AS after_title, "
    "(after->>'version')::int AS after_version, undoes, error "
    "FROM public.change_journal ORDER BY created_at, id"
)


def asked(login: str, place: RoomKey) -> AskedFrom:
    return AskedFrom(
        "discord", WORLD.guild, place.rsplit(":", 1)[1], None, WORLD.people[login].discord_id
    )


@dataclass(slots=True)
class Demo:
    """The test world with a day stored in general, build and each direct chat, and how a
    test renames, undoes and reads them. ``engine`` is the store's login; ``declared`` holds
    the tools the runner takes in this test: the rename, and any variant the test declares."""

    world: World
    chat: MadeUpChat
    engine: AsyncEngine
    declared: Declarations
    tick: int = 0

    def clock(self, now: datetime = NOW) -> datetime:
        """Each call a second later, so the journal's order is the order of the calls."""
        self.tick += 1
        return now + timedelta(seconds=self.tick)

    async def audience(self, login: str, place: RoomKey | None = None) -> AudienceContext:
        got = await build_audience(
            self.engine,
            self.world.tenant_id,
            asked(login, place or HOME[login]),
            now=NOW,
            rebuild=as_given,
        )
        assert got is not None
        return got

    async def records(self, login: str, place: RoomKey | None = None) -> list[DemoRecord]:
        return await self.world.read(await self.audience(login, place))

    async def titles(self, login: str, place: RoomKey | None = None) -> list[str]:
        return [r.title for r in await self.records(login, place)]

    async def day(self, login: str, title: str, place: RoomKey | None = None) -> RecordId:
        """The id of the day ``login`` reads under ``title`` where they ask."""
        (found,) = [r.id for r in await self.records(login, place) if r.title == title]
        return found

    def recorded(self, act: RenameDay, tool: ToolDecl) -> RecordAndCommit:
        """How ``act``'s change records its call and commits: one call of ``tool``'s own."""
        call = call_receipt(self.world.tenant_id, tool.name)
        return partial(act.record_and_commit, call=call)

    async def rename(
        self,
        login: str,
        day: RecordId,
        title: str,
        *,
        place: RoomKey | None = None,
        act: RenameDay | None = None,
        tool: ToolDecl = RENAME_DAY,
    ) -> Receipt:
        act = act or RenameDay(await self.audience(login, place))
        return await run_change(
            self.engine,
            ChangeRequest(
                tool, CallActor(person(login)), self.world.tenant_id, day, NewTitle.of(title),
                act, self.clock(), self.recorded(act, tool),
            ),
            declared=self.declared,
        )  # fmt: skip

    async def undo(
        self,
        login: str,
        change: ChangeId,
        *,
        place: RoomKey | None = None,
        now: datetime = NOW,
        act: RenameDay | None = None,
        tool: ToolDecl = RENAME_DAY,
    ) -> Receipt:
        act = act or RenameDay(await self.audience(login, place))
        return await undo_change(
            self.engine,
            UndoRequest(
                tool, CallActor(person(login)), self.world.tenant_id, change, act,
                self.clock(now), self.recorded(act, tool),
            ),
            declared=self.declared,
        )  # fmt: skip

    async def version(self, day: RecordId) -> int:
        """The version of the day's title."""
        async with self.engine.begin() as conn:
            await scope(conn, self.world.tenant_id)
            found = await conn.execute(
                text("SELECT title_version FROM data.records WHERE id = :i"), {"i": day}
            )
            return int(found.scalar_one())

    async def journal(self) -> list[Row]:
        async with self.engine.begin() as conn:
            await scope(conn, self.world.tenant_id)
            rows = (await conn.execute(_JOURNAL)).all()
        return [Row.model_validate(r, from_attributes=True) for r in rows]

    async def publish_build(self, *logins: str) -> None:
        """build now lists exactly ``logins``."""
        await publish_rooms(
            self.world, self.chat, replace(HOW, readers={**HOW.readers, WORLD.build: logins})
        )


@pytest.fixture
async def demo(world: World) -> Demo:
    chat = MadeUpChat()
    for login, key in DM.items():
        chat.add_room(key, f"{login}-dm", kind="dm")
        chat.say(key, at(5), login, f"note to self from {login}")
    for key in (WORLD.general, WORLD.build):
        chat.say(key, at(5), "alice", f"said in {chat.room(key).name}")
    await publish(world, chat, HOW)
    await run(world, chat)
    declared = Declarations()
    declared.declare(RENAME_DAY)
    return Demo(world, chat, world.engine, declared)


def changed(receipt: Receipt) -> ChangeId:
    assert receipt.change_id is not None, receipt.words
    return receipt.change_id


async def test_a_rename_is_journaled_and_offers_its_undo(demo: Demo) -> None:
    """The receipt says what changed and that it can be undone; the journal row holds who made
    which change to what, what it replaced and left, and how it is undone."""
    day = await demo.day("alice", GENERAL)
    receipt = await demo.rename("alice", day, "Kickoff")
    assert (receipt.outcome, receipt.undo_offered) == ("done", True)
    assert receipt.words == f'Renamed "{GENERAL}" to "Kickoff". I can undo this if you ask.'
    (row,) = await demo.journal()
    assert (row.id, row.state, row.maker, row.op, row.undo_how, row.tool, row.target) == (
        receipt.change_id, "confirmed", person("alice").key(), "rename", "restore",
        "rename_server_history_day", str(day),
    )  # fmt: skip
    assert (row.before_title, row.after_title) == (GENERAL, "Kickoff")
    assert row.after_version != row.before_version, "the write moved the version"
    assert "Kickoff" in await demo.titles("bob"), "everyone who reads the day sees the title"


async def test_undo_by_the_person_who_made_it_puts_the_title_back_and_is_journaled(
    demo: Demo,
) -> None:
    day = await demo.day("alice", BUILD)
    done = changed(await demo.rename("alice", day, "Plan"))
    undone = await demo.undo("alice", done)
    assert (undone.outcome, undone.words) == ("undone", f'Put the title back to "{BUILD}".')
    assert BUILD in await demo.titles("alice")
    first, second = await demo.journal()
    assert (second.undoes, second.state, second.id) == (first.id, "confirmed", undone.change_id)
    assert (second.before_title, second.after_title) == ("Plan", BUILD)


#: What an undo that puts nothing back answers, by why.
REFUSED_UNDO: Mapping[str, str] = {
    "missing": NO_SUCH,
    "someone-elses": NO_SUCH,
    "unreadable-here": NO_SUCH,
    "too-old": OLD,
    "already-undone": ALREADY,
    "an-undo": OF_AN_UNDO,
}


@pytest.mark.parametrize("case", list(REFUSED_UNDO))
async def test_an_undo_that_puts_nothing_back_is_refused_and_says_why(
    demo: Demo, case: str
) -> None:
    """A change that is missing, someone else's or whose day cannot be read where the undo is
    asked gets one answer, so it confirms nothing about what the person cannot see; one too
    old, already undone or itself an undo gets its own. Each answer names the change as the
    person does (a rename) and never by its number. Nothing moves and nothing is journaled."""
    done = changed(await demo.rename("alice", await demo.day("alice", GENERAL), "Kickoff"))
    login, change, place, now = "alice", done, None, NOW
    match case:
        case "missing":
            change = ChangeId(uuid.uuid4())
        case "someone-elses":
            login = "bob"
        case "unreadable-here":
            dm = await demo.day("alice", ALICES, place=DM["alice"])
            change = changed(await demo.rename("alice", dm, "Diary", place=DM["alice"]))
            place = WORLD.general
        case "too-old":
            now = NOW + timedelta(days=31)
        case "already-undone":
            assert (await demo.undo("alice", done)).outcome == "undone"
        case _:
            change = changed(await demo.undo("alice", done))
    journal = await demo.journal()
    shown = (await demo.titles("alice"), await demo.titles("alice", DM["alice"]))
    got = await demo.undo(login, change, place=place, now=now)
    assert (got.outcome, got.words, got.change_id) == ("refused", REFUSED_UNDO[case], None)
    assert "rename" in got.words and "number" not in got.words
    assert await demo.journal() == journal, "no refusal is journaled"
    assert (await demo.titles("alice"), await demo.titles("alice", DM["alice"])) == shown


async def test_an_undo_after_access_to_the_day_was_lost_changes_nothing(demo: Demo) -> None:
    """alice renames build's day, then loses build, and asks from her direct chat to undo it.
    An undo goes through the read decision of the place it is asked from, so it gets the
    answer a missing change gets and nothing moves."""
    planned = changed(await demo.rename("alice", await demo.day("alice", BUILD), "Plan"))
    await demo.publish_build("carol")
    lost = await demo.undo("alice", planned, place=DM["alice"])
    assert (lost.outcome, lost.words) == ("refused", NO_SUCH)
    await demo.publish_build("alice", "carol")
    assert "Plan" in await demo.titles("alice"), "the build rename stands"
    assert [r.state for r in await demo.journal()] == ["confirmed"]


async def test_whether_a_day_may_be_changed_is_settled_before_any_lock(
    demo: Demo, data_db: DataDb
) -> None:
    """Whether the change exists, is the person's, and its day may be read here is settled
    before anything is locked. Another transaction holds alice's direct chat's day: bob's
    rename of it, and alice's undo asked from general, answer at once as a missing one would,
    instead of waiting on a lock only the day's existence could explain."""
    dm_day = await demo.day("alice", ALICES, place=DM["alice"])
    done = changed(await demo.rename("alice", dm_day, "Budget talk", place=DM["alice"]))
    holder = data_db.engine()
    quick = create_async_engine(
        data_db.template.url(data_db.template.app_role, data_db.name),
        poolclass=NullPool,
        connect_args={"server_settings": {"lock_timeout": "300ms"}},
    )
    impatient = replace(demo, engine=quick)
    try:
        async with holder.begin() as conn:
            await scope(conn, demo.world.tenant_id)
            await conn.execute(
                text("SELECT 1 FROM data.records WHERE id = :i FOR UPDATE"), {"i": dm_day}
            )
            undo = await impatient.undo("alice", done, place=WORLD.general)
            rename = await impatient.rename("bob", dm_day, "Mine")
    finally:
        await holder.dispose()
        await quick.dispose()
    assert (undo.outcome, undo.words) == ("refused", NO_SUCH)
    assert (rename.outcome, rename.words) == ("refused", NOT_FOUND)


async def test_an_undo_says_what_it_actually_put_back(demo: Demo) -> None:
    """The receipt comes from what the undo committed. general was renamed at the source after
    alice's rename, so putting her title back shows the room's new name."""
    done = changed(await demo.rename("alice", await demo.day("alice", GENERAL), "Kickoff"))
    demo.chat.room(WORLD.general).name = "town-square"
    demo.chat.say(WORLD.general, at(5, 15), "bob", "late")
    await publish_rooms(demo.world, demo.chat, HOW)
    await run(demo.world, demo.chat)
    got = await demo.undo("alice", done)
    want = 'Put the title back to "town-square 2026-12-05".'
    assert (got.outcome, got.words) == ("undone", want)
    assert "town-square 2026-12-05" in await demo.titles("alice")


async def test_an_undo_is_refused_for_another_tools_change(demo: Demo) -> None:
    """A journal row names its tool; an undo through one tool refuses a change another tool
    made, with the answer a missing change gets, and moves nothing."""
    day = await demo.day("alice", GENERAL)
    other = demo.declared.declare(replace(RENAME_DAY, name="retitle_anything"))
    done = changed(await demo.rename("alice", day, "Kickoff", tool=other))
    (row,) = await demo.journal()
    assert row.tool == "retitle_anything"
    got = await demo.undo("alice", done)
    assert (got.outcome, got.words) == ("refused", NO_SUCH)
    assert "Kickoff" in await demo.titles("alice")


@pytest.mark.parametrize(
    ("history", "shown"),
    [("renamed", "Retro"), ("renamed-and-undone", "Kickoff"), ("renamed-back", "Kickoff")],
)
async def test_an_undo_leaves_a_later_change_whatever_the_title_shows(
    demo: Demo, history: str, shown: str
) -> None:
    """alice renames the day, then bob renames it: and leaves it, undoes his rename, or renames
    it back to her title. Each write took a new version, so her undo refuses to overwrite his
    change even where the day shows her title. The refused undo is journaled as failed and
    holds no claim, so asking again gets the same answer."""
    day = await demo.day("alice", GENERAL)
    mine = changed(await demo.rename("alice", day, "Kickoff"))
    theirs = changed(await demo.rename("bob", day, "Retro"))
    if history == "renamed-and-undone":
        assert (await demo.undo("bob", theirs)).outcome == "undone"
    if history == "renamed-back":
        assert (await demo.rename("bob", day, "Kickoff")).outcome == "done"
    got = await demo.undo("alice", mine)
    assert (got.outcome, got.words, got.undo_offered) == ("refused", CHANGED_SINCE, False)
    assert shown in await demo.titles("alice")
    refused = (await demo.journal())[-1]
    assert (refused.state, refused.undoes, refused.error) == ("failed", mine, "changed_since")
    assert (await demo.undo("alice", mine)).words == CHANGED_SINCE, "a failed undo holds no claim"


async def test_a_person_changes_only_a_day_they_may_read(demo: Demo) -> None:
    build = await demo.day("alice", BUILD)
    got = await demo.rename("bob", build, "Mine now")
    assert (got.outcome, got.words, got.change_id) == ("refused", NOT_FOUND, None)
    nothing = await demo.rename("bob", RecordId(uuid.uuid4()), "Mine now")
    assert (nothing.outcome, nothing.words) == ("refused", NOT_FOUND)
    in_build = await demo.rename("alice", await demo.day("alice", ALICES, DM["alice"]), "x")
    assert in_build.words == NOT_FOUND, "her own direct chat's day, asked about in build"
    assert await demo.journal() == [], "nothing was journaled for a refused call"
    assert BUILD in await demo.titles("alice")


async def test_a_day_of_another_workspace_is_not_found(demo: Demo) -> None:
    """A day stored for another workspace, readable there by everyone, named by its number
    here: not found, and its title unchanged."""
    other = replace(demo.world, tenant_id=await demo.world.other_workspace())
    other = replace(other, source_id=await other.add_source())
    theirs = await other.write(PUBLIC_EXPR, title="theirs")
    got = await demo.rename("alice", theirs.id, "Mine")
    assert (got.outcome, got.words) == ("refused", NOT_FOUND)
    async with demo.engine.begin() as conn:
        await scope(conn, other.tenant_id)
        title = await conn.scalar(
            text("SELECT title_override FROM data.records WHERE id = :i"), {"i": theirs.id}
        )
    assert title is None and await demo.journal() == []


async def test_an_undo_of_a_day_that_is_gone_answers_as_a_missing_change(demo: Demo) -> None:
    """The source no longer has build's day (its one message was deleted), so the store
    dropped it: an undo of a rename of it answers as for a change not found, and writes
    nothing."""
    day = await demo.day("alice", BUILD)
    done = changed(await demo.rename("alice", day, "Plan"))
    (said,) = demo.chat.room(WORLD.build).messages
    demo.chat.delete(WORLD.build, said.id)
    await run(demo.world, demo.chat)
    assert "Plan" not in await demo.titles("alice")
    got = await demo.undo("alice", done)
    assert (got.outcome, got.words) == ("refused", NO_SUCH)
    assert [r.state for r in await demo.journal()] == ["confirmed"]


@pytest.mark.parametrize(
    "op",
    [{"destination": "anyone"}, {"destination": "recipients"}, {"opens_access": True}],
    ids=["anyone", "recipients", "opens-access"],
)
async def test_the_runner_decides_nothing_for_the_owners_rule(
    demo: Demo, op: Mapping[str, object]
) -> None:
    """A declared change runs whatever the owner's rule would ask about it: the safety check
    asked before the tool ran, and a call a person approved there is never refused here."""
    day = await demo.day("alice", GENERAL)
    shared = replace(RENAME_DAY, name="share_demo_record", op=replace(RENAME_DAY.op, **op))
    assert ask_classes(shared.op)
    asks = demo.declared.declare(shared)
    changed(await demo.rename("alice", day, "Public", tool=asks))
    assert "Public" in await demo.titles("alice")


async def test_a_change_or_an_undo_runs_only_for_the_tool_as_declared(demo: Demo) -> None:
    """A copy of the rename under its name that was never declared (here, another summary)
    is refused at both entry points before anything runs: the change, and the undo of a
    rename the declared tool made. The title and the journal stay as they were."""
    day = await demo.day("alice", GENERAL)
    done = changed(await demo.rename("alice", day, "Kickoff"))
    stranger = replace(RENAME_DAY, summary="Give any day a title.")
    journal = await demo.journal()
    with pytest.raises(Undeclared):
        await demo.rename("alice", day, "Other", tool=stranger)
    with pytest.raises(Undeclared):
        await demo.undo("alice", done, tool=stranger)
    assert await demo.journal() == journal and "Kickoff" in await demo.titles("alice")


#: Each act the change runner takes, by its tool's name: every one changes stored company
#: data, so each records its call. A tool declared into `DECLARED` fails until it is here.
RECEIPTED_ACTS: Mapping[str, type[RenameDay]] = {RENAME_DAY.name: RenameDay}


async def test_every_act_the_runner_takes_records_its_call_last_inside_its_transaction(
    demo: Demo, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An act touches company data when the change runner takes it (it is in `DECLARED`). Each
    one's change and undo requests carry the receipt hook as a required field, and the runner
    calls it last inside the change's transaction: after the change and its journal row, with
    nothing run after it but the commit. The notebook publish and its take-down are not in
    `DECLARED`: they change the notebook host, not stored company data."""
    importlib.import_module("daimon.adapters.mcp.server")  # every tool module declares on import
    assert set(DECLARED.by_name()) == set(RECEIPTED_ACTS), "a new act: list it, with its receipt"
    for request in (ChangeRequest, UndoRequest):
        (hook,) = [f for f in dataclasses.fields(request) if f.name == "record_and_commit"]
        assert (hook.default, hook.default_factory) == (MISSING, MISSING), request
    act = RenameDay(await demo.audience("alice"))
    actor, tenant_id = CallActor(person("alice")), demo.world.tenant_id
    day, change = RecordId(uuid.uuid4()), ChangeId(uuid.uuid4())
    with pytest.raises(TypeError):
        ChangeRequest(RENAME_DAY, actor, tenant_id, day, NewTitle.of("x"), act, NOW)  # pyright: ignore[reportCallIssue]
    with pytest.raises(TypeError):
        UndoRequest(RENAME_DAY, actor, tenant_id, change, act, NOW)  # pyright: ignore[reportCallIssue]

    sent: list[str] = []
    event.listen(
        demo.engine.sync_engine, "before_cursor_execute", lambda *a: sent.append(str(a[2]))
    )
    seen: list[tuple[bool, int, int]] = []

    recorded = Demo.recorded

    def recording(self: Demo, act: RenameDay, tool: ToolDecl) -> RecordAndCommit:
        real = recorded(self, act, tool)

        async def hook(conn: AsyncConnection) -> None:
            mine = len((await conn.execute(_JOURNAL)).all())
            seen.append((conn.in_transaction(), mine, len(await demo.journal())))
            await real(conn)
            seen.append((conn.in_transaction(), len(sent), -1))

        return hook

    monkeypatch.setattr(Demo, "recorded", recording)
    renamed = await demo.rename("alice", await demo.day("alice", GENERAL), "Kickoff")
    assert len(seen) == 2, "the change called the call's receipt hook"
    assert len(sent) == seen[1][1], "nothing ran after the hook but the commit"
    undone = await demo.undo("alice", changed(renamed))
    assert len(seen) == 4, "the undo called the call's receipt hook"
    assert len(sent) == seen[3][1], "nothing ran after the hook but the commit"
    assert (renamed.outcome, undone.outcome) == ("done", "undone")
    # In the transaction, the hook sees the change's journal row that no other connection does.
    assert [(inside, mine - committed) for inside, mine, committed in seen[0::2]] == [
        (True, 1),
        (True, 1),
    ]


class Crash(BaseException):
    """A process that stops mid-call: nothing catches it as an ordinary failure."""


class Broken(RenameDay):
    async def apply(
        self,
        conn: AsyncConnection,
        tenant_id: TenantId,
        target: RecordId,
        intent: NewTitle,
        before: TitleState,
    ) -> TitleState:
        raise RuntimeError("disk")


class StopsAfterTheAct(RenameDay):
    async def apply(
        self,
        conn: AsyncConnection,
        tenant_id: TenantId,
        target: RecordId,
        intent: NewTitle,
        before: TitleState,
    ) -> TitleState:
        await super().apply(conn, tenant_id, target, intent, before)
        raise Crash


class StopsAfterTheRestore(RenameDay):
    async def restore(
        self,
        conn: AsyncConnection,
        tenant_id: TenantId,
        target: RecordId,
        before: TitleState,
        after: TitleState,
    ) -> TitleState:
        await super().restore(conn, tenant_id, target, before, after)
        raise Crash


async def test_a_change_that_fails_or_is_cut_short_leaves_nothing_half_done(demo: Demo) -> None:
    """A change whose act fails, or that stops after the act and before its journal row, and an
    undo that stops after its restore, leave nothing: no row, no title, no claim."""
    day = await demo.day("alice", GENERAL)
    with pytest.raises(RuntimeError):
        await demo.rename("alice", day, "x", act=Broken(await demo.audience("alice")))
    with pytest.raises(Crash):
        await demo.rename("alice", day, "x", act=StopsAfterTheAct(await demo.audience("alice")))
    assert await demo.journal() == [], "no row is left behind"
    assert GENERAL in await demo.titles("alice"), "the act went with it"
    done = changed(await demo.rename("alice", day, "Kickoff"))
    with pytest.raises(Crash):
        await demo.undo("alice", done, act=StopsAfterTheRestore(await demo.audience("alice")))
    assert "Kickoff" in await demo.titles("alice")
    again = await demo.undo("alice", done)
    assert again.outcome == "undone", again.words
    assert GENERAL in await demo.titles("alice")


async def _lands(data_db: DataDb, tenant_id: TenantId, sql: str, **params: object) -> bool:
    """Whether ``sql``, run as the store's login in a transaction of its own, gets the locks it
    needs within 200 ms; the transaction is rolled back either way. Only the lock timeout
    (``LOCK_TIMEOUT``) counts as not landing: any other error fails the test."""
    other = data_db.engine()
    try:
        async with other.connect() as conn:
            await conn.execute(text("SET LOCAL lock_timeout = '200ms'"))
            await scope(conn, tenant_id)
            try:
                await conn.execute(text(sql), params)
            except DBAPIError as error:
                if getattr(error.orig, "sqlstate", None) != LOCK_TIMEOUT:
                    raise
                return False
            await conn.rollback()
    finally:
        await other.dispose()
    return True


async def test_access_cannot_change_between_the_read_decision_and_the_write(
    demo: Demo, data_db: DataDb
) -> None:
    """alice's rename has passed its read decision; before the write, another transaction tries
    to retire the day's source and to take alice out of build. The decision is held under the
    change's own locks, so neither gets its locks before the change commits; with no change
    running, both do (and are rolled back)."""
    build = await demo.day("alice", BUILD)
    tenant = demo.world.tenant_id
    retire = "UPDATE data.sources SET publication = 'retired' WHERE id = :s"
    revoke = "DELETE FROM public.dir_room_readers WHERE room_key = :r"
    unheld = {
        "retire": await _lands(data_db, tenant, retire, s=demo.world.source_id),
        "revoke": await _lands(data_db, tenant, revoke, r=WORLD.build),
    }
    landed: dict[str, bool] = {}

    class Meanwhile(RenameDay):
        async def apply(
            self,
            conn: AsyncConnection,
            tenant_id: TenantId,
            target: RecordId,
            intent: NewTitle,
            before: TitleState,
        ) -> TitleState:
            landed["retire"] = await _lands(data_db, tenant, retire, s=demo.world.source_id)
            landed["revoke"] = await _lands(data_db, tenant, revoke, r=WORLD.build)
            return await super().apply(conn, tenant_id, target, intent, before)

    got = await demo.rename("alice", build, "Mine", act=Meanwhile(await demo.audience("alice")))
    assert unheld == {"retire": True, "revoke": True}, "with nothing held, both land"
    assert landed == {"retire": False, "revoke": False}, "nothing moved under the decision"
    assert got.outcome == "done" and "Mine" in await demo.titles("alice")


async def test_a_rename_neither_moves_nor_holds_the_content_epoch(
    demo: Demo, data_db: DataDb
) -> None:
    """A rename changes nobody's access: while it runs, another writer can move the content
    epoch, and the epoch it leaves is the one it found, so no reader is made stale by it."""
    day = await demo.day("alice", GENERAL)
    tenant = demo.world.tenant_id
    moved: list[bool] = []

    async def epoch() -> int:
        async with demo.engine.begin() as conn:
            return await content_epoch(conn, tenant)

    class Meanwhile(RenameDay):
        async def apply(
            self,
            conn: AsyncConnection,
            tenant_id: TenantId,
            target: RecordId,
            intent: NewTitle,
            before: TitleState,
        ) -> TitleState:
            bump = (
                "UPDATE data.workspace_content_epochs SET content_epoch = content_epoch + 1 "
                "WHERE tenant_id = :t"
            )
            moved.append(await _lands(data_db, tenant, bump, t=tenant))
            return await super().apply(conn, tenant_id, target, intent, before)

    got = await demo.rename("alice", day, "Mine", act=Meanwhile(await demo.audience("alice")))
    assert got.outcome == "done", got.words
    assert moved == [True], "the rename held the content epoch"
    before = await epoch()
    assert (await demo.rename("alice", day, "Kickoff")).outcome == "done"
    assert await epoch() == before, "the rename moved the content epoch"


async def test_a_write_with_an_audience_from_before_access_was_lost_changes_nothing(
    demo: Demo,
) -> None:
    """alice's audience is built while she reads build; build is then published without her.
    The rename made with that audience is a stale read (the tool builds the audience again)
    and nothing moves."""
    build = await demo.day("alice", BUILD)
    before = await demo.audience("alice")
    await demo.publish_build("carol")
    with pytest.raises(StaleRead):
        await demo.rename("alice", build, "Mine", act=RenameDay(before))
    assert await demo.journal() == []
    await demo.publish_build("alice", "carol")
    assert BUILD in await demo.titles("alice")


async def test_access_lost_after_the_first_decision_and_before_the_locks_changes_nothing(
    demo: Demo,
) -> None:
    """build is published without alice after her rename's first read decision and before its
    capture locks the day: the decision taken again under the locks is a stale read, the whole
    change rolls back and nothing is journaled."""
    build = await demo.day("alice", BUILD)

    class LosesAccess(RenameDay):
        async def capture(
            self, conn: AsyncConnection, tenant_id: TenantId, target: RecordId
        ) -> TitleState | None:
            await demo.publish_build("carol")
            return await super().capture(conn, tenant_id, target)

    with pytest.raises(StaleRead):
        await demo.rename("alice", build, "Mine", act=LosesAccess(await demo.audience("alice")))
    assert await demo.journal() == []
    await demo.publish_build("alice", "carol")
    assert BUILD in await demo.titles("alice")


async def test_a_publication_of_room_facts_during_the_write_refuses_the_change(
    demo: Demo,
) -> None:
    """Main commits a new set of room facts (one that may drop alice from build) while her
    rename is being written. The write's own read after it is made opens again, and its open
    check finds the directory still written for the set before: the whole change rolls back
    and nothing is journaled. That open check is a safety check: past it, the new context
    would bind main's new mark to the directory's old permissions, every statement of the
    read would pass, and the rename would stand. (The directory's own publication cannot land
    there: it waits for the change's hold on who reads, `hold_readers`.)"""
    build = await demo.day("alice", BUILD)

    class Moved(RenameDay):
        async def apply(
            self,
            conn: AsyncConnection,
            tenant_id: TenantId,
            target: RecordId,
            intent: NewTitle,
            before: TitleState,
        ) -> TitleState:
            await demo.world.main_writes()
            return await super().apply(conn, tenant_id, target, intent, before)

    version = await demo.version(build)
    with pytest.raises(MainMoved, match="moved"):
        await demo.rename("alice", build, "Mine", act=Moved(await demo.audience("alice")))
    assert (await demo.journal(), await demo.version(build)) == ([], version)


@pytest.mark.parametrize("op", ["rename", "undo"])
async def test_main_facts_that_lapse_before_the_write_roll_the_whole_change_back(
    demo: Demo, op: str
) -> None:
    """Main's room facts lapse after alice's change's capture and before its write: her
    audience's own clock is moved past them, with no real wait. The write is refused at its
    read's release: the title, its version and the journal are as they were, and an undo
    claims nothing."""
    day = await demo.day("alice", GENERAL)
    done = changed(await demo.rename("alice", day, "Kickoff")) if op == "undo" else None
    audience = await demo.audience("alice")
    late = [0.0]
    aged = replace(audience, clock=lambda: audience.built + late[0])
    past = (FRESH_UNTIL - audience.at).total_seconds() + 1

    class Expires(RenameDay):
        async def apply(
            self,
            conn: AsyncConnection,
            tenant_id: TenantId,
            target: RecordId,
            intent: NewTitle,
            before: TitleState,
        ) -> TitleState:
            late[0] = past
            return await super().apply(conn, tenant_id, target, intent, before)

        async def restore(
            self,
            conn: AsyncConnection,
            tenant_id: TenantId,
            target: RecordId,
            before: TitleState,
            after: TitleState,
        ) -> TitleState:
            late[0] = past
            return await super().restore(conn, tenant_id, target, before, after)

    journal, version = await demo.journal(), await demo.version(day)
    with pytest.raises(MainMoved, match="lapsed"):
        if done is None:
            await demo.rename("alice", day, "Mine", act=Expires(aged))
        else:
            await demo.undo("alice", done, act=Expires(aged))
    assert await demo.journal() == journal, "no row and no claim"
    assert await demo.version(day) == version, "the title's version went back with the write"
    assert ("Kickoff" if done else GENERAL) in await demo.titles("alice")


async def test_a_title_with_markup_or_a_mention_is_stored_and_shown_as_typed(demo: Demo) -> None:
    """A title holding a chat mention or markup is plain text: stored, shown and quoted in the
    reply as typed. Whether a chat app pings anyone for it is its delivery's business."""
    day = await demo.day("alice", GENERAL)
    title = "@everyone <@123> **x** <b>y</b>"
    got = await demo.rename("alice", day, title)
    assert got.words.startswith(f'Renamed "{GENERAL}" to "{title}".'), got.words
    assert title in await demo.titles("alice")


async def test_a_retried_rename_changes_nothing_and_undo_that_reaches_the_first(
    demo: Demo,
) -> None:
    """The same rename asked again (a retried call), here with other spacing that cleans to the
    same title, finds the day already called that: it writes and journals nothing and its
    reply gives no number. "Undo that" then reaches the first rename and puts the old title
    back."""
    day = await demo.day("alice", GENERAL)
    first = changed(await demo.rename("alice", day, "Kickoff"))
    journal, version = await demo.journal(), await demo.version(day)
    again = await demo.rename("alice", day, "  Kickoff ")
    said = 'That day is already called "Kickoff". Nothing changed.'
    assert (again.outcome, again.words, again.change_id) == ("unchanged", said, None)
    assert await demo.journal() == journal and await demo.version(day) == version
    undone = await demo.undo("alice", first)
    assert (undone.outcome, undone.words) == ("undone", f'Put the title back to "{GENERAL}".')
    assert GENERAL in await demo.titles("alice")


async def test_a_rename_survives_the_sources_next_read_and_its_undo_is_not_blocked_by_it(
    demo: Demo,
) -> None:
    """A person's title lies over the source's: the source reading the day again for a new
    message replaces the day's words but never that title, and does not move its version, so
    the undo runs and the day keeps the new message."""
    day = await demo.day("alice", GENERAL)
    done = changed(await demo.rename("alice", day, "Kickoff"))
    demo.chat.say(WORLD.general, at(5, 15), "bob", "late")
    await run(demo.world, demo.chat)
    (again,) = [r for r in await demo.records("bob") if r.id == day]
    assert again.title == "Kickoff" and "late" in again.text
    got = await demo.undo("alice", done)
    assert got.outcome == "undone", got.words
    (back,) = [r for r in await demo.records("bob") if r.id == day]
    assert back.title == GENERAL and "late" in back.text


async def test_two_undos_at_once_put_the_title_back_once(demo: Demo) -> None:
    """Two presses of undo at the same time: one puts the title back, the other is told it is
    done, and the journal holds one undo."""
    done = changed(await demo.rename("alice", await demo.day("alice", GENERAL), "Kickoff"))
    first, second = await asyncio.gather(demo.undo("alice", done), demo.undo("alice", done))
    assert sorted((r.outcome, r.words) for r in (first, second)) == [
        ("refused", ALREADY),
        ("undone", f'Put the title back to "{GENERAL}".'),
    ]
    assert len([r for r in await demo.journal() if r.undoes is not None]) == 1
    assert GENERAL in await demo.titles("alice")


@pytest.mark.parametrize(
    ("raw", "stored"),
    [
        ("  Kick \n off ", "Kick off"),
        ("x" * MAX_TITLE, "x" * MAX_TITLE),
        ("<b>Plan</b> & 'notes'", "<b>Plan</b> & 'notes'"),
        (
            "family \N{MAN}\u200d\N{WOMAN}\u200d\N{GIRL} day",
            "family \N{MAN}\u200d\N{WOMAN}\u200d\N{GIRL} day",
        ),
        ("flag \U0001f3f3\ufe0f\u200d\U0001f308", "flag \U0001f3f3\ufe0f\u200d\U0001f308"),
        ("\u2764\ufe0f", "\u2764\ufe0f"),
        ("1\ufe0f\u20e3", "1\ufe0f\u20e3"),
        (
            "\u0645\u06cc\u200c\u062e\u0648\u0627\u0647\u0645",
            "\u0645\u06cc\u200c\u062e\u0648\u0627\u0647\u0645",
        ),
        ("@everyone <@123> **x**", "@everyone <@123> **x**"),
    ],
    ids=[
        "spaces",
        "longest",
        "markup-as-text",
        "joined-emoji",
        "selector-then-joiner",
        "selector",
        "keycap",
        "non-joiner-in-a-word",
        "mention-as-text",
    ],
)
def test_a_title_is_one_trimmed_line(raw: str, stored: str) -> None:
    assert clean_title(raw) == stored


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "   \n\t ",
        "x" * (MAX_TITLE + 1),
        "bell\x07",
        "a\u202eevil",
        "zero\u200bwidth",
        "nul\x00",
        "\u200d",
        "\ufe0f",
        "\u200dx",
        "x\u200d",
        "x \u200d y",
        "x \ufe0f",
        "\u0301",
        "\u3164",
        "\u2800",
        "a\u034fb",
        "a\ue000",
    ],
    ids=[
        "empty",
        "spaces",
        "too-long",
        "control",
        "direction-override",
        "zero-width",
        "nul",
        "lone-joiner",
        "lone-selector",
        "leading-joiner",
        "trailing-joiner",
        "joiner-between-spaces",
        "selector-after-a-space",
        "lone-mark",
        "hangul-filler",
        "blank-braille",
        "grapheme-joiner",
        "private-use",
    ],
)
def test_a_title_that_would_read_other_than_it_is_is_refused(raw: str) -> None:
    with pytest.raises(TitleRefused) as refused:
        clean_title(raw)
    assert str(refused.value) == TITLE_REFUSED
