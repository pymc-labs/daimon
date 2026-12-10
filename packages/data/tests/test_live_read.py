"""An add-on's live read, on the store's test database, with a stand-in family.

The stand-in outside tool returns what the test gives it, and runs a change the test gives it
while it answers: a change made during the outside call. The read is decided after the call,
by the one predicate, with the facts read in its own transaction, and its receipt commits
before anything is returned. Main's rows are written by main's own login (`Main`), the
directory and the records by the store's.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime

import anyio
import anyio.lowlevel
import pytest
import structlog
from daimon.core.audience import (
    AudienceContext,
    IdentityFacts,
    RoomReader,
    group_holder,
    person_holder,
)
from daimon.core.extend import (
    API_VERSION,
    MAX_FETCHED_ITEMS,
    MAX_ITEMS,
    MAX_RESULT_BYTES,
    MAX_TEXT,
    BaseModel,
    Binding,
    FamilyDecl,
    Item,
    ReadCall,
    ReadTool,
)
from daimon.core.extend.conformance import EXAMPLE_LABELS, EXAMPLES, LabelCase
from daimon.core.ids import ReceiptId, RoomKey, TenantId, person_identity
from daimon.core.stores import account_identities as links
from daimon.data import live_read
from daimon.data.live_read import (
    AddonFailed,
    LiveRead,
    Shown,
    asker_at,
    checked,
    live_call,
    readable,
)
from daimon.data.store import CallReceipt, Opened, ReceiptNotWritten, StaleRead
from daimon.testing.data_world import StoredReceipt, World, stored_receipts
from daimon.testing.sources.chat_world import NOW
from daimon.testing.world import WORLD
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncConnection

from .test_whole_person import DM, Main, audience_of, outside, published

TOOL = "find_things"
DRAFT = Item("n-1", "draft plan", "alice's plan", owner="u-alice")
DEALS = Item("n-2", "deal sheet", "the deal sheet", shared="deals")
TODO = Item("n-3", "todo list", "bob's list", owner="u-bob")


class Search(BaseModel):
    query: str = ""


@dataclass
class Outside:
    """A stand-in outside tool: each read returns ``items`` after running ``meanwhile``, the
    change made during the call. It records each call."""

    items: Sequence[Item]
    meanwhile: Callable[[], Awaitable[object]] | None = None
    asked: list[ReadCall] = field(default_factory=list[ReadCall])

    def adapter(self, binding: Binding) -> Outside:
        return self

    async def read(self, tool: str, call: ReadCall) -> Sequence[Item]:
        self.asked.append(call)
        if self.meanwhile is not None:
            await self.meanwhile()
        return self.items

    def family(self, labels: frozenset[str] = frozenset({"deals"})) -> FamilyDecl:
        return FamilyDecl(
            key="notes",
            title="notes",
            provider="notes",
            api_version=API_VERSION,
            tools=(ReadTool(TOOL, "Finds things.", Search),),
            labels=labels,
            make_adapter=self.adapter,
        )


def line(namespace: str = "", connection: str = "notes-demo") -> JsonValue:
    """The file's line that turns the family on, as its body holds it."""
    return {"key": "notes", "connection": connection, "namespace": namespace}


DEALS_READ_BY_FINANCE: Mapping[str, Sequence[str]] = {"notes:deals": ["finance"]}


async def turned_on(
    main: Main,
    finance: Sequence[str] = ("alice",),
    families: Sequence[JsonValue] = (line(),),
    readers: Mapping[str, Sequence[str]] = DEALS_READ_BY_FINANCE,
) -> int:
    """The file's next revision: ``finance`` in its group, ``families`` on (the notes family
    by default) and ``readers`` (finance reads deals by default)."""
    return await main.apply({"finance": finance}, families=families, readers=readers)


async def _nothing() -> None:
    await anyio.lowlevel.checkpoint()


@dataclass(frozen=True)
class Read:
    """One live read's result and the workspace's receipts after it."""

    shown: Shown
    receipts: list[StoredReceipt]

    @property
    def titles(self) -> list[str]:
        return [item.title for item in self.shown.items]


async def read(
    world: World,
    outside_tool: Outside,
    login: str,
    place: RoomKey | None = None,
    *,
    namespace: str = "",
    family: FamilyDecl | None = None,
    seconds: float = 10.0,
) -> Read:
    """``login`` calls the stand-in family's tool from ``place`` (their own DM by default),
    with the binding the product picks for the file's line: its connection and namespace."""
    audience = await audience_of(world, login, place or DM[login])
    binding = Binding(world.tenant_id, "notes-demo", "notes", namespace)
    decl = family or outside_tool.family()
    asker = await asker_at(world.engine, audience, decl, binding)
    assert asker is not None
    call = CallReceipt(ReceiptId(uuid.uuid4()), world.tenant_id, None, TOOL)
    request = LiveRead(audience, decl, TOOL, Search(), binding, asker, call, seconds)
    shown = await live_call(world.engine, request)
    return Read(shown, await stored_receipts(world.owner, world.tenant_id))


async def test_each_person_reads_what_is_theirs_or_their_groups_and_another_persons_is_not(
    world: World,
) -> None:
    """The stand-in returns alice's draft, the shared deal sheet and bob's todo list to every
    call, whoever asks. alice in her DM gets her draft and the deal sheet, with one
    ``released`` receipt naming her account for her draft and the label for the sheet; bob
    gets his own list only; alice in a room whose readers are not all in finance gets
    nothing."""
    main = await published(world)
    await main.link("alice", outside("u-alice"))
    await main.link("bob", outside("u-bob"))
    await turned_on(main)
    tool = Outside([DRAFT, DEALS, TODO])
    alice = await read(world, tool, "alice")
    assert alice.titles == ["draft plan", "deal sheet"]
    [receipt] = alice.receipts
    assert (receipt.outcome, receipt.file_revision) == ("released", 1)
    assert [(i.ref, i.why, i.label, i.owner_account_id) for i in receipt.items] == [
        ("n-1", "owner", None, main.accounts["alice"]),
        ("n-2", "label", "deals", None),
    ]
    assert (await read(world, tool, "bob")).titles == ["todo list"]
    general = await read(world, tool, "alice", WORLD.general)
    assert (general.titles, general.receipts[-1].outcome) == ([], "nothing")
    assert [call.subject for call in tool.asked] == ["u-alice", "u-bob", "u-alice"]
    assert [call.in_dm for call in tool.asked] == [True, True, False]


#: Each change made during the outside call: the titles alice is then shown, her read's
#: outcome, and the file revision its receipt names.
DURING: Mapping[str, tuple[Callable[[Main], Awaitable[object]], list[str], str, int]] = {
    "nothing changes": (lambda main: _nothing(), ["draft plan", "deal sheet"], "released", 1),
    "a group removed during a slow outside call is not shown": (
        lambda main: turned_on(main, finance=()),
        ["draft plan"],
        "released",
        2,
    ),
    "a label mapped to nobody is applied, not discarded": (
        lambda main: turned_on(main, readers={}),
        ["draft plan"],
        "released",
        2,
    ),
    "a family turned off during the call discards the buffer": (
        lambda main: turned_on(main, families=[]),
        [],
        "discarded",
        2,
    ),
    "a connection changed during the call discards the buffer": (
        lambda main: turned_on(main, families=[line(connection="notes-other")]),
        [],
        "discarded",
        2,
    ),
    "a namespace changed during the call discards the buffer": (
        lambda main: turned_on(main, families=[line("team-b")]),
        [],
        "discarded",
        2,
    ),
    "the asker unlinked during the call discards the buffer": (
        lambda main: main.unlink("alice"),
        [],
        "discarded",
        1,
    ),
}


@pytest.mark.parametrize("case", list(DURING))
async def test_a_live_read_shows_and_records_by_the_decision_after_the_fetch(
    world: World, case: str
) -> None:
    """alice, in finance and linked, asks in her DM while the file or her link changes during
    the outside call. A changed group or reader line is applied to what was fetched: she gets
    what is still hers to read, with a ``released`` receipt naming the new revision. A changed
    connection or namespace, or her own account at the tool, discards everything fetched: the
    items came from elsewhere or are someone else's."""
    change, titles, outcome, revision = DURING[case]
    main = await published(world)
    await main.link("alice", outside("u-alice"))
    await turned_on(main)
    shown = await read(world, Outside([DRAFT, DEALS], meanwhile=lambda: change(main)), "alice")
    assert (shown.titles, shown.shown.outcome) == (titles, outcome)
    [receipt] = shown.receipts
    assert (receipt.outcome, receipt.file_revision, len(receipt.items)) == (
        outcome,
        revision,
        len(titles),
    )


#: Each change committed after the read's decision and before its release: alice, in finance
#: and linked, would be shown less, or items from elsewhere, under the facts as they then stand.
AFTER_DECIDING: Mapping[str, Callable[[Main], Awaitable[object]]] = {
    "a group removed": lambda main: turned_on(main, finance=()),
    "a reader line removed": lambda main: turned_on(main, readers={}),
    "the family bound elsewhere": lambda main: turned_on(
        main, families=[line(connection="notes-other")]
    ),
    "the asker unlinked": lambda main: main.unlink("alice"),
}


@pytest.mark.parametrize("case", list(AFTER_DECIDING))
async def test_a_change_after_the_decision_is_refused_at_the_release(
    world: World, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """The release decides again with everyone's facts as they stand (``read_for``): a change
    committed after the read decided what alice is shown, and before its release, refuses the
    read. Nothing is shown and no receipt is written."""
    main = await published(world)
    await main.link("alice", outside("u-alice"))
    await turned_on(main)
    real = live_read.read_for

    @asynccontextmanager
    async def change_before_release(
        conn: AsyncConnection, audience: AudienceContext, *, clock: Callable[[], datetime]
    ) -> AsyncIterator[Opened]:
        async with real(conn, audience, clock=clock) as opened:
            yield opened
            await AFTER_DECIDING[case](main)

    monkeypatch.setattr(live_read, "read_for", change_before_release)
    with anyio.fail_after(30), pytest.raises(StaleRead):
        await read(world, Outside([DRAFT, DEALS]), "alice")
    assert await stored_receipts(world.owner, world.tenant_id) == []


#: Items the interface refuses, each dropped before anyone reads it.
MISLABELLED: Sequence[Item] = (
    Item("n-10", "both", "x", owner="u-alice", shared="deals"),
    Item("n-11", "neither", "x"),
    Item("n-12", "undeclared", "x", shared="secret"),
    Item("", "no reference", "x", shared="deals"),
    Item("n-13", "spaced owner", "x", owner="u alice"),
)


async def test_mislabelled_items_are_dropped_and_an_unmapped_label_is_read_by_nobody(
    world: World,
) -> None:
    """Every item the interface refuses is dropped and counted; a declared label that no line
    of the file maps (``board``) is read by nobody, alice included, who is in every group."""
    main = await published(world)
    await main.link("alice", outside("u-alice"))
    await turned_on(main)
    board = Item("n-14", "minutes", "the board's minutes", shared="board")
    tool = Outside([*MISLABELLED, board, DEALS])
    family = tool.family(labels=frozenset({"deals", "board"}))
    # An add-on that breaks its type is dropped the same way.
    assert checked(family, [*tool.items, "not an item"]) == ((board, DEALS), len(MISLABELLED) + 1)
    shown = await read(world, tool, "alice", family=family)
    assert shown.titles == ["deal sheet"]


def _bobs(count: int, text: str = "x") -> list[Item]:
    return [Item(f"b-{i}", "bob's", text, owner="u-bob") for i in range(count)]


#: Items alice may not read, returned before hers: as many as the item limit, and enough
#: that their bytes alone pass the byte limit.
HIDDEN: Mapping[str, list[Item]] = {
    "none": [],
    "past the item limit": _bobs(MAX_ITEMS),
    "past the byte limit": _bobs(MAX_RESULT_BYTES // MAX_TEXT + 1, "x" * MAX_TEXT),
}


@pytest.mark.parametrize("hidden", list(HIDDEN))
async def test_items_a_person_may_not_read_do_not_change_what_they_are_shown(
    world: World, hidden: str
) -> None:
    """The outside tool returns bob's notes before alice's. alice is shown her draft and the
    deal sheet however many of bob's come first: the limits on what is shown apply to what she
    may read, after the access check."""
    main = await published(world)
    await main.link("alice", outside("u-alice"))
    await turned_on(main)
    shown = await read(world, Outside([*HIDDEN[hidden], DRAFT, DEALS]), "alice")
    assert shown.titles == ["draft plan", "deal sheet"]


#: A file whose binding no holder key can write: by its namespace, or a group of a label.
UNKEYABLE: Mapping[str, tuple[str, Mapping[str, Sequence[str]]]] = {
    "a namespace with a space": ("team a", DEALS_READ_BY_FINANCE),
    "a namespace with a colon": ("team:a", DEALS_READ_BY_FINANCE),
    "a label read by a group with a space": ("", {"notes:deals": ["fin ance"]}),
}


@pytest.mark.parametrize("case", list(UNKEYABLE))
async def test_a_binding_no_key_can_hold_is_refused_before_the_fetch(
    world: World, case: str
) -> None:
    """The file does not limit a namespace or a group's name, but a holder key does: a
    binding whose owner or label keys could not be written gives no asker, so nothing is
    fetched. The same file with a plain namespace and group gives alice."""
    namespace, readers = UNKEYABLE[case]
    main = await published(world)
    await main.link("alice", outside("u-alice", namespace.replace(":", "")))
    await turned_on(main, families=[line(namespace)], readers=readers)
    audience = await audience_of(world, "alice", DM["alice"])
    family = Outside([]).family()
    binding = Binding(world.tenant_id, "notes-demo", "notes", namespace)
    assert await asker_at(world.engine, audience, family, binding) is None
    await turned_on(main)
    plain = Binding(world.tenant_id, "notes-demo", "notes")
    assert await asker_at(world.engine, audience, family, plain) is not None


async def test_namespaces_keep_one_subject_apart(world: World) -> None:
    """The family's line names namespace team-a. alice linked as u-alice in team-a owns
    u-alice's item there. Linked as u-alice in team-b instead, she is not linked at the
    family's namespace, so nothing owned is hers, whatever the subject."""
    main = await published(world)
    await turned_on(main, finance=(), families=[line("team-a")])
    tool = Outside([DRAFT])
    await main.link("alice", outside("u-alice", "team-a"))
    assert (await read(world, tool, "alice", namespace="team-a")).titles == ["draft plan"]
    async with main.sessions.begin() as session:
        assert await links.unlink_account(
            session, world.tenant_id, main.accounts["alice"], "notes", "team-a"
        )
    await main.link("alice", outside("u-alice", "team-b"))
    unlinked = await read(world, tool, "alice", namespace="team-a")
    assert (unlinked.titles, tool.asked[-1].subject) == ([], None)


async def test_a_failed_receipt_commit_shows_nothing(world: World) -> None:
    """The receipt of a read that would show alice her draft fails at its commit: the read
    rolls back, raises, and returns nothing, and no receipt is kept."""
    main = await published(world)
    await main.link("alice", outside("u-alice"))
    await turned_on(main)
    await world.as_owner(
        "CREATE FUNCTION public.fail_receipt() RETURNS trigger LANGUAGE plpgsql "
        "AS $f$ BEGIN RAISE EXCEPTION 'this test fails the receipt'; END $f$",
        {},
    )
    await world.as_owner(
        "CREATE CONSTRAINT TRIGGER fail_receipt AFTER INSERT ON data.read_receipts "
        "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.fail_receipt()",
        {},
    )
    try:
        with pytest.raises(ReceiptNotWritten):
            await read(world, Outside([DRAFT]), "alice")
    finally:
        await world.as_owner("DROP FUNCTION public.fail_receipt() CASCADE", {})
    assert await stored_receipts(world.owner, world.tenant_id) == []


#: A value an outside record or the file holds, which no log line may carry.
MARKER = "alices secret plan"


class _Broken:
    def __init__(self, binding: Binding) -> None:
        raise RuntimeError(f"{MARKER} leaked into this message")


async def _slow() -> None:
    await anyio.sleep_forever()


def _regrouped(main: Main) -> Outside:
    """During the call, the file names a group no holder key can write for the deal sheet."""
    renamed = {"notes:deals": [MARKER]}
    return Outside([DRAFT, DEALS], meanwhile=lambda: turned_on(main, readers=renamed))


#: Each way a step inside the add-on boundary fails: alice's outside tool, the family it is
#: read through (its own by default), how long the call may take, and the exception's type.
FAILS: Mapping[
    str, tuple[Callable[[Main], Outside], Callable[[Outside], FamilyDecl], float, str]
] = {
    "the adapter raises": (
        lambda main: Outside([DRAFT]),
        lambda tool: replace(tool.family(), make_adapter=_Broken),
        10.0,
        "RuntimeError",
    ),
    # Cut to a hundredth of a second here.
    "the read overruns": (
        lambda main: Outside([DRAFT], meanwhile=_slow),
        Outside.family,
        0.01,
        "TimeoutError",
    ),
    "more items than the fetch ceiling": (
        lambda main: Outside([DRAFT] * (MAX_FETCHED_ITEMS + 1)),
        Outside.family,
        10.0,
        "_TooMany",
    ),
    "a group no key can hold, named during the call": (
        _regrouped,
        Outside.family,
        10.0,
        "BadAccessExpr",
    ),
    "a title no text encoding takes": (
        lambda main: Outside([replace(DRAFT, title=f"{MARKER}\ud800")]),
        Outside.family,
        10.0,
        "UnicodeEncodeError",
    ),
}


@pytest.mark.parametrize("how", list(FAILS))
async def test_a_failure_inside_the_add_on_boundary_lets_nothing_out_and_logs_only_its_kind(
    world: World, how: str
) -> None:
    """Whatever fails, from building the adapter to counting what is shown, the read raises
    ``AddonFailed`` with no message, lets nothing out and writes no receipt (the caller's
    wrapper writes ``failed``). Its one warning names the family, the tool and the
    exception's type: never its message, a count, or anything the record or the file holds."""
    tool_for, family_for, seconds, error = FAILS[how]
    main = await published(world)
    await main.link("alice", outside("u-alice"))
    await turned_on(main)
    tool = tool_for(main)
    with structlog.testing.capture_logs() as logs, pytest.raises(AddonFailed) as failed:
        await read(world, tool, "alice", family=family_for(tool), seconds=seconds)
    assert (str(failed.value), failed.value.__suppress_context__) == ("", True)
    assert await stored_receipts(world.owner, world.tenant_id) == []
    assert [entry for entry in logs if entry["log_level"] == "warning"] == [
        {
            "event": "addon_read_failed",
            "family": "notes",
            "tool": TOOL,
            "error_type": error,
            "log_level": "warning",
        }
    ]
    assert MARKER not in repr(logs)


def _example_facts(case: LabelCase) -> tuple[IdentityFacts, AudienceContext]:
    """The asker of ``case`` in their own DM, with the facts the case gives them."""
    tenant = TenantId(uuid.uuid4())
    asker = person_identity("discord", "100", "1001")
    held = {group_holder(group) for group in case.asker_groups}
    if case.asker is not None:
        held.add(person_holder(outside(case.asker)))
    labels = {
        f"notes:{label}": frozenset(group_holder(g) for g in groups)
        for label, groups in case.groups.items()
    }
    facts = IdentityFacts(keys={asker: frozenset(held)}, labels=labels)
    audience = AudienceContext(
        tenant_id=tenant,
        asker=asker,
        place=WORLD.room("5000"),
        held=frozenset(),
        at=NOW,
        generation=1,
        room_readers=(RoomReader(asker, frozenset()),),
        in_dm=True,
    )
    return facts, audience


@pytest.mark.parametrize("case", EXAMPLES, ids=lambda case: case.says)
def test_each_example_holds_through_the_live_reads_own_filter(case: LabelCase) -> None:
    """The interface's examples of what an owner and a label mean, run through the checks and
    the filter a live read uses."""
    family = replace(Outside([]).family(), labels=EXAMPLE_LABELS)
    kept, dropped = checked(family, [case.item])
    if case.reads is None:
        assert (kept, dropped) == ((), 1)
        return
    facts, audience = _example_facts(case)
    binding = Binding(audience.tenant_id, "notes-demo", "notes")
    shown = readable(kept, family, binding, facts, audience)
    assert bool(shown) is case.reads
