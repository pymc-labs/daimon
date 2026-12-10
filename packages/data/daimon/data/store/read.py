"""The store's read entry: open a read context, then read through the views.

A read context names the workspace, the access expressions the reader may see, and the
content epoch and directory generation they were worked out at; the connection then switches
to the reader role. That role holds no table: it reads ``data.records_v`` and
``data.chunks_v``, whose owner's row policy keeps a row only when the context names its
workspace and access expression. A record's row carries that expression's id (``acl``), so a
read can say why it was readable; the expression's holders stay unreadable. With no context it
reads nothing; with one that has gone stale the statement raises (``DA001``), which
``stale_reads`` turns into ``StaleRead`` for the caller to work out what the reader may see
again.

``read_for`` is the one reader of a Discord source: it opens the context of an audience
(``AudienceContext``) only while the directory was written for main's current facts and those
are usable (``main_set``), binds the context to main's mark, which every statement of the read
checks (``DA003`` once it moves: ``MainMoved``), and checks main's facts again before it
releases what was read (``check_release``), then works the audience out again and checks the
workspace's erasure generation. Both checks of
main's facts take a clock and sample it after their statement. ``open_generic`` opens a
context with no mark, for a source that is not Discord's; the database refuses one that names
a Discord source or a room.

The read is decided with the whole identity of the asker and of every listed reader
(``load_identity_facts``: outside accounts, command-line principals and the workspace file's
groups, reader lines and add-on families, in one statement), read on the read's own
connection just before what they may see is worked out, and read again by the release's
decision; ``read_for`` yields the facts of the open and the epochs the context was opened at
(``Opened``), which a read's receipt records.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable, Collection, Iterable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal, NamedTuple

from daimon.core.access_policy import facts_usable
from daimon.core.audience import (
    AccessExpr,
    AudienceContext,
    IdentityFacts,
    decide,
    load_identity_facts,
    scope,
)
from daimon.core.data_store.failures import sql_state
from daimon.core.data_store.query import all_rows, first_row
from daimon.core.data_store.roles import reader_role
from daimon.core.directory import direct_chats
from daimon.core.errors import DaimonError
from daimon.core.ids import HolderKey, SourceId, TenantId
from daimon.data.store.policy import internal_roles_named
from daimon.data.store.write import content_epoch
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

RECORDS_VIEW = "data.records_v"
CHUNKS_VIEW = "data.chunks_v"
#: Main's tables the store's login reads (its per-room read rules, and a person's accounts,
#: links and the file's head for their whole identity), each through a view in `data` with a
#: name of its own, always written in full, that shows the columns those reads use for the
#: workspace the transaction names (``scope``), and no row when none is named. The login holds
#: no grant on the tables themselves. The views stop a query that forgot its filter; they are
#: not a wall against a process that holds the store's login, which can name any workspace.
MAIN_VIEWS: tuple[str, ...] = (
    "data.ws_tenants",
    "data.ws_tenant_access_policies",
    "data.ws_feature_values",
    "data.ws_discord_audience_state",
    "data.ws_discord_channel_audience",
    "data.ws_principals",
    "data.ws_cli_principals",
    "data.ws_identities",
    "data.ws_file_head",
)
#: The SQLSTATE ``data.ctx_row`` raises when a context has gone stale.
STALE_STATE = "DA001"
#: The SQLSTATE ``data.ctx_row`` raises when main's facts moved from the mark the context
#: was opened under.
MAIN_MOVED_STATE = "DA003"


class StaleRead(DaimonError):
    """What a read was worked out from has moved since (the content, the directory, main's
    facts): nothing was read. Work out what the reader may see again."""

    code: Literal["stale_context"] = "stale_context"


Cause = Literal["moved", "withdrawn", "lapsed", "no_state", "no_mark", "no_roles"]
"""Why main's facts do not let a read open or release: they moved from the set the directory
was written for, main withdrew them since, they lapsed (incomplete, or past main's
``fresh_until``), main has none, or the directory was never written for a set of main's. Or
the server's policy names no internal roles, so main never publishes facts for it
(``no_roles``): only an admin naming them lets anything be read."""

UNUSABLE_LIMIT = timedelta(minutes=10)
"""Main's facts unusable for longer than this do not come back by themselves: a bot restart, a
publish or a lapse that a renewal ends takes a few minutes. Past it a refusal is ``lasting``."""


class MainMoved(StaleRead):
    """The directory does not hold main's facts as they stand, or those are not usable now:
    nothing was read. Room permissions are changing; build the audience again. ``lasting``:
    main's facts have been unusable for more than ``UNUSABLE_LIMIT``, so building again will
    not help until a person acts."""

    def __init__(self, cause: Cause, *, lasting: bool = False) -> None:
        super().__init__(f"main's room facts: {cause}")
        self.cause: Cause = cause
        self.lasting: bool = lasting


@dataclass(frozen=True, slots=True)
class MainState:
    """Main's state row for the server as a read saw it: its mark (``generation``,
    ``changes``), withdrawal count, and whether its facts are complete and until when fresh."""

    complete: bool
    generation: int
    changes: int
    withdrawals: int
    fresh_until: datetime | None


@dataclass(frozen=True, slots=True)
class DirectoryMark:
    """The mark and withdrawal count of main's set the directory was last written from."""

    generation: int
    changes: int
    withdrawals: int


def fence(directory: DirectoryMark | None, state: MainState | None, *, now: datetime) -> None:
    """Raise ``MainMoved`` unless the directory was written for main's set as it stands and
    main's facts are usable at ``now`` by main's own rule (``facts_usable``)."""
    if state is None:
        raise MainMoved("no_state")
    if directory is None:
        raise MainMoved("no_mark")
    if directory.withdrawals != state.withdrawals:
        raise MainMoved("withdrawn")
    if (directory.generation, directory.changes) != (state.generation, state.changes):
        raise MainMoved("moved")
    if not facts_usable(state.complete, state.fresh_until, now):
        raise MainMoved("lapsed")


@dataclass(frozen=True, slots=True)
class FactsAge:
    """What dates main's room facts for a server: its state row's completeness, freshness and
    last write (``written`` None: no row), and when its policy was last written (None: none)."""

    complete: bool
    fresh_until: datetime | None
    written: datetime | None
    policy_written: datetime | None

    def unusable_since(self, now: datetime) -> datetime | None:
        """Since when main's facts have been unusable at ``now``; None while they are usable.
        Withdrawn: since the withdrawal; lapsed: since ``fresh_until``. With no state row,
        since the policy was last written: main owes facts from then, once it names internal
        roles; with neither, None, which no refusal counts as lasting."""
        if self.written is None:
            return self.policy_written
        if facts_usable(self.complete, self.fresh_until, now):
            return None
        if self.complete and self.fresh_until is not None:
            return self.fresh_until
        return self.written

    def lasting(self, now: datetime) -> bool:
        """Unusable for more than ``UNUSABLE_LIMIT`` at ``now``."""
        since = self.unusable_since(now)
        return since is not None and now - since > UNUSABLE_LIMIT


@dataclass(frozen=True, slots=True)
class Epochs:
    """The epochs a list of visible expressions was worked out at: the data store's content
    epoch and, for a list worked out from the directory, its generation (None: not checked)."""

    content: int
    directory: int | None = None


class Opened(NamedTuple):
    """What a read context was opened with: the facts of the people it was decided with, and
    the epochs it was opened at. A read's receipt records both."""

    facts: IdentityFacts
    epochs: Epochs


class Visible(NamedTuple):
    """One access expression the reader may see, and the source that holds it."""

    expr_id: int
    source_id: SourceId


_OPEN = (
    "INSERT INTO data.read_contexts (pid, xact, tenant_id, content_epoch, "
    "directory_generation, acls, acl_sources, rooms, main_generation, main_changes, "
    "main_withdrawals) "
    "VALUES (pg_backend_pid(), pg_current_xact_id(), :t, :e, :g, "
    "CAST(:a AS integer[]), CAST(:s AS uuid[]), CAST(:r AS text[]), :mg, :mc, :mw) "
    "ON CONFLICT (pid) DO UPDATE SET xact = excluded.xact, "
    "tenant_id = excluded.tenant_id, content_epoch = excluded.content_epoch, "
    "directory_generation = excluded.directory_generation, "
    "acls = excluded.acls, acl_sources = excluded.acl_sources, rooms = excluded.rooms, "
    "main_generation = excluded.main_generation, main_changes = excluded.main_changes, "
    "main_withdrawals = excluded.main_withdrawals, written_at = clock_timestamp()"
)


async def open_read(
    conn: AsyncConnection,
    *,
    tenant_id: TenantId,
    visible: Sequence[Visible],
    epochs: Epochs,
    main: MainState | None,
    rooms: Collection[str] = (),
) -> None:
    """Write this transaction's read context and switch to the reader role: the raw open,
    which only this module's two entries call in the product (`test_read_paths.py`) and only
    the store and the test world can import (the store's import contract).

    ``epochs`` are the workspace's epochs (``current_epochs``) at the moment ``visible`` was
    worked out; ``main`` the state of main's set the read was let in under, whose mark every
    statement checks (None: no mark, which the database refuses for a Discord source or a
    room). ``rooms`` are the rooms of the audience of the read that the copy covers, which
    only `coverage` reads. Call it inside the transaction that reads; the role and the context
    end with it. The database checks each pair against its own rows: an expression counts
    only with the source that holds it, while that source is published and active, so a pair
    that does not match reads nothing.
    """
    await scope(conn, tenant_id)
    pairs = sorted(set(visible))
    await conn.execute(
        text(_OPEN),
        {
            "t": tenant_id,
            "e": epochs.content,
            "g": epochs.directory,
            "a": [v.expr_id for v in pairs],
            "s": [v.source_id for v in pairs],
            "r": sorted(rooms),
            "mg": None if main is None else main.generation,
            "mc": None if main is None else main.changes,
            "mw": None if main is None else main.withdrawals,
        },
    )
    await conn.execute(text(f'SET LOCAL ROLE "{reader_role()}"'))


async def open_generic(
    conn: AsyncConnection, *, tenant_id: TenantId, visible: Sequence[Visible], epochs: Epochs
) -> None:
    """Open a read context for a source that is not Discord's: no mark of main's and no room.
    The database refuses it from its first statement if it names a Discord source."""
    await open_read(conn, tenant_id=tenant_id, visible=visible, epochs=epochs, main=None)


async def current_epochs(conn: AsyncConnection, tenant_id: TenantId) -> Epochs:
    """The workspace's epochs now: take them before working out what a reader may see."""
    return Epochs(content=await content_epoch(conn, tenant_id))


class _StoredExpr(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: int
    source_id: SourceId
    clauses: str


async def visible_to(
    conn: AsyncConnection,
    tenant_id: TenantId,
    held: Iterable[HolderKey],
    *,
    with_readers: Sequence[Iterable[HolderKey]] | None = (),
) -> list[Visible]:
    """The expressions of the workspace that a reader holding ``held`` may see, in a
    transaction that has named the workspace (``scope``); none in one that has not.

    It scans the workspace's expressions and tests each one here by the one read predicate
    (``decide``). Take ``current_epochs`` BEFORE calling this and open the context with the
    result, so a change in between is caught.

    ``with_readers`` is the place rule: in a shared room, the holder keys of every reader of the
    room, and an expression is visible only if each of them (and the asker) may see it. The
    rule sits in the read context's list, so the views' row policy applies it. ``None`` means
    the place is not known: nothing is visible.
    """
    if with_readers is None:
        return []
    mine = frozenset(held)
    others = [frozenset(r) for r in with_readers]
    stored = await all_rows(
        conn,
        _StoredExpr,
        "SELECT id, source_id, clauses::text AS clauses FROM data.access_exprs "
        "WHERE tenant_id = :t",
        {"t": tenant_id},
    )
    return [
        Visible(row.id, row.source_id)
        for row in stored
        if decide(AccessExpr.from_json(row.clauses), mine, others)
    ]


_MAIN_SET = (
    "SELECT s.complete, s.generation, s.changes, s.withdrawals, s.fresh_until, s.updated_at, "
    "p.updated_at AS policy_written, w.main_generation, w.main_changes, w.main_withdrawals, "
    "coalesce(g.generation, 1) AS directory_generation "
    "FROM (SELECT CAST(:t AS uuid) AS t) a "
    "LEFT JOIN data.ws_discord_audience_state s ON s.tenant_id = a.t "
    "LEFT JOIN data.ws_tenant_access_policies p ON p.tenant_id = a.t "
    "LEFT JOIN public.dir_workspaces w ON w.tenant_id = a.t "
    "LEFT JOIN public.dir_generations g ON g.tenant_id = a.t"
)


class _MainSet(BaseModel):
    """`_MAIN_SET`'s row: main's state (none when main has no row), when its policy was last
    written, the directory's record of main's set (none when never written), and the
    directory's generation."""

    complete: bool | None
    generation: int | None
    changes: int | None
    withdrawals: int | None
    fresh_until: datetime | None
    updated_at: datetime | None
    policy_written: datetime | None
    main_generation: int | None
    main_changes: int | None
    main_withdrawals: int | None
    directory_generation: int

    def age(self) -> FactsAge:
        return FactsAge(bool(self.complete), self.fresh_until, self.updated_at, self.policy_written)

    def state(self) -> MainState | None:
        if self.generation is None:
            return None
        return MainState(
            bool(self.complete), self.generation, self.changes or 0, self.withdrawals or 0,
            self.fresh_until,
        )  # fmt: skip

    def mark(self) -> DirectoryMark | None:
        if self.main_generation is None:
            return None
        return DirectoryMark(
            self.main_generation, self.main_changes or 0, self.main_withdrawals or 0
        )


_FACTS_AGE = (
    "SELECT s.complete, s.fresh_until, s.updated_at AS written, p.updated_at AS policy_written, "
    "now() AS now FROM (SELECT CAST(:t AS uuid) AS t) a "
    "LEFT JOIN data.ws_discord_audience_state s ON s.tenant_id = a.t "
    "LEFT JOIN data.ws_tenant_access_policies p ON p.tenant_id = a.t"
)


class _FactsAge(BaseModel):
    complete: bool | None
    fresh_until: datetime | None
    written: datetime | None
    policy_written: datetime | None
    now: datetime


async def facts_age(conn: AsyncConnection, tenant_id: TenantId) -> tuple[FactsAge, datetime]:
    """Main's room facts for the workspace as ``FactsAge`` dates them, and the database's
    clock, in one statement."""
    await scope(conn, tenant_id)
    row = await first_row(conn, _FactsAge, _FACTS_AGE, {"t": tenant_id})
    assert row is not None  # one row, whatever is missing
    age = FactsAge(bool(row.complete), row.fresh_until, row.written, row.policy_written)
    return age, row.now


async def _refused(
    conn: AsyncConnection, tenant_id: TenantId, moved: MainMoved, age: FactsAge, now: datetime
) -> MainMoved:
    """The fence's refusal as a person must hear it. Main has no facts, or the directory was
    never written for a set of main's, while the policy names no internal roles: ``no_roles``,
    since main publishes no facts for such a server. Else the fence's cause, ``lasting`` when
    main's facts have been unusable past ``UNUSABLE_LIMIT`` at ``now``. A stored policy that
    cannot be read raises ``AccessPolicyUnreadable``, as a read of the room rules does: it stays
    so until it is saved again, which no wait changes."""
    if moved.cause in ("no_state", "no_mark") and not await internal_roles_named(conn, tenant_id):
        return MainMoved("no_roles")
    return MainMoved(moved.cause, lasting=age.lasting(now))


class _Release(BaseModel):
    bound: bool
    fresh_until: datetime | None


async def main_set(
    conn: AsyncConnection,
    tenant_id: TenantId,
    *,
    generation: int | None,
    clock: Callable[[], datetime],
) -> MainState:
    """Main's state for the workspace and the directory's record of it, in one statement, then
    the clock: raises ``MainMoved`` unless the directory was written for main's set as it
    stands and main's facts are usable now (``fence``), as a person must hear it
    (``_refused``; ``AccessPolicyUnreadable`` when that needs a policy that cannot be read),
    and ``StaleRead`` when the directory moved past ``generation``, the one an audience was
    built at (None: none was built).

    The open check is a safety check, not a repeat of the database's: the context is bound to
    the mark this returns, so past a directory written for an older set it would bind main's
    new mark to the directory's old permissions, and every later statement would pass
    (``test_every_reader_refuses_a_read_main_has_left``, "moved before open")."""
    await scope(conn, tenant_id)
    row = await first_row(conn, _MainSet, _MAIN_SET, {"t": tenant_id})
    assert row is not None  # one row, whatever is missing
    now = clock()
    state = row.state()
    try:
        fence(row.mark(), state, now=now)
    except MainMoved as moved:
        raise await _refused(conn, tenant_id, moved, row.age(), now) from None
    if generation is not None and row.directory_generation != generation:
        raise StaleRead("the directory moved since the audience was built")
    assert state is not None  # the fence let it in
    return state


async def check_release(conn: AsyncConnection, *, clock: Callable[[], datetime]) -> None:
    """Main's facts once more, after the read's last query and before anything it read is
    released: the statement checks the context as every one of the read does, and gives main's
    ``fresh_until``; then the clock. Raises ``MainMoved`` when main's mark moved or its facts
    lapsed before this check, or the context has no mark of main's. With the audience worked
    out again after it (``read_for``), this is the read's last check."""
    row = await first_row(
        conn, _Release, "SELECT bound, fresh_until FROM data.ctx_main_fresh_until()", {}
    )
    assert row is not None  # the function returns one row
    now = clock()
    if not row.bound:
        raise MainMoved("no_mark")
    if not facts_usable(True, row.fresh_until, now):
        raise MainMoved("lapsed")


async def check_directory(
    engine: AsyncEngine, tenant_id: TenantId, *, clock: Callable[[], datetime]
) -> None:
    """Raise ``MainMoved`` unless the workspace's directory holds main's facts as they stand
    and they are usable now: for a place the directory has no audience for, which reads
    nothing only when the directory is current. ``AccessPolicyUnreadable`` as ``main_set``."""
    async with stale_reads(), engine.begin() as conn:
        await main_set(conn, tenant_id, generation=None, clock=clock)


#: Each input of who may read what that a read's release works out again, as ``read_for``'s
#: list names them: a change of any of them committed after a read opens and before its last
#: check refuses the read. A test changes each one there
#: (``test_a_change_of_any_input_between_open_and_release_refuses_the_read``).
RELEASE_INPUTS: tuple[str, ...] = (
    "directory",
    "main_mark",
    "main_withdrawal",
    "main_freshness",
    "channel_rules",
    "own_readers",
    "agent_rules",
    "audience_hold",
    "foreign_mark",
    "platform_user",
    "outside_accounts",
    "cli_principals",
    "file_groups",
    "file_reader_lines",
    "file_families",
    "server_history",
    "erasure",
)
#: The workspace's erasure generation, which each purge that asks the copy to take a person
#: out moves up in its own transaction; a workspace without a row is at 0.
_ERASURES = (
    "SELECT coalesce((SELECT generation FROM data.erasure_generations WHERE tenant_id = :t), 0) "
    "AS generation"
)


class _Decision(NamedTuple):
    """Who may read what, worked out on the read's own connection: the audience narrowed by
    main's per-room rule, and the identity facts of everyone it decides for."""

    audience: AudienceContext
    facts: IdentityFacts

    def reads_within(self, other: _Decision) -> bool:
        """Whether ``other`` may read all this decision let in to."""
        return self.audience.reads_within(other.audience) and self.facts.grants_within(other.facts)


class _Erasures(BaseModel):
    model_config = ConfigDict(frozen=True)

    generation: int


async def _erasures(conn: AsyncConnection, tenant_id: TenantId) -> int:
    await scope(conn, tenant_id)
    found = await first_row(conn, _Erasures, _ERASURES, {"t": tenant_id})
    assert found is not None  # one row
    return found.generation


async def _decided(
    conn: AsyncConnection, audience: AudienceContext, clock: Callable[[], datetime]
) -> _Decision:
    """The decision for ``audience`` now: narrowed by main's per-room rule, as it is when it
    carries none, then the facts of each person it decides for, in one statement."""
    rule = audience.room_rule
    narrowed = audience if rule is None else audience.narrowed(await rule(conn, clock()))
    facts = await load_identity_facts(conn, narrowed.tenant_id, narrowed.people())
    return _Decision(narrowed, facts)


@asynccontextmanager
async def read_for(
    conn: AsyncConnection, audience: AudienceContext, *, clock: Callable[[], datetime]
) -> AsyncGenerator[Opened]:
    """Read as ``audience`` inside the block, in this transaction, and decide again when the
    block ends without raising, before what it read leaves the read. The block gets the facts
    the read was decided with and the epochs its context was opened at (``Opened``).

    Opens only under ``main_set``, whose check is a safety check (see there); then main's
    per-room rule, when the audience carries one, is read on this connection, just before what
    it may see is worked out, and the context is bound to main's mark and the audience's
    directory generation, so a move of either makes any statement of the read raise. The
    last check runs after the block's last statement, ``return`` included: main's facts
    (``check_release``), then, back at the login's own role, the whole decision again, by the
    function that made it at the open (``_decided``): the audience's ``rebuild``, the way its
    caller first built it (the audience as given when it has none), narrowed by its own
    per-room rule read on this connection, with the identity facts of everyone it decides for.
    It raises ``StaleRead`` unless that may read all the read was let in to
    (``AudienceContext.reads_within``, ``IdentityFacts.grants_within``), and then unless the
    workspace's erasure generation is the one taken at the open. Nothing reads or decides after
    that before the clock: the commit that carries the receipt checks the call's deadline.

    A loss of permission to read content that Daimon recorded before the last check of an
    answer begins is honoured. One recorded while that check runs, or after it, does not
    recall that one answer. Whether a caller may use the tool at all (its key, the agent's tool
    rules, an approval) is decided when the call starts, as for every tool. The call's deadline
    covers each answer that shows stored content and each change to it: such an answer is
    given only if its last check began before the deadline, 15 seconds for a read or a search,
    25 for anything else (the receipt's ``Deadline``, checked at the commit that carries it).
    A notebook's take-down may finish after the call (``test_deadline_commits``). The losses
    honoured include a ``channel_rules`` change, an unlink, a group or reader line removed,
    server history switch turned off, and the person marked as another organisation's. What
    the copy holds (a message deleted, a day hidden, a room the copy can no longer read) is
    as of the statement that read it.

    What decides who reads which room, and what holds it to the read (``RELEASE_INPUTS``):

    - Discord's rooms, members and permissions, through the directory: a publication moves
      the directory generation, which every statement checks.
    - Main's room facts and the role lists behind them: moving them moves main's mark or
      withdrawal count, which every statement checks; their freshness is checked at the open
      and at the release.
    - Main's per-room rule (``channel_rules``, readers ``own`` among them, ``agent_rules`` with
      the executing agent, the audience hold) and server history switch (``server_history``): a
      change moves nothing a statement checks; the release reads each again in the rebuild.
      ``category_rules`` limit who may write in a room, not who reads it, so no read reads
      them.
    - The asker, the place and whether a thread is public: the turn's recorded origin, fixed
      for the turn. A thread made private later has fewer readers, all of whom read its room.
    - The caller's signed claims (who it is, its session, a hold): fixed for the call, as for
      a live read in the same call. The stored facts about the caller that can change
      (``foreign_mark``, ``platform_user``): read again by the caller's build at the open, and
      by the rebuild at the release.
    - A day hidden by a mark, or a room not yet open: each statement's row policy.
    - A person's whole identity (``outside_accounts``, ``cli_principals``) and the workspace
      file's head (``file_groups``, ``file_reader_lines``, ``file_families``): read in one
      statement at the open and again in the release's decision.
    - A day an erased account's waiting request withholds (``erasure``): each statement's
      row policy; and the workspace's erasure generation, taken at the open and again at the
      release, just after the release's decision, so a request committed while the read runs
      refuses it, whether or not the worker has taken the person out by then."""
    erasures = await _erasures(conn, audience.tenant_id)
    state = await main_set(conn, audience.tenant_id, generation=audience.generation, clock=clock)
    decision = await _decided(conn, audience, clock)
    facts = decision.facts
    whole = facts.widened(decision.audience)
    epochs = Epochs(await content_epoch(conn, audience.tenant_id), audience.generation)
    readers = None if whole.room_readers is None else [r.held for r in whole.room_readers]
    visible = await visible_to(conn, whole.tenant_id, whole.held, with_readers=readers)
    # A direct chat with the bot is never copied, so never missing from the copy.
    readable = decision.audience.readable_rooms()
    await open_read(
        conn,
        tenant_id=audience.tenant_id,
        visible=visible,
        epochs=epochs,
        main=state,
        rooms=readable - await direct_chats(conn, audience.tenant_id, readable),
    )
    yield Opened(facts, epochs)
    await check_release(conn, clock=clock)
    await conn.execute(text("RESET ROLE"))
    again = audience if audience.rebuild is None else await audience.rebuild(conn)
    if again is None or not decision.reads_within(await _decided(conn, again, clock)):
        raise StaleRead("worked out again, the audience no longer reads all the read was let in to")
    if await _erasures(conn, audience.tenant_id) != erasures:
        raise StaleRead("an account was erased while the read ran")


_HOLD_SOURCE = text("SELECT 1 FROM data.sources WHERE tenant_id = :t AND id = :s FOR SHARE")
_HOLD_DIRECTORY = text("SELECT 1 FROM public.dir_generations WHERE tenant_id = :t FOR SHARE")


@dataclass(frozen=True, slots=True)
class Coverage:
    """What is missing from what this read's audience may read, as yes-or-no answers, never a
    name or a count, and about no room outside the audience: some of it is still being
    copied (`copying`), some could not be copied for want of access (`cannot`), some is
    hidden for now by a mark or by its parent (`hidden`), some is not in the copy for a cause
    the copy has no answer for yet (`absent`)."""

    copying: bool = False
    cannot: bool = False
    hidden: bool = False
    absent: bool = False

    def with_(self, other: Coverage) -> Coverage:
        """What either answer says is missing. A read runs under read committed, so a room
        that finishes between its content query and its final coverage query is in the
        content of neither: the answer from before the first query keeps its say, and the
        notice is a limit of this read, not a claim about the copy now."""
        return Coverage(
            self.copying or other.copying,
            self.cannot or other.cannot,
            self.hidden or other.hidden,
            self.absent or other.absent,
        )


class _Coverage(BaseModel):
    model_config = ConfigDict(frozen=True)

    copying: bool
    cannot: bool
    hidden: bool
    absent: bool


#: Hidden also where a room of the audience holds a day an erased account's request withholds
#: (`data.erasure_hides`): the place's answer, whatever the read looks for.
_COVERAGE = (
    "SELECT c.copying, c.cannot, c.hidden OR data.erasure_hides() AS hidden, c.absent "
    "FROM data.coverage() AS c"
)


async def coverage(conn: AsyncConnection) -> Coverage:
    """The coverage of the audience whose context this transaction holds (`read_for`).
    `data.coverage()` reads the rooms from the context row, which the same epoch, directory
    generation and main's mark guard as the content, and takes none from the caller."""
    rows = await all_rows(conn, _Coverage, _COVERAGE, {})
    row = rows[0]
    return Coverage(row.copying, row.cannot, row.hidden, row.absent)


async def hold_readers(conn: AsyncConnection, tenant_id: TenantId, *, source_id: SourceId) -> bool:
    """Hold what says who may read a record of ``source_id`` until the transaction ends.

    Takes the source's row (its publication and state) and the workspace's directory
    generation row for share, so neither a source's retirement nor a directory publication can
    commit before this transaction does. Share locks never wait on each other, so two changes
    never wait on one another here, and a read takes no lock at all. The content epoch is
    neither held nor moved: a change that does not alter who may read leaves every reader's
    context valid. Call it after locking the record the transaction changes and before
    deciding again with ``read_for``: record, source, then directory, the order the writers
    that move them take.

    False when there is nothing to hold, so nothing may be decided as held: the source is
    gone, or the workspace has no generation row, which only a directory the store's login
    never published lacks."""
    await scope(conn, tenant_id)
    source = (await conn.execute(_HOLD_SOURCE, {"t": tenant_id, "s": source_id})).first()
    directory = (await conn.execute(_HOLD_DIRECTORY, {"t": tenant_id})).first()
    return source is not None and directory is not None


def is_stale(exc: BaseException) -> bool:
    """Whether a database error is the read context's ``DA001`` (stale) or ``DA003`` (main's
    facts moved)."""
    return sql_state(exc) in (STALE_STATE, MAIN_MOVED_STATE)


async def check_read_context(conn: AsyncConnection) -> None:
    """Raise, as a read through the views does, where this transaction's read context has gone
    stale since it was opened (``stale_reads`` turns it into ``StaleRead``); nothing where it
    holds. It checks the context as it stands and never opens another. A check mid-read, never
    the release (``check_release``)."""
    await conn.execute(text("SELECT data.ctx_workspace()"))


@asynccontextmanager
async def stale_reads() -> AsyncGenerator[None]:
    """Turn a stale read context raised inside the block into ``StaleRead``, and main's facts
    moved under it (``DA003``) into ``MainMoved``. Put it outside the transaction, so the
    transaction has rolled back when it is raised."""
    try:
        yield
    except DBAPIError as exc:
        if sql_state(exc) == MAIN_MOVED_STATE:
            raise MainMoved("moved") from exc
        if is_stale(exc):
            raise StaleRead("the read context went stale") from exc
        raise
