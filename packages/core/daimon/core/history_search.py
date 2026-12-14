"""Search and open the copied chat, meetings, company posts and Drive files for a verified place:
the history tools' one path.

Every read starts from the call's verified place (`daimon.core.call_place.CallPlace`) and
the one place decision (`daimon.core.place_audience.place_decision`), and runs through the
history store's read functions as the `reader` login (`history.search`, `history.release`
and their siblings), which check each row against the decision's rooms and thread rule
inside the database. Nothing here reads a table, and nothing here judges a room.

A search ranks windows (a room's messages in a two-hour bucket, a part of a meeting of a
recorder collection that a Space opens here, `Audience.shares`, or a public post of the
workspace's company page, which every place may find) by their words and, when
the asker has a way to compute meaning (`Asking.meaning`), by the nearness of their meaning
to the query's, fused into one order inside the store (`history.search`). A reading lists a
place's messages oldest or newest first (`read_messages`); a status says how fresh the copy
of each room the place may read is (`copy_status`). What a person sees is released in a
second step: each window and message is checked as it
is now, the receipt is written, and the text shown is the text just checked. A copied
message shows as it is only while the copy worker has read it again from Discord within a
bound (`HistorySearchSettings`); an older one is first confirmed with Discord
(`DiscordCheck`, a few reads and a few seconds per call) and left out if it is gone,
changed, or could not be checked. A room Discord refuses during those checks shows nothing
in that answer. The place is decided again after the checks, and once more just before the
release commits, under the access policy's write fence (`_released`, which says what that
fences and what it does not). An opened window comes in parts (`OPEN_PAGE`), each confirmed
on its own, so a long one is read to its end over several calls.

A Drive file shows only once it has been opened in Drive just now, as the person it is shown
for, within what the place reaches in the store: a file under a folder a Space opens here
that is shared with everyone in the workspace, and in the person's own place, as a member of
a Space whose Drive personal access is on (`Audience.personal_drive`), a file of any copied
folder shared with them by name. Without it their own place opens only the shared files of
their Spaces' folders, as a room does (`_drive_pick_own`). Before release, the files of the
ranked parts the place reaches (`drive_pick`) are opened as the person, all at once, under
one deadline (`Asking.live_budget`, at most `Asking.live_checks` checks); the release takes
only the files every check opened, and checks what the place reaches again in its own
transaction, by the same Drive rule as the selection (`_drive_pick`), on the place's last
decision. A failure, a timeout or a person Daimon cannot open Drive as
(`history_copy.drive_person`) shows no Drive file. In a room the check is made as the person
asking, for the files shared with everyone, and only while the folder's copy is fresh and
the file's sharing was read recently (the store's `_drive_may`).

A person's own meetings work the same way, in the same check: in their own place, a copied
meeting the recorder lists them among, from any copied collection, shows only once the
recorder opened it just now as them (`meeting_pick`, `RecorderCheck`,
`history_copy.recorder_person`). A meeting of a collection a Space opens here needs no
check, as before. No person has their own recorder sign-in yet, so none shows that way.

Where the place may not show everything the person could read in their own place (a DM
with Daimon), the answer says that something was held back (`Found.held_back`), never what
or how much. For Drive that is said only when a file the person's own place finds, and this
place does not, opened in Drive as the person in the same live check, and never for a
person whose own place has no Drive personal access, asked again after the check; for a
person's own
meeting, when the recorder opened it as them in that check. A meeting of a collection the
person's own Spaces hold and this place's do not needs no check.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal, Protocol

from daimon.core.call_place import CallPlace
from daimon.core.history_copy import (
    POSTS_UNIT,
    PersonDrive,
    PersonRecorder,
    drive_person,
    recorder_person,
)
from daimon.core.place_audience import PlaceDecision, place_decision
from daimon.core.session_fence_retry import FenceUnavailable
from daimon.core.spaces import Audience
from daimon.core.stores.access_policy import lock_policy_writes_shared
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

SCHEMA: Final = "history"
MEETINGS_UNIT: Final = "meetings:"
"""How the store names a recorder collection's copy: this and the collection's id."""
DRIVE_UNIT: Final = "drive:"
"""How the store names the copy of a Drive folder a Space holds: this and the folder's id."""
CHECK_PAGE: Final = 100
"""The messages one Discord read returns at most."""
OPEN_PAGE: Final = 200
"""The messages one part of an opened window holds at most."""

Connect = Callable[[], AbstractAsyncContextManager[AsyncConnection]]
"""A connection of the `reader` login inside a transaction of its own."""
Meaning = Callable[[str], Awaitable[Sequence[float] | None]]
"""A search's words as a meaning vector (`history_meaning.Embedder.query`), or None."""


CheckFailed = Literal["denied", "limited", "failed"]
"""Why a read of Discord returned no messages: Daimon may not read the channel (or it is
gone), Discord asks Daimon to wait, or anything else."""


class DiscordCheck(Protocol):
    """Discord as it is now, for the release's check of older messages."""

    async def __call__(
        self, channel_id: str, after: str, /
    ) -> Sequence[tuple[str, datetime | None]] | CheckFailed:
        """Up to `CHECK_PAGE` messages of the channel with ids after `after`, each as its id
        and its edit time, or why there are none."""
        ...


class DriveCheck(Protocol):
    """Drive as it is now, for the live check of a stored file."""

    async def __call__(self, person: PersonDrive, file_id: str, /) -> bool:
        """Whether Drive opens the file for the person now and it is not in the trash. Any
        failure, and a token past its expiry, is False; never raises."""
        ...


class RecorderCheck(Protocol):
    """The meeting recorder as it is now, for the live check of a person's own meeting."""

    async def __call__(self, person: PersonRecorder, meeting_id: str, /) -> bool:
        """Whether the recorder opens the meeting for the person now. Any failure, and a
        token past its expiry, is False; never raises."""
        ...


MEETING_OPENED: Final = "meeting:"
"""How the live check names a meeting it opened (`meeting:<id>`), beside Drive file ids."""


class PlaceUnknown(Exception):
    """Daimon cannot tell now who can read the place, so it shows nothing there."""


@dataclass(frozen=True)
class Filters:
    """The search's own narrowing, within what the place may show."""

    room: tuple[str, ...] = ()
    """One room, by its Discord id: of these, the first a place reads (rooms may share a
    name). Empty for every room."""
    author: str | None = None
    """Only windows holding a message by this Discord user id."""
    since: datetime | None = None
    until: datetime | None = None


@dataclass(frozen=True)
class Message:
    """One released message, as the store holds it now."""

    window: uuid.UUID
    id: str
    unit: str
    """The room whose readers decide who may read it, by its history key: the room itself,
    or a thread's room."""
    room: str
    """Where it was said, by its history key: the room, or a thread under it."""
    thread: str | None
    sent_at: datetime
    author: str
    bot: bool
    text: str
    edited_at: datetime | None
    files: tuple[str, ...]
    matched: bool
    """It holds one of the query's words."""

    @property
    def server(self) -> str:
        return self.room.split(":")[1]

    @property
    def channel(self) -> str:
        return self.room.rsplit(":", 1)[1]


@dataclass(frozen=True)
class MeetingPart:
    """One released part of a copied meeting, as the store holds it now."""

    window: uuid.UUID
    meeting: str
    """The recorder's id of the meeting."""
    collection: str
    """The recorder collection that opens it here."""
    title: str
    at: datetime
    text: str
    """Its lines, each as "speaker: text"; notes have no speaker."""
    matched: bool


@dataclass(frozen=True)
class PostPart:
    """One released public post of the company page, as the store holds it now."""

    window: uuid.UUID
    post: str
    """LinkedIn's id of the post (`urn:li:share:<number>` or `urn:li:ugcPost:<number>`)."""
    title: str
    """The title of the article it shares; empty when it shares none."""
    at: datetime
    """When it was published."""
    text: str
    matched: bool

    @property
    def link(self) -> str:
        """Opens the post on LinkedIn."""
        return f"https://www.linkedin.com/feed/update/{self.post}/"


@dataclass(frozen=True)
class DrivePart:
    """One released part of a copied Drive file, opened in Drive as the person just now."""

    window: uuid.UUID
    file: str
    """Drive's id of the file."""
    name: str
    at: datetime
    """When it was last changed."""
    text: str
    matched: bool

    @property
    def link(self) -> str:
        """Opens the file in Drive."""
        return f"https://drive.google.com/open?id={self.file}"


@dataclass(frozen=True)
class Found:
    """What may be shown, window by window in rank order, and what the answer must say."""

    windows: tuple[tuple[Message, ...], ...] = ()
    meetings: tuple[MeetingPart, ...] = ()
    """Parts of meetings, in rank order among themselves."""
    posts: tuple[PostPart, ...] = ()
    """Company posts, in rank order among themselves."""
    drive: tuple[DrivePart, ...] = ()
    """Parts of Drive files, in rank order among themselves."""
    held_back: bool = False
    """The person's own place would show a match this place may not."""
    waiting: bool = False
    """A room this place may read is still being copied or refreshed."""
    unconfirmed: bool = False
    """Some older messages were left out: Discord did not confirm them as they are."""
    lost: bool = False
    """A room was left out whole: Discord refused Daimon its messages just now."""
    more_after: str | None = None
    """An opened window or a reading goes on past this part: the next part starts after
    this id."""
    listed: tuple[Message, ...] = ()
    """A reading's messages, in the order it asked for."""


@dataclass(frozen=True)
class Reading:
    """What a reading lists, within what the place may show."""

    room: tuple[str, ...] = ()
    """One room, by its Discord id, as `Filters.room`. Empty for every room."""
    thread: str | None = None
    """One thread, by its Discord id."""
    people: tuple[str, ...] = ()
    """Only messages by these Discord user ids."""
    words: str | None = None
    """Only messages with any of these words."""
    since: datetime | None = None
    until: datetime | None = None
    newest_first: bool = False


CopyState = Literal[
    "shown", "copying", "stale", "unreadable", "gone", "not_copied", "sign_in", "two_pages"
]


@dataclass(frozen=True)
class RoomCopy:
    """How the copy of one room the place may read stands now."""

    room: str
    """The room, by its history key."""
    state: CopyState
    """`shown`: searched now; `copying`: its first copy is under way; `stale`: being
    brought up to date; `unreadable`: Daimon can't read it now; `gone`: deleted;
    `not_copied`: nothing copied yet; `sign_in` (a meeting collection, the company posts, a
    Drive folder): copying stopped because the recorder's sign-in, the company page's key or
    the workspace's Drive reader needs connecting again; `two_pages` (the company posts):
    nothing is copied because the workspace holds keys for two company pages."""
    copied_at: datetime | None
    """Its copy is complete up to this time."""
    since: datetime | None
    """When its first copied message was sent."""
    name: str | None = None
    """A recorder collection's name, as the recorder last listed it."""

    @property
    def channel(self) -> str:
        return self.room.rsplit(":", 1)[1]

    @property
    def meetings(self) -> bool:
        """A recorder collection a Space opens here, not a room."""
        return self.room.startswith(MEETINGS_UNIT)

    @property
    def posts(self) -> bool:
        """The company page's posts, not a room."""
        return self.room == POSTS_UNIT

    @property
    def drive(self) -> bool:
        """A Drive folder a Space opens here, not a room."""
        return self.room.startswith(DRIVE_UNIT)


@dataclass(frozen=True)
class Asking:
    """Who asks where, and how the release checks what it shows."""

    sessions: async_sessionmaker[AsyncSession]
    """Daimon's own database, for the place decision."""
    connect: Connect
    place: CallPlace
    tool: str
    check: DiscordCheck | None
    within: timedelta
    checks: int
    """Most Discord reads for one call."""
    schema: str = SCHEMA
    budget: timedelta = timedelta(seconds=5)
    """Most time the checks with Discord take in one call; what is unchecked then is left
    out."""
    meaning: Meaning | None = None
    """Computes a search's meaning; None ranks by words alone and sends nothing."""
    drive: DriveCheck | None = None
    """Opens a Drive file as a person, for the live check; None shows no Drive file."""
    recorder: RecorderCheck | None = None
    """Opens a meeting at the recorder as a person, for the live check; None shows none of
    a person's own meetings."""
    live_budget: timedelta = timedelta(seconds=3)
    """Most time the live check takes in one call, Drive and the recorder at once; what is
    not opened by then is left out."""
    live_checks: int = 20
    """Most Drive files and meetings one call opens; the rest are left out."""


@dataclass(frozen=True)
class _People:
    """Whom a Drive file or one of the person's own meetings is shown for, and how they are
    opened: the person asking, or no one (none shows)."""

    keys: tuple[str, ...] = ()
    """As the copy names a person (`email::<address>`): in a file's grants, among a
    meeting's people."""
    ways: tuple[PersonDrive, ...] = ()
    """Into Drive."""
    recorder: tuple[PersonRecorder, ...] = ()
    """Into the meeting recorder."""


async def search(ask: Asking, query: str, filters: Filters, *, limit: int) -> Found:
    """The windows matching `query` that the place may show, best first, released."""
    decision = await _decided(ask.sessions, ask.place)
    audience = decision.audience
    own = await _own_audience(ask)
    tenant = ask.place.tenant_id
    room = _room_key(filters.room, audience, own)
    if filters.room and room is None:
        return Found()  # a room neither place reads
    words = {
        "q": query,
        "room": room,
        "author": filters.author,
        "since": filters.since,
        "until": filters.until,
    }
    # The words leave Daimon only when the place may read some room or meeting; elsewhere
    # the company posts are found by their words alone.
    people = await _people(ask)
    vector = None
    reaches = audience.chat_rooms or _meetings(audience) or people.keys
    if ask.meaning is not None and reaches and query.strip():
        vector = await ask.meaning(query)
    async with ask.connect() as conn:
        await _scope(conn, tenant)
        rows = await conn.execute(
            text(
                f"SELECT part_id FROM {ask.schema}.search(CAST(:t AS uuid), CAST(:rooms AS text[]),"
                " CAST(:threads AS text[]), :q, CAST(:vector AS real[]), :room, :author, :since,"
                " :until, :n, CAST(:meetings AS text[]), CAST(:folders AS text[]),"
                " CAST(:people AS text[]), :own) ORDER BY rank"
            ),
            {
                **_where(tenant, audience),
                **words,
                "vector": vector,
                "n": limit,
                "meetings": _documents(audience),
                **_drive_where(audience, people),
            },
        )
        windows = [row[0] for row in rows]
        waiting = await _scalar(
            conn,
            f"SELECT {ask.schema}.waiting(CAST(:t AS uuid), CAST(:rooms AS text[]))",
            _where(tenant, audience),
        )
        held_back = own is not None and await _scalar(
            conn,
            f"SELECT {ask.schema}.withheld(CAST(:t AS uuid), CAST(:rooms AS text[]),"
            " CAST(:threads AS text[]), CAST(:wide_rooms AS text[]),"
            " CAST(:wide_threads AS text[]), :q, :room, :author, :since, :until)",
            {
                **_where(tenant, audience),
                "wide_rooms": list(own.chat_rooms),
                "wide_threads": own.threads_arg(),
                **words,
            },
        )
        # The Drive files and the person's own meetings their own place finds and this one
        # does not: a notice only once the live check opens one of them as the person,
        # below. A meeting their own Spaces hold needs no check.
        withheld: list[str] = []
        if own is not None and not held_back and room is None and filters.author is None:
            rows = await conn.execute(
                text(
                    f"SELECT meeting, live FROM {ask.schema}.meetings_withheld(CAST(:t AS uuid),"
                    " :q, :since, :until, CAST(:meetings AS text[]), CAST(:people AS text[]),"
                    " :own, CAST(:wide_meetings AS text[]), CAST(:people AS text[]), :n)"
                ),
                {
                    "t": tenant,
                    **words,
                    **_drive_where(audience, people),
                    "meetings": _meetings(audience),
                    "wide_meetings": _meetings(own),
                    "n": ask.live_checks,
                },
            )
            found_meetings = [(str(row.meeting), bool(row.live)) for row in rows]
            held_back = any(not live for _, live in found_meetings)
            withheld = [MEETING_OPENED + m for m, live in found_meetings if live]
        # The store's own-place reach counts files shared by name; without Drive personal
        # access the person's own place does not show them, so no Drive file makes a notice.
        if (
            own is not None
            and own.personal_drive
            and not held_back
            and room is None
            and filters.author is None
        ):
            rows = await conn.execute(
                text(
                    f"SELECT file FROM {ask.schema}.drive_withheld(CAST(:t AS uuid), :q, :since,"
                    " :until, CAST(:folders AS text[]), CAST(:people AS text[]), :own,"
                    " CAST(:wide_folders AS text[]), CAST(:people AS text[]), :n)"
                ),
                {
                    "t": tenant,
                    **words,
                    **_drive_where(audience, people),
                    "wide_folders": _folders(own),
                    "n": ask.live_checks,
                },
            )
            withheld = [str(row.file) for row in rows] + withheld
    async with ask.connect() as conn:
        await _scope(conn, tenant)
        candidates = await _candidates(
            conn,
            f"{ask.schema}.candidates(CAST(:t AS uuid), CAST(:parts AS uuid[]),"
            " CAST(:rooms AS text[]), CAST(:threads AS text[]), :within, NULL, NULL)",
            {**_where(tenant, audience), "parts": windows, "within": ask.within},
        )
    found = await _release(
        ask, decision, windows, query, candidates, people=people, withheld=withheld
    )
    return replace(found, held_back=bool(held_back) or found.held_back, waiting=bool(waiting))


async def open_window(ask: Asking, window: uuid.UUID, *, after: str | None = None) -> Found:
    """One part of a window: its messages the place may show now with ids after `after`, at
    most `OPEN_PAGE`, and where the next part starts (`Found.more_after`)."""
    first = await _decided(ask.sessions, ask.place)
    after = after or "0"
    async with ask.connect() as conn:
        await _scope(conn, ask.place.tenant_id)
        candidates = await _candidates(
            conn,
            f"{ask.schema}.candidates(CAST(:t AS uuid), CAST(:parts AS uuid[]),"
            " CAST(:rooms AS text[]), CAST(:threads AS text[]), :within, :after, :n)",
            {
                **_where(ask.place.tenant_id, first.audience),
                "parts": [window],
                "within": ask.within,
                "after": after,
                "n": OPEN_PAGE + 1,
            },
        )
    people = await _people(ask)
    return await _release(
        ask, first, [window], "", candidates, after=after, page=OPEN_PAGE, people=people
    )


async def read_messages(
    ask: Asking, reading: Reading, *, limit: int, after: str | None = None
) -> Found:
    """The place's messages, oldest first or newest first, past the message `after`, at most
    `limit` (up to `OPEN_PAGE`), and where the next part starts (`Found.more_after`). Each
    is released as a search's are."""
    first = await _decided(ask.sessions, ask.place)
    audience = first.audience
    page = max(1, min(limit, OPEN_PAGE))
    own = await _own_audience(ask) if reading.room else None
    room = _room_key(reading.room, audience)
    if reading.room and room is None:
        return Found(held_back=_room_key(reading.room, own) is not None)
    prefix = next(iter(audience.chat_rooms), "").rpartition(":")[0]
    if not prefix:
        return Found()
    async with ask.connect() as conn:
        await _scope(conn, ask.place.tenant_id)
        candidates = await _candidates(
            conn,
            f"{ask.schema}.listing(CAST(:t AS uuid), CAST(:rooms AS text[]),"
            " CAST(:threads AS text[]), :room, :thread, CAST(:people AS text[]), :words,"
            " :since, :until, :within, :after, :newest, :n)",
            {
                **_where(ask.place.tenant_id, audience),
                "room": room,
                "thread": None if reading.thread is None else f"{prefix}:{reading.thread}",
                "people": list(reading.people) or None,
                "words": (reading.words or "").strip() or None,
                "since": reading.since,
                "until": reading.until,
                "within": ask.within,
                "after": after,
                "newest": reading.newest_first,
                "n": page + 1,
            },
        )
    windows = [w for w in dict.fromkeys(c.window for c in candidates[:page]) if w is not None]
    found = await _release(
        ask, first, windows, reading.words or "", candidates, after=after, page=page, by_id=True
    )
    order = {c.id: i for i, c in enumerate(candidates)}
    listed = sorted((m for w in found.windows for m in w), key=lambda m: order[m.id])
    return replace(found, windows=(), listed=tuple(listed))


async def copy_status(ask: Asking) -> tuple[RoomCopy, ...]:
    """How the copy of each room the place may read stands, of each recorder collection and
    Drive folder a Space opens here (`RoomCopy.meetings`, `RoomCopy.drive`), and of the
    company posts (`RoomCopy.posts`) unless nothing of them was ever copied or noted, and of
    no other. The place
    is decided again after the read, under the access policy's write fence, as a release's
    last decision is (`_released`)."""
    tenant = ask.place.tenant_id
    busy = False
    decision = await _decided(ask.sessions, ask.place)
    for _ in range(_ATTEMPTS):
        async with ask.connect() as conn:
            await _scope(conn, tenant)
            rows = (
                await conn.execute(
                    text(
                        "SELECT unit, state, copied_at, first_id, name FROM"
                        f" {ask.schema}.status(CAST(:t AS uuid), CAST(:rooms AS text[]),"
                        " CAST(:meetings AS text[]), CAST(:folders AS text[]))"
                    ),
                    {
                        **_where(tenant, decision.audience),
                        "meetings": _documents(decision.audience),
                        "folders": _folders(decision.audience),
                    },
                )
            ).all()
        async with ask.sessions() as fence:
            try:
                await lock_policy_writes_shared(fence, tenant_id=tenant)
            except FenceUnavailable:
                busy = True
                await _pause()
                decision = await _decided(ask.sessions, ask.place)
                continue
            last = await _decided(ask.sessions, ask.place)
        if _basis(last) == _basis(decision):
            return tuple(
                RoomCopy(unit, state, copied_at, None if first is None else _sent(first), name)
                for unit, state, copied_at, first, name in rows
                if not (unit == POSTS_UNIT and state == "not_copied")
            )
        decision, busy = last, False
    raise Busy if busy else PlaceUnknown


def _sent(message_id: str) -> datetime:
    """When a Discord message was sent, from its id."""
    return datetime.fromtimestamp(((int(message_id) >> 22) + 1420070400000) / 1000, UTC)


async def _decided(sessions: async_sessionmaker[AsyncSession], place: CallPlace) -> PlaceDecision:
    decision = await place_decision(sessions, place)
    if decision.audience.place == "unknown":
        raise PlaceUnknown
    return decision


async def _own_audience(ask: Asking) -> Audience | None:
    """What the person could read in their own place, where it is not this one: the same
    decision, asked for a DM with Daimon on Discord in the same workspace (the place a
    private answer runs in). None in their own place, or when it decides nothing."""
    place = ask.place
    if not place.hide_personal:
        return None
    own = CallPlace(
        place.tenant_id,
        "turn",
        "discord",
        "dm",
        place.person,
        place.asker_user_id if place.platform == "discord" else None,
        None,
    )
    audience = (await place_decision(ask.sessions, own)).audience
    return audience if audience.place == "private" else None


async def _candidates(conn: AsyncConnection, call: str, params: dict[str, Any]) -> list[_Stale]:
    """The messages a read function lists (`candidates`, `listing`), in its order."""
    return [
        _Stale(str(unit), str(room), str(msg_id), int(stamp), edited_at, bool(seen), window)
        for window, unit, room, msg_id, stamp, edited_at, seen in await conn.execute(
            text(f"SELECT part_id, unit, room, id, stamp, edited_at, seen FROM {call}"), params
        )
    ]


async def _release(
    ask: Asking,
    first: PlaceDecision,
    windows: list[uuid.UUID],
    query: str,
    candidates: Sequence[_Stale],
    *,
    after: str | None = None,
    page: int | None = None,
    by_id: bool = False,
    people: _People | None = None,
    withheld: Sequence[str] = (),
) -> Found:
    """Confirm older messages with Discord, open the Drive files and the person's own
    meetings as `people`, decide the place again, and release.

    `withheld` are Drive files and meetings (`meeting:<id>`) the person's own place finds
    and this one does not; they are opened in the same live check, after the windows' own,
    within the same time and count, and the answer says something was held back only when
    one of them opened.

    `candidates` are what `first` lists, in the reading's order: every message of the
    windows, or for a part (`page`) at most `page` of them past `after`, one more telling
    whether the reading goes on. A part ends before the first older message this call could
    not ask Discord about, so the next part starts there. Once Discord was asked, which
    takes time, the place is decided again, and the release takes that decision's rooms
    and thread rule (`_released`). A part of a window releases its messages up to the last
    listed (`through`); a reading (`by_id`) releases the messages listed and no other, and
    no Drive file."""
    more = page is not None and len(candidates) > page
    candidates = list(candidates[:page])
    people = people or _People()
    opened = set[str]() if by_id else await _open_live(ask, first, windows, people, withheld)
    checked = await _confirm(ask, [c for c in candidates if not c.seen])
    stop = next((i for i, c in enumerate(candidates) if checked.unasked(c)), None)
    if page is not None and stop:
        # The part ends where the checks stopped; the next starts there. With nothing
        # before that point, what is unchecked is left out so the reading moves on.
        candidates, more = candidates[:stop], True
    last = candidates[-1].id if candidates else after
    through = last if page is not None and not by_id else None
    ids = [c.id for c in candidates] if by_id else None
    asked = checked.asked or bool(opened)
    behind = opened.intersection(withheld)
    opened = opened.difference(withheld)  # never released here
    decision = await place_decision(ask.sessions, ask.place) if asked else first
    busy = False
    for _ in range(_ATTEMPTS):
        try:
            found = await _released(
                ask,
                decision,
                windows,
                query,
                candidates,
                checked,
                after,
                through,
                ids,
                drive=(people, opened),
            )
        except _MovedOn as moved:
            decision, busy = moved.decision, False
            continue
        except _Narrowed as narrowed:
            opened -= narrowed.files
            continue
        except _Busy:
            busy = True
            await _pause()
            decision = await place_decision(ask.sessions, ask.place)
            continue
        held_back = await _held_back(ask, behind)
        return replace(found, more_after=last if more else None, held_back=held_back)
    raise Busy if busy else PlaceUnknown


async def _held_back(ask: Asking, behind: set[str]) -> bool:
    """Whether the answer says something was held back, for the `withheld` items the live
    check opened: a meeting the recorder opened as the person, or a Drive file Drive opened
    as them while their own place still has Drive personal access, decided again now (it
    may have ended during the check). The two never depend on each other."""
    if any(item.startswith(MEETING_OPENED) for item in behind):
        return True
    if not behind:
        return False
    own = await _own_audience(ask)
    return own is not None and own.personal_drive


_ATTEMPTS: Final = 3
"""Releases a call tries while the place's decision keeps moving on, or a writer holds what
the release must lock."""
_PAUSE_S: Final = 0.05
"""How long a release waits before trying again after meeting a writer's lock: a copy
worker's write holds its rows for one short transaction."""


async def _pause() -> None:
    await asyncio.sleep(_PAUSE_S)


class Busy(Exception):
    """The copy is being written where the release must read, or the access policy is being
    changed, every time this call tried; nothing is shown this time."""


class _MovedOn(Exception):
    def __init__(self, decision: PlaceDecision) -> None:
        self.decision = decision


class _Narrowed(Exception):
    """The release took Drive files its decision's Drive rule does not reach (`_drive_pick`);
    it is undone and tried again without them."""

    def __init__(self, files: set[str]) -> None:
        self.files = files


class _Busy(Exception):
    pass


async def _released(
    ask: Asking,
    decision: PlaceDecision,
    windows: list[uuid.UUID],
    query: str,
    candidates: Sequence[_Stale],
    checked: _Checked,
    after: str | None,
    through: str | None,
    ids: list[str] | None = None,
    *,
    drive: tuple[_People, set[str]] | None = None,
) -> Found:
    """One release on `decision`. Its boundary is the commit of the reader transaction.

    After `release` ran, and holding its locks, the call takes the access policy's write
    fence shared (`lock_policy_writes_shared`, a try that never waits) in a session of
    Daimon's own database, decides the place last, compares, and commits the reader
    transaction, awaiting nothing else between the compare and that commit; the fence goes
    when its session closes, after the commit. Every policy write takes that fence
    exclusive first, so none lands between the last decision and the commit; while one is
    under way the release is undone and tried again (`_Busy`). A last decision that differs
    from `decision` in its rooms, thread rule, policy revision or facts generation undoes
    the release, receipt and all (`_MovedOn`).

    Not fenced: a change to Daimon's stored Discord facts (or a policy write that does not
    take the fence) that lands between the last decision and the commit. That is the same
    as an answer given just before the change; the next call sees it."""
    audience = decision.audience
    if audience.place == "unknown":
        raise PlaceUnknown
    people, opened = drive or (_People(), set[str]())
    rooms = set(audience.chat_rooms)
    # What the last decision no longer reads, and what Discord refused, is not confirmed.
    shown = {c.id for c in candidates}
    due = [c for c in candidates if not c.seen and c.unit in rooms and c.room not in checked.denied]
    confirmed = [
        c
        for c in checked.confirmed
        if c.id in shown and c.unit in rooms and c.room not in checked.denied
    ]
    tenant = ask.place.tenant_id
    async with ask.connect() as conn:
        await _scope(conn, tenant)
        try:
            rows = (
                await conn.execute(
                    text(
                        f"SELECT * FROM {ask.schema}.release(CAST(:t AS uuid),"
                        " CAST(:account AS uuid), :place, :tool, CAST(:parts AS uuid[]),"
                        " CAST(:rooms AS text[]), CAST(:threads AS text[]), :q, :within,"
                        " CAST(:checked AS text[]), CAST(:stamps AS bigint[]),"
                        " CAST(:denied AS text[]), :after, :through, CAST(:ids AS text[]),"
                        " CAST(:meetings AS text[]), CAST(:folders AS text[]),"
                        " CAST(:people AS text[]), :own, CAST(:opened AS text[]))"
                    ),
                    {
                        **_where(tenant, audience),
                        "parts": windows,
                        "within": ask.within,
                        "account": ask.place.person,
                        "place": _receipt_place(ask.place),
                        "tool": ask.tool,
                        "q": query,
                        "checked": [c.id for c in confirmed],
                        "stamps": [c.stamp for c in confirmed],
                        "denied": sorted(checked.denied),
                        "after": None if ids is not None else after,
                        "through": through,
                        "ids": ids,
                        "meetings": _documents(audience),
                        **_drive_where(audience, people),
                        "opened": sorted(opened),
                    },
                )
            ).all()
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) == _LOCKED:
                raise _Busy from None
            raise
        # The store's release takes one `own` for Drive and the person's meetings; the Drive
        # rule is the selection's, checked again here, after the release's locks.
        taken = {str(row.id) for row in rows if row.origin == "drive"}
        if taken:
            reached = {f for _, f in await _drive_pick(conn, ask, windows, audience, people)}
            if not taken <= reached:
                raise _Narrowed(taken - reached)  # leaving the transaction undoes the release
        async with ask.sessions() as fence:
            try:
                await lock_policy_writes_shared(fence, tenant_id=tenant)
            except FenceUnavailable:
                raise _Busy from None
            last = await place_decision(ask.sessions, ask.place)
            if _basis(last) != _basis(decision):
                raise _MovedOn(last)  # leaving the transaction undoes the release and receipt
            await conn.commit()  # the release's boundary: nothing awaited since the compare
    grouped: dict[uuid.UUID, list[Message]] = {}
    meetings: list[MeetingPart] = []
    posts: list[PostPart] = []
    files: list[DrivePart] = []
    for row in rows:
        if row.origin == "meetings":
            meetings.append(_meeting_part(row))
        elif row.origin == "posts":
            posts.append(_post_part(row))
        elif row.origin == "drive":
            files.append(_drive_part(row))
        else:
            grouped.setdefault(row.part_id, []).append(_message(row))
    return Found(
        tuple(tuple(messages) for messages in grouped.values()),
        meetings=tuple(meetings),
        posts=tuple(posts),
        drive=tuple(files),
        unconfirmed=len(confirmed) < len(due),
        lost=bool(checked.denied & {c.room for c in candidates if c.unit in rooms}),
    )


_LOCKED: Final = "55P03"
"""Postgres's lock_not_available: a writer holds a row the release locks NOWAIT."""


def _basis(decision: PlaceDecision) -> tuple[object, ...]:
    """What a release was decided on: a change to any of it decides again."""
    audience = decision.audience
    return (
        audience.place,
        tuple(audience.chat_rooms),
        tuple(audience.threads_arg()),
        tuple(_meetings(audience)),
        tuple(_folders(audience)),
        audience.own,
        _drive_pick_own(audience),
        decision.policy_rev,
        decision.facts_generation,
    )


@dataclass(frozen=True)
class _Stale:
    """A candidate message, at the stamp a confirmation binds to."""

    unit: str
    room: str
    id: str
    stamp: int
    edited_at: datetime | None
    seen: bool = False
    """The worker read it again within the bound: shown without asking Discord."""
    window: uuid.UUID | None = None


@dataclass
class _Checked:
    """What the checks with Discord found in one call."""

    confirmed: list[_Stale] = field(default_factory=list[_Stale])
    """Messages Discord returned with the same edit time."""
    denied: set[str] = field(default_factory=set[str])
    """Rooms and threads Discord refused: none of it shows in this call."""
    asked: bool = False
    """Discord was asked at all."""
    frontier: dict[str, int] = field(default_factory=dict[str, int])
    """Per room with older messages not yet asked about when the checks ended (the cap,
    the time budget, a rate limit, a failed read), the first of them."""

    def unasked(self, row: _Stale) -> bool:
        """`row` is an older message Discord was not asked about in this call."""
        first = self.frontier.get(row.room)
        return not row.seen and first is not None and int(row.id) >= first


async def _confirm(ask: Asking, stale: Sequence[_Stale]) -> _Checked:
    """The older messages Discord returns now with the same edit time, read room by room
    from the oldest: at most `ask.checks` reads and `ask.budget` in all for the call. A
    room Discord refuses is left out whole; a rate limit ends the checks."""
    found = _Checked()
    if ask.check is None or not stale:
        return found
    with contextlib.suppress(TimeoutError):
        async with asyncio.timeout(ask.budget.total_seconds()):
            await _check_rooms(ask, ask.check, stale, found)
    return found


async def _check_rooms(
    ask: Asking, check: DiscordCheck, stale: Sequence[_Stale], found: _Checked
) -> None:
    by_room: dict[str, list[_Stale]] = {}
    for row in stale:
        by_room.setdefault(row.room, []).append(row)
    for room, rows in by_room.items():
        found.frontier[room] = min(int(r.id) for r in rows)
    calls = 0
    for room, rows in by_room.items():
        pending: list[_Stale] = sorted(rows, key=lambda r: int(r.id))
        while pending and calls < ask.checks:
            calls += 1
            found.asked = True
            got = await check(room.rsplit(":", 1)[1], str(int(pending[0].id) - 1))
            if got == "denied":
                found.denied.add(room)
                found.confirmed = [c for c in found.confirmed if c.room != room]
                found.frontier.pop(room, None)
                break
            if got == "limited":
                return  # Discord asks to wait: no more checks in this call
            if got == "failed":
                break  # this room is not confirmed this time
            live = dict(got)
            top = max(int(i) for i in live) if len(got) >= CHECK_PAGE else None
            reached = [r for r in pending if top is None or int(r.id) <= top]
            found.confirmed += [r for r in reached if r.id in live and live[r.id] == r.edited_at]
            pending = pending[len(reached) :]
            if pending:
                found.frontier[room] = int(pending[0].id)
            else:
                found.frontier.pop(room, None)


def _room_key(channels: tuple[str, ...], *audiences: Audience | None) -> str | None:
    """The history key of the first of the rooms, by their Discord ids, a place reads."""
    keys = [k for a in audiences if a is not None for k in a.chat_rooms]
    return next((k for k in keys if k.rsplit(":", 1)[1] in channels), None)


def _where(tenant: uuid.UUID, audience: Audience) -> dict[str, Any]:
    return {"t": tenant, "rooms": list(audience.chat_rooms), "threads": audience.threads_arg()}


def _meetings(audience: Audience) -> list[str]:
    """The recorder collections a Space opens here, as the store names their copies. A
    person's own recordings are not read here: the place decision does not know who they are
    at the recorder. A collection with no id is never one: the store keeps the recordings in
    no collection under that unit, for the people they are for alone."""
    return [f"{MEETINGS_UNIT}{s.id}" for s in audience.shares if s.kind == "meetings" and s.id]


def _folders(audience: Audience) -> list[str]:
    """The Drive folders a Space opens here, by Drive's ids."""
    return [s.id for s in audience.shares if s.kind == "folder"]


def _drive_where(audience: Audience, people: _People) -> dict[str, Any]:
    """What the store's Drive reads take: the folders, whom it is shown for, and whether
    the place is the person's own."""
    return {"folders": _folders(audience), "people": list(people.keys), "own": audience.own}


def _drive_pick_own(audience: Audience) -> bool:
    """Whether a place's Drive rule reaches the files the store reaches only as the person's
    own (shared with them by name): in their own place, with Drive personal access.
    Otherwise it reaches only the shared files of the folders the place's Spaces open, under
    a room's rule. The person's own meetings keep `Audience.own`."""
    return audience.own and audience.personal_drive


async def _drive_pick(
    conn: AsyncConnection,
    ask: Asking,
    parts: Sequence[uuid.UUID],
    audience: Audience,
    people: _People,
) -> list[tuple[uuid.UUID, str]]:
    """The Drive rule, one for the selection and the release: the files of `parts` that
    `audience` reaches for `people` (`drive_pick`, with `_drive_pick_own`), in the parts'
    order, as (part, file)."""
    rows = await conn.execute(
        text(
            f"SELECT part_id, file FROM {ask.schema}.drive_pick(CAST(:t AS uuid),"
            " CAST(:parts AS uuid[]), CAST(:folders AS text[]), CAST(:people AS text[]), :own)"
        ),
        {
            "t": ask.place.tenant_id,
            "parts": list(parts),
            "folders": _folders(audience),
            "people": list(people.keys),
            "own": _drive_pick_own(audience),
        },
    )
    return [(row.part_id, str(row.file)) for row in rows]


async def _people(ask: Asking) -> _People:
    """The person asking, as Drive and the meeting recorder know them, when Daimon can open
    either as them; else no one, and neither shows anything of theirs. Asked only for what
    the call can check at all."""
    person = ask.place.person
    if person is None or (ask.drive is None and ask.recorder is None):
        return _People()
    drive = await _way(ask, drive_person, person) if ask.drive is not None else None
    recorder = await _way(ask, recorder_person, person) if ask.recorder is not None else None
    ways = (drive,) if isinstance(drive, PersonDrive) else ()
    signs = (recorder,) if isinstance(recorder, PersonRecorder) else ()
    emails = {f"email::{w.email.strip().lower()}" for w in (*ways, *signs)}
    if not emails:
        return _People()
    return _People(tuple(sorted(emails)), ways, signs)


async def _way(
    ask: Asking,
    seam: Callable[[AsyncSession, uuid.UUID, uuid.UUID], Awaitable[object]],
    person: uuid.UUID,
) -> object:
    """What a person seam answers; None when it fails (an answer without their things, never
    a failed call)."""
    try:
        async with ask.sessions() as session:
            return await seam(session, ask.place.tenant_id, person)
    except Exception:  # an answer without the person's own things, never a failed call
        return None


async def _open_live(
    ask: Asking,
    first: PlaceDecision,
    windows: Sequence[uuid.UUID],
    people: _People,
    withheld: Sequence[str] = (),
) -> set[str]:
    """The live check: the Drive files of `windows` the place reaches and the meetings it
    reaches only as the person's own, in the windows' order, then the `withheld` ones,
    opened as every person at once, at most `ask.live_checks` of them under
    `ask.live_budget`; those every check opened (a meeting as `meeting:<id>`). A failure, a
    timeout or no way in leaves one out."""
    if not people.keys or not (windows or withheld):
        return set()
    picked: dict[uuid.UUID, list[str]] = {}
    if windows:
        params = {
            "t": ask.place.tenant_id,
            "parts": list(windows),
            "meetings": _meetings(first.audience),
            **_drive_where(first.audience, people),
        }
        async with ask.connect() as conn:
            await _scope(conn, ask.place.tenant_id)
            if ask.drive is not None and people.ways:
                for part, file in await _drive_pick(conn, ask, windows, first.audience, people):
                    picked.setdefault(part, []).append(file)
            if ask.recorder is not None and people.recorder:
                rows = await conn.execute(
                    text(
                        f"SELECT part_id, meeting FROM {ask.schema}.meeting_pick("
                        "CAST(:t AS uuid), CAST(:parts AS uuid[]), CAST(:meetings AS text[]),"
                        " CAST(:people AS text[]), :own)"
                    ),
                    params,
                )
                for row in rows:
                    picked.setdefault(row.part_id, []).append(MEETING_OPENED + str(row.meeting))
    ranked = [item for part in windows for item in picked.get(part, ())]
    items = list(dict.fromkeys([*ranked, *withheld]))[: max(ask.live_checks, 0)]
    tasks: dict[tuple[int, str], asyncio.Future[bool]] = {}
    for item in items:
        if item.startswith(MEETING_OPENED):
            check, meeting = ask.recorder, item.removeprefix(MEETING_OPENED)
            for n, sign in enumerate(people.recorder):
                if check is not None:
                    tasks[n, item] = asyncio.ensure_future(check(sign, meeting))
        else:
            for n, way in enumerate(people.ways):
                if ask.drive is not None:
                    tasks[n, item] = asyncio.ensure_future(ask.drive(way, item))
    if not tasks:
        return set()
    _, late = await asyncio.wait(tasks.values(), timeout=ask.live_budget.total_seconds())
    for task in late:
        task.cancel()

    def opened(task: asyncio.Future[bool] | None) -> bool:
        return (
            task is not None
            and task.done()
            and not task.cancelled()
            and task.exception() is None
            and task.result()
        )

    def every(item: str) -> bool:
        ways = people.recorder if item.startswith(MEETING_OPENED) else people.ways
        return bool(ways) and all(opened(tasks.get((n, item))) for n in range(len(ways)))

    return {item for item in items if every(item)}


def _documents(audience: Audience) -> list[str]:
    """The copies of documents a place reaches, as the store names them: the recorder
    collections a Space opens here, and the company posts, which every place reaches."""
    return [*_meetings(audience), POSTS_UNIT]


def _receipt_place(place: CallPlace) -> str:
    """The place a receipt names: how the call came, the chat app, the kind and the room."""
    return ":".join(part or "" for part in (*place.path, place.speaks_in))


async def _scope(conn: AsyncConnection, tenant: uuid.UUID) -> None:
    await conn.execute(text("SELECT set_config('daimon.tenant_id', :t, true)"), {"t": str(tenant)})


async def _scalar(conn: AsyncConnection, sql: str, params: dict[str, Any]) -> Any:  # noqa: ANN401
    return (await conn.execute(text(sql), params)).scalar_one()


def _message(row: Any) -> Message:  # noqa: ANN401
    return Message(
        window=row.part_id,
        id=row.id,
        unit=row.unit,
        room=row.room,
        thread=row.thread,
        sent_at=row.sent_at,
        author=row.author,
        bot=row.author_is_bot,
        text=row.text,
        edited_at=row.edited_at,
        files=tuple(row.attachments or ()),
        matched=row.matched,
    )


__all__ = [
    "CHECK_PAGE",
    "DRIVE_UNIT",
    "OPEN_PAGE",
    "Asking",
    "Busy",
    "CheckFailed",
    "DiscordCheck",
    "DriveCheck",
    "MEETING_OPENED",
    "RecorderCheck",
    "DrivePart",
    "Filters",
    "Found",
    "Message",
    "Meaning",
    "PlaceUnknown",
    "PostPart",
    "Reading",
    "RoomCopy",
    "copy_status",
    "open_window",
    "read_messages",
    "search",
]


def _meeting_part(row: Any) -> MeetingPart:  # noqa: ANN401
    return MeetingPart(
        window=row.part_id,
        meeting=row.id,
        collection=row.unit.removeprefix(MEETINGS_UNIT),
        title=row.title or "",
        at=row.sent_at,
        text=row.text,
        matched=row.matched,
    )


def _post_part(row: Any) -> PostPart:  # noqa: ANN401
    return PostPart(
        window=row.part_id,
        post=row.id,
        title=row.title or "",
        at=row.sent_at,
        text=row.text,
        matched=row.matched,
    )


def _drive_part(row: Any) -> DrivePart:  # noqa: ANN401
    return DrivePart(
        window=row.part_id,
        file=row.id,
        name=row.title or "",
        at=row.sent_at,
        text=row.text,
        matched=row.matched,
    )
