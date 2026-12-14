"""The meetings pass and the recorder's client, against an in-memory history store and a fake
recorder at the HTTP boundary (`httpx.MockTransport`). The sign-in's tests use the real key
store (the workspace's copy key). Nothing waits; the clock is injected."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import httpx
import pytest
from daimon.adapters.history_sync import recorder as recorder_module
from daimon.adapters.history_sync.meetings_source import (
    LISTING,
    RECHECK_AFTER,
    Budget,
    Result,
    Store,
    copy_meetings,
)
from daimon.adapters.history_sync.recorder import (
    RECONNECT,
    RECORDER_URL,
    RENEWING,
    Connection,
    RateLimited,
    ReconnectNeeded,
    RecorderError,
    Recorders,
    RenewalBusy,
    SignIn,
    SignInMissing,
)
from daimon.adapters.history_sync.store import (
    PERSONAL,
    DropWhy,
    Meeting,
    Stored,
    Writer,
    meetings_unit,
)
from daimon.core import key_home
from daimon.core.history_copy import RECORDER_KEY
from daimon.core.key_home import NoKey, SavedKey
from daimon.core.recorder_sign_in import token_until
from daimon.core.stores import space_keys
from daimon.core.stores.tenants import delete_tenant
from daimon.testing.factories import make_tenant
from daimon.testing.recorder_tools import refused_arguments
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

NOW = datetime(2026, 4, 1, 9, 0, tzinfo=UTC)
URL = RECORDER_URL
TOKEN_URL = "https://auth.bluedothq.com/token"
HELD = "col-a"
OTHER = "col-b"


# --- an in-memory store --------------------------------------------------------------


@dataclass
class FakeStore:
    meetings: dict[str, Meeting] = field(default_factory=dict[str, Meeting])
    units: dict[str, int] = field(default_factory=dict[str, int])
    states: dict[str, dict[str, Any]] = field(default_factory=dict[str, dict[str, Any]])
    ended: dict[str, bool] = field(default_factory=dict[str, bool])
    shown: dict[str, set[str]] = field(default_factory=dict[str, set[str]])
    names: dict[str, str] = field(default_factory=dict[str, str])
    changes: list[tuple[str, str, datetime]] = field(
        default_factory=list[tuple[str, str, datetime]]
    )
    read_changes: list[str] = field(default_factory=list[str])
    read_at: dict[str, datetime] = field(default_factory=dict[str, datetime])
    erased: set[str] = field(default_factory=set[str])
    notes: dict[str, str | None] = field(default_factory=dict[str, str | None])
    now: datetime = NOW
    dropped_units: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])
    rebuilt: int = 0
    stamps: int = 0
    asked: int = 0

    async def stamp(self) -> int:
        self.stamps += 1
        return self.stamps

    async def cursors(self) -> dict[str, dict[str, Any]]:
        return {k: dict(v) for k, v in self.states.items()}

    async def save_state(self, unit: str, state: Mapping[str, Any]) -> None:
        self.states[unit] = dict(state)

    async def end_pass(
        self, unit: str, *, pass_stamp: int, complete: bool, started: datetime, note: str | None
    ) -> None:
        self.ended[unit] = self.ended.get(unit, False) or complete
        self.notes[unit] = note
        self.units.setdefault(unit, 0)

    async def drop_unit(self, unit: str, *, why: DropWhy) -> int:
        self.dropped_units.append((unit, why))
        collection = unit.removeprefix("meetings:")
        for mid in [m for m, v in self.meetings.items() if v.collection == collection]:
            del self.meetings[mid]
        self.units.pop(unit, None)
        return 1

    async def rebuild(self) -> int:
        self.rebuilt += 1
        return 0

    async def put_meeting(self, meeting: Meeting) -> bool:
        # The store's rule: a recording in no collection, and only one, names its people.
        assert (meeting.collection == PERSONAL) == bool(meeting.uploader), meeting
        assert meeting.collection == PERSONAL or not meeting.shared, meeting
        if meeting.id in self.erased:
            self.meetings.pop(meeting.id, None)
            return False
        self.read_at[meeting.id] = self.now
        self.meetings[meeting.id] = meeting
        self.units.setdefault(meetings_unit(meeting.collection), 0)
        return True

    async def drop_meeting(self, meeting_id: str) -> bool:
        return self.meetings.pop(meeting_id, None) is not None

    async def stored_meetings(self, meeting_ids: Sequence[str]) -> dict[str, Stored]:
        found = {
            i: Stored(self.meetings[i].collection, self.read_at.get(i))
            for i in meeting_ids
            if i in self.meetings
        }
        return found | {i: Stored(None, None) for i in meeting_ids if i in self.erased}

    async def meeting_units(self) -> list[str]:
        return list(self.units)

    async def listed(self, collection: str, meeting_ids: Sequence[str]) -> None:
        self.shown.setdefault(collection, set()).update(meeting_ids)

    async def sweep(self, collection: str) -> int:
        shown = self.shown.pop(collection, set())
        gone = [
            m for m, v in self.meetings.items() if v.collection == collection and m not in shown
        ]
        for mid in gone:
            del self.meetings[mid]
        return len(gone)

    async def drop_personal(self) -> int:
        self.shown.pop(PERSONAL, None)
        gone = [m for m, v in self.meetings.items() if v.collection == PERSONAL]
        for mid in gone:
            del self.meetings[mid]
        return len(gone)

    async def put_collections(self, names: Mapping[str, str]) -> None:
        self.names = dict(names)

    async def meeting_changes(self, limit: int) -> list[tuple[str, str, datetime]]:
        self.asked += 1
        return [c for c in self.changes if c[0] not in self.read_changes][:limit]

    async def changes_read(self, deliveries: Sequence[str]) -> None:
        self.read_changes.extend(deliveries)


def test_the_fake_and_the_writer_fit_the_pass() -> None:
    store: Store = FakeStore()
    assert store is not None
    # The real writer has every method the pass asks of it.
    for name in dir(Store):
        if not name.startswith("_"):
            assert hasattr(Writer, name), name


# --- a fake recorder -----------------------------------------------------------------


@dataclass
class Meet:
    collection: str | None
    title: str = "Weekly sync"
    people: tuple[tuple[str, str], ...] = (("Ada@Example.test", "Ada"),)
    deleted: bool = False
    said: tuple[tuple[str, str], ...] = (("Ada", "Hello all"),)
    """The transcript: (speaker label, words)."""
    uploader: str | None = "Uma@Example.test"
    shared: tuple[Any, ...] = ()
    """`sharedWithUsers` as the recorder sends it."""


@dataclass
class FakeRecorder:
    meetings: dict[str, Meet] = field(default_factory=dict[str, Meet])
    calls: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])
    sse: bool = False
    limit_after: int | None = None
    retry_after: str | None = "120"
    unauthorized_once: bool = False
    tokens: list[str] = field(default_factory=list[str])
    session: str = "session-1"
    read_status: int | None = None
    """When set, every meeting's read answers this status."""
    listing: Any = None
    """When set, the listing's answer as sent, whatever is held."""
    personal: bool = False
    """Whether the pass may read a recording in no collection."""

    def reads(self) -> list[str]:
        return [what for tool, what in self.calls if tool == "get_meeting"]

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.tokens.append(request.headers.get("authorization", ""))
        body = json.loads(request.content)
        method = body["method"]
        if method == "notifications/initialized":
            assert request.headers["mcp-session-id"] == self.session
            return httpx.Response(202)
        if method == "initialize":
            assert body["params"]["clientInfo"]["name"] == "daimon"
            return self._reply(body, {"protocolVersion": "x"}, {"mcp-session-id": self.session})
        assert request.headers["mcp-session-id"] == self.session
        if self.unauthorized_once:
            self.unauthorized_once = False
            return httpx.Response(401)
        tool, args = body["params"]["name"], body["params"]["arguments"]
        refused = refused_arguments(tool, args)
        if refused is not None:
            # The recorder's input validation, as its declared schema has it.
            return self._reply(
                body, {"isError": True, "content": [{"type": "text", "text": refused}]}
            )
        what = str(args.get("videoId", args.get("pageNumber", "")))
        self.calls.append((tool, what))
        if self.limit_after is not None and len(self.calls) > self.limit_after:
            headers = {} if self.retry_after is None else {"retry-after": self.retry_after}
            return httpx.Response(429, headers=headers)
        if tool == "list_collections":
            return self._tool(body, {"collections": [{"id": HELD, "name": "Team"}]})
        if tool == "list_meetings" and self.listing is not None:
            return self._tool(body, self.listing)
        if tool == "get_meeting" and self.read_status is not None:
            return httpx.Response(self.read_status)
        if tool == "list_meetings":
            live = [(i, m) for i, m in self.meetings.items() if not m.deleted]
            size, page = args["pageSize"], args["pageNumber"]
            chunk = live[(page - 1) * size : page * size]
            rows = [
                {"id": i, "title": m.title, "createdAt": "2026-03-30T10:00:00Z"}
                | ({"collectionId": m.collection} if m.collection else {})
                for i, m in chunk
            ]
            return self._tool(body, {"items": rows, "pagination": {"pageNumber": page}})
        found = self.meetings.get(args["videoId"])
        assert found is None or found.collection is not None or self.personal, (
            "a personal recording was read"
        )
        if found is None or found.deleted:
            return self._reply(
                body, {"isError": True, "content": [{"type": "text", "text": "Video not found"}]}
            )
        detail: dict[str, Any] = {
            "title": found.title,
            "dateCreated": "2026-03-30T10:00:00Z",
            "meetingParticipants": [{"email": e, "name": n} for e, n in found.people],
            "sharedWithUsers": list(found.shared),
            "summary": {"entries": [{"name": "Decisions", "blocks": ["Ship it", ["Plan B"]]}]},
            "transcription": [
                {"start": i, "end": i + 1, "text": words, "speakerTag": speaker}
                for i, (speaker, words) in enumerate(found.said)
            ],
        }
        if found.uploader is not None:
            detail["uploadedBy"] = {"userId": "u-1", "email": found.uploader}
        if self.sse:
            return self._reply(body, {"content": [{"type": "text", "text": json.dumps(detail)}]})
        return self._tool(body, detail)

    def _tool(self, body: dict[str, Any], structured: dict[str, Any]) -> httpx.Response:
        return self._reply(body, {"structuredContent": structured})

    def _reply(
        self, body: dict[str, Any], result: dict[str, Any], headers: dict[str, str] | None = None
    ) -> httpx.Response:
        message = {"jsonrpc": "2.0", "id": body["id"], "result": result}
        if self.sse:
            text = f"event: message\ndata: {json.dumps(message)}\n\n"
            return httpx.Response(
                200, text=text, headers={"content-type": "text/event-stream", **(headers or {})}
            )
        return httpx.Response(200, json=message, headers=headers)


class StubSignIn:
    def __init__(self, token: str = "tok") -> None:
        self.token = token
        self.stale: list[str | None] = []

    async def access(self, *, stale: str | None = None) -> str:
        self.stale.append(stale)
        return self.token if stale is None else "fresh"


def connect(fake: FakeRecorder, signin: StubSignIn | None = None) -> Connection:
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handler))
    return Connection(http, URL, cast("SignIn", signin or StubSignIn()), 5.0, clock)


def clock() -> datetime:
    return NOW


async def run(
    store: FakeStore,
    fake: FakeRecorder,
    held: frozenset[str] = frozenset({HELD}),
    *,
    pages: int = 10,
    reads: int = 50,
    rechecks: int = 10,
    stop: asyncio.Event | None = None,
    api: Connection | None = None,
    at: datetime = NOW,
    personal: bool = False,
) -> Result:
    store.now = at
    fake.personal = personal
    return await copy_meetings(
        store,
        api or connect(fake),
        held,
        budget=Budget(pages, reads, rechecks),
        stop=stop or asyncio.Event(),
        clock=lambda: at,
        personal=personal,
    )


def many(n: int, collection: str | None = HELD) -> dict[str, Meet]:
    return {f"m{i:02d}": Meet(collection) for i in range(n)}


# --- the pass --------------------------------------------------------------------------


async def test_a_held_meeting_is_copied_with_notes_transcript_and_people() -> None:
    store, fake = FakeStore(), FakeRecorder(meetings={"m1": Meet(HELD)})
    result = await run(store, fake)
    assert result.complete and result.failed is None and result.put == 1
    copied = store.meetings["m1"]
    assert copied.collection == HELD and copied.title == "Weekly sync"
    assert copied.people == (("email::ada@example.test", "Ada"),)
    assert copied.lines == (("", "Decisions\nShip it\nPlan B"), ("Ada", "Hello all"))
    assert store.names == {HELD: "Team"}
    assert store.ended[meetings_unit(HELD)] is True
    assert store.states[LISTING] == {}
    assert store.rebuilt == 1


async def test_a_collection_without_meetings_is_still_up_to_date() -> None:
    store = FakeStore()
    result = await run(store, FakeRecorder())
    assert result.complete and store.ended == {meetings_unit(HELD): True}


async def test_a_personal_recording_is_never_read() -> None:
    store = FakeStore()
    fake = FakeRecorder(meetings={"mine": Meet(None), "m1": Meet(HELD), "x": Meet(OTHER)})
    await run(store, fake)
    assert fake.reads() == ["m1"]
    assert set(store.meetings) == {"m1"}


async def test_a_personal_recording_is_copied_for_its_uploader_and_shares_alone() -> None:
    """With personal copying on, a recording in no collection is read and kept under the
    unit no Space holds, for its uploader and the people it is shared with (each as the
    recorder sends them), never its participants; a collection's meeting names no one so.
    The listing's unit gets no collection's pass. With no collection held it still runs."""
    store = FakeStore()
    fake = FakeRecorder(
        meetings={
            "mine": Meet(
                None,
                people=(("Pat@Example.test", "Pat"),),
                shared=({"email": "Sam@Example.test", "role": "viewer"}, "kim@example.test", 7),
            ),
            "m1": Meet(HELD),
            "x": Meet(OTHER),
        }
    )
    result = await run(store, fake, personal=True)
    assert result.complete and sorted(fake.reads()) == ["m1", "mine"]
    mine = store.meetings["mine"]
    assert mine.collection == PERSONAL
    assert mine.uploader == "email::uma@example.test"
    assert mine.shared == ("email::kim@example.test", "email::sam@example.test")
    assert mine.people == (("email::pat@example.test", "Pat"),), "participants stay apart"
    assert (store.meetings["m1"].uploader, store.meetings["m1"].shared) == ("", ())
    assert store.ended == {meetings_unit(HELD): True}

    alone = FakeStore()
    result = await run(alone, fake, frozenset(), personal=True)
    assert result.complete and set(alone.meetings) == {"mine"} and alone.ended == {}


async def test_a_personal_recording_follows_the_recorder_and_stops_with_its_copying() -> None:
    """A share removed is kept off once the recording is read again; one deleted is swept
    when the listing ends; one put in a held collection loses its people; one that names no
    uploader is not kept. Personal copying turned off removes every recording copied so."""
    store = FakeStore()
    fake = FakeRecorder(
        meetings={
            "shared": Meet(None, shared=({"email": "sam@example.test"},)),
            "deleted": Meet(None),
            "filed": Meet(None),
            "nobody": Meet(None, uploader=None, shared=("sam@example.test",)),
        }
    )
    await run(store, fake, personal=True)
    assert set(store.meetings) == {"shared", "deleted", "filed"} and "nobody" in fake.reads()
    fake.meetings["shared"].shared = ()
    fake.meetings["deleted"].deleted = True
    fake.meetings["filed"].collection = HELD
    fake.calls.clear()
    result = await run(store, fake, personal=True, at=NOW + RECHECK_AFTER)
    assert result.swept == 1 and "deleted" not in store.meetings
    assert store.meetings["shared"].shared == ()
    filed = store.meetings["filed"]
    assert (filed.collection, filed.uploader, filed.shared) == (HELD, "", ())

    result = await run(store, fake, personal=False)
    assert set(store.meetings) == {"filed"} and result.dropped == 1


async def test_moved_out_withdrawn_and_deleted_meetings_are_removed() -> None:
    store = FakeStore()
    fake = FakeRecorder(meetings={"moved": Meet(HELD), "private": Meet(HELD), "gone": Meet(HELD)})
    await run(store, fake)
    assert len(store.meetings) == 3
    fake.meetings["moved"].collection = OTHER
    fake.meetings["private"].collection = None
    fake.meetings["gone"].deleted = True
    fake.calls.clear()
    result = await run(store, fake)
    assert store.meetings == {} and fake.reads() == []
    assert result.dropped == 2 and result.swept == 1


async def test_a_meeting_moved_between_held_collections_is_read_again() -> None:
    store, fake = FakeStore(), FakeRecorder(meetings={"m1": Meet(HELD)})
    await run(store, fake)
    fake.meetings["m1"].collection = OTHER
    await run(store, fake, frozenset({HELD, OTHER}))
    assert store.meetings["m1"].collection == OTHER and fake.reads() == ["m1", "m1"]


@pytest.mark.parametrize("where", ["MOVED", OTHER, None])
@pytest.mark.parametrize("how", ["read fails", "rate limited", "out of reads"])
async def test_moves_and_withdrawals_on_a_page_go_before_any_read(
    how: str, where: str | None
) -> None:
    """The listing shows a stored meeting in another held collection, in one no Space holds,
    or in none: the old audience loses it before any read of that page, so a read failing,
    rate limited or out of budget on an EARLIER meeting never leaves the old copy."""
    held = frozenset({HELD, "MOVED"})
    store = FakeStore()
    fake = FakeRecorder(meetings={"m1": Meet(HELD)})
    await run(store, fake, held)
    fake.meetings = {"n1": Meet(HELD), "n2": Meet(HELD)} | fake.meetings
    fake.meetings["m1"].collection = where
    fake.calls.clear()
    if how == "read fails":
        fake.read_status = 500
    if how == "rate limited":
        fake.limit_after = 2  # the collections and the listing answer; the first read not
    result = await run(store, fake, held, reads=1 if how == "out of reads" else 50)
    assert "m1" not in store.meetings and result.dropped == 1
    assert not result.complete and fake.reads() == ["n1"], "m1 is never read"
    expected = {"read fails": "recorder_failed", "rate limited": "rate_limited"}
    assert result.failed == expected.get(how)


@pytest.mark.parametrize("where", [OTHER, None])
async def test_the_page_read_ahead_applies_moves_of_meetings_with_no_delivery(
    where: str | None,
) -> None:
    """The first page read ahead for a waiting delivery also removes every moved or
    withdrawn meeting it shows, though no delivery names it."""
    store, fake = FakeStore(), FakeRecorder(meetings=many(40))
    await run(store, fake, pages=1)
    assert "m03" in store.meetings and store.states[LISTING]["page"] == 2
    fake.meetings["m03"].collection = where
    store.changes = [("d1", "m00", NOW)]
    fake.calls.clear()
    result = await run(store, fake, pages=2)
    assert [w for t, w in fake.calls if t == "list_meetings"] == ["1", "2"]
    assert "m03" not in store.meetings and result.dropped == 1
    assert "m03" not in fake.reads()


async def test_a_stored_meeting_is_not_read_again_by_the_listing() -> None:
    store, fake = FakeStore(), FakeRecorder(meetings=many(3))
    await run(store, fake)
    fake.calls.clear()
    await run(store, fake)
    assert fake.reads() == []


async def test_a_collection_no_space_holds_is_dropped_without_asking_the_recorder() -> None:
    store, fake = FakeStore(), FakeRecorder(meetings={"m1": Meet(HELD)})
    await run(store, fake)
    fake.calls.clear()
    result = await run(store, fake, frozenset())
    assert store.dropped_units == [(meetings_unit(HELD), "left_out")]
    assert result.units_dropped == 1 and fake.calls == [] and store.meetings == {}
    assert store.rebuilt == 2


async def test_the_pass_without_a_recorder_still_drops_what_is_left_out() -> None:
    store = FakeStore(units={meetings_unit(OTHER): 0})
    result = await copy_meetings(
        store, None, frozenset({HELD}), budget=Budget(1, 1), stop=asyncio.Event(), clock=clock
    )
    assert store.dropped_units == [(meetings_unit(OTHER), "left_out")] and result.units_dropped == 1


async def test_deliveries_are_read_only_after_the_listing_shows_the_meeting_held() -> None:
    """A delivery never fetches a meeting by the collection it was stored in: the listing
    shows where it is now first. Moved out or made private, it is removed unread; edited,
    it is read again; deleted or unknown, the whole listing not showing it settles it."""
    store = FakeStore()
    fake = FakeRecorder(
        meetings={"a": Meet(HELD), "b": Meet(HELD), "out": Meet(HELD), "mine": Meet(HELD)}
    )
    await run(store, fake)
    fake.meetings["a"].title = "Renamed"
    fake.meetings["b"].deleted = True
    fake.meetings["out"].collection = OTHER
    fake.meetings["mine"].collection = None
    before = NOW - timedelta(minutes=1)
    store.changes = [(f"d-{m}", m, before) for m in ("a", "b", "out", "mine", "unknown")]
    fake.calls.clear()
    result = await run(store, fake)
    assert fake.reads() == ["a"], "nothing is fetched for a meeting no longer held"
    assert store.meetings["a"].title == "Renamed" and set(store.meetings) == {"a"}
    assert sorted(store.read_changes) == ["d-a", "d-b", "d-mine", "d-out", "d-unknown"]
    assert result.deliveries == 5


async def test_a_delivery_after_the_listing_began_waits_and_one_taken_late_is_kept() -> None:
    """Only the deliveries taken before a whole listing began are settled by it; a delivery
    for a meeting it did not show that came later stays for the next listing."""
    store = FakeStore()
    fake = FakeRecorder(meetings={"a": Meet(HELD)})
    store.changes = [("late", "not-yet-listed", NOW + timedelta(seconds=1))]
    result = await run(store, fake)
    assert result.complete and store.read_changes == []
    assert await store.meeting_changes(10) == store.changes


async def test_a_delivery_for_a_meeting_on_the_first_page_is_read_before_the_listing_goes_on() -> (
    None
):
    store, fake = FakeStore(), FakeRecorder(meetings=many(40))
    await run(store, fake, pages=1)
    assert store.states[LISTING]["page"] == 2
    fake.meetings = {"new": Meet(HELD)} | fake.meetings
    store.changes = [("d1", "new", NOW)]
    fake.calls.clear()
    result = await run(store, fake, pages=2)
    assert [w for t, w in fake.calls if t == "list_meetings"] == ["1", "2"]
    assert fake.reads()[0] == "new" and "new" in store.meetings
    assert store.read_changes == ["d1"] and result.deliveries == 1
    assert store.states[LISTING]["page"] == 3, "the listing goes on where it was"


async def test_a_one_page_budget_moves_the_saved_listing_on_while_deliveries_wait() -> None:
    """Reading the first page ahead for deliveries never takes the pass's whole budget: with
    one page, the saved listing goes on and the deliveries wait."""
    store, fake = FakeStore(), FakeRecorder(meetings=many(40))
    await run(store, fake, pages=1)
    store.changes = [("d1", "m00", NOW)]
    fake.calls.clear()
    await run(store, fake, pages=1)
    assert [w for t, w in fake.calls if t == "list_meetings"] == ["2"]
    assert store.states[LISTING]["page"] == 3 and store.read_changes == []


async def test_reading_ahead_for_deliveries_leaves_reads_for_the_saved_listing() -> None:
    store, fake = FakeStore(), FakeRecorder(meetings=many(40))
    await run(store, fake, pages=1)
    fresh = {f"n{i}": Meet(HELD) for i in range(8)}
    fake.meetings = fresh | fake.meetings
    store.changes = [(f"d{i}", m, NOW) for i, m in enumerate(fresh)]
    fake.calls.clear()
    await run(store, fake, pages=2, reads=4)
    # Page 2 now starts at m08; m08 to m15 were read in the first pass.
    assert fake.reads() == ["n0", "n1", "m16", "m17"], "half the reads ahead, half for page 2"


async def test_every_pass_takes_the_waiting_deliveries_even_while_it_waits() -> None:
    """Taking them is what forgets the ones done with (`meeting_changes`), so it runs with
    no collection held and while the recorder has asked to wait."""
    store, fake = FakeStore(), FakeRecorder(meetings=many(1))
    await run(store, fake, frozenset())
    store.states[LISTING] = {"wait_until": (NOW + timedelta(hours=1)).isoformat()}
    await run(store, fake)
    assert store.asked == 2 and fake.calls == []


_ROW = {"id": "keep", "collectionId": HELD}


@pytest.mark.parametrize(
    "listing",
    [
        {},
        {"items": None},
        {"items": {"id": "keep"}},
        {"items": ["keep"]},
        {"items": [{"collectionId": HELD}]},
        {"items": [{"id": ""}]},
        {"items": [{"id": True}]},
        {"items": [{"id": "keep", "collectionId": {"id": HELD}}]},
        {"items": [{"id": "keep", "collectionId": True}]},
        {"items": [{"id": "keep", "collectionId": False}]},
        {"items": [{"id": False, "collectionId": HELD}]},
        {"items": [{"id": "keep", "collectionId": 1.5}]},
        {"items": [_ROW], "pagination": []},
        {"items": [_ROW], "pagination": {"totalPages": "1"}},
        {"items": [_ROW], "pagination": {"hasNextPage": "no"}},
        {"items": [_ROW], "pagination": {"totalPages": 1, "hasNextPage": True}},
        {"items": [], "pagination": {"hasNextPage": True}},
    ],
)
async def test_a_malformed_listing_page_ends_the_pass_and_removes_nothing(listing: Any) -> None:
    store = FakeStore()
    fake = FakeRecorder(meetings={"keep": Meet(HELD), "gone": Meet(HELD)})
    await run(store, fake)
    fake.listing = listing
    result = await run(store, fake)
    assert result.failed == "recorder_failed" and not result.complete
    assert set(store.meetings) == {"keep", "gone"} and result.swept == result.dropped == 0


@pytest.mark.parametrize("tag", [True, False, ["Ada"], {"name": "Ada"}])
async def test_a_meeting_with_an_unreadable_speaker_is_not_read_and_keeps_its_copy(
    tag: Any,
) -> None:
    store, fake = FakeStore(), FakeRecorder(meetings={"m1": Meet(HELD)})
    await run(store, fake)
    before = store.meetings["m1"]
    fake.meetings["m1"].said = ((cast("str", tag), "Changed"),)
    store.changes = [("d1", "m1", NOW)]
    result = await run(store, fake)
    assert result.failed == "recorder_failed" and store.meetings["m1"] == before


async def test_completion_comes_from_the_raw_page_and_its_pagination() -> None:
    """A full page is not the end unless the pagination says so; a short one is."""
    store = FakeStore()
    fake = FakeRecorder(meetings={"keep": Meet(HELD), "gone": Meet(HELD)})
    await run(store, fake)
    full = [_ROW] * 16
    fake.listing = {"items": full}
    assert not (await run(store, fake, pages=1)).complete
    fake.listing = {"items": full, "pagination": {"hasNextPage": False}}
    done = await run(store, fake)
    assert done.complete and set(store.meetings) == {"keep"} and done.swept == 1


async def test_an_erased_meeting_is_never_read_again() -> None:
    store, fake = FakeStore(), FakeRecorder(meetings={"m1": Meet(HELD)})
    store.erased.add("m1")
    store.changes = [("d1", "m1", NOW)]
    await run(store, fake)
    assert fake.reads() == [] and store.read_changes == ["d1"]


async def test_a_stored_meeting_is_read_again_once_due_at_most_rechecks_a_pass() -> None:
    store, fake = FakeStore(), FakeRecorder(meetings=many(5))
    await run(store, fake)
    later = NOW + RECHECK_AFTER
    fake.calls.clear()
    first = await run(store, fake, rechecks=2, at=later)
    assert first.rechecked == 2 and len(fake.reads()) == 2 and first.complete
    await run(store, fake, rechecks=2, at=later)
    await run(store, fake, rechecks=2, at=later)
    assert sorted(fake.reads()) == sorted(fake.meetings), "each is re-read once"


async def test_reads_stop_at_the_bound_and_resume_without_skipping() -> None:
    store, fake = FakeStore(), FakeRecorder(meetings=many(40))
    first = await run(store, fake, reads=10)
    assert not first.complete and len(store.meetings) == 10
    assert store.states[LISTING]["page"] == 1
    results = [first]
    while not results[-1].complete:
        results.append(await run(store, fake, reads=10))
    assert len(results) == 4 and set(store.meetings) == set(fake.meetings)
    assert fake.reads() == sorted(set(fake.reads())), "no meeting is read twice"
    assert store.ended[meetings_unit(HELD)] is True


async def test_pages_stop_at_the_bound_and_resume_at_the_next_page() -> None:
    store, fake = FakeStore(), FakeRecorder(meetings=many(40))
    first = await run(store, fake, pages=1)
    assert first.pages == 1 and not first.complete and store.states[LISTING]["page"] == 2
    await run(store, fake, pages=1)
    assert store.states[LISTING]["page"] == 3
    last = await run(store, fake, pages=1)
    assert last.complete and set(store.meetings) == set(fake.meetings)
    assert [w for t, w in fake.calls if t == "list_meetings"] == ["1", "2", "3"]
    assert [t for t, _ in fake.calls].count("list_collections") == 1


async def test_a_collection_added_during_a_listing_starts_it_again() -> None:
    store = FakeStore()
    fake = FakeRecorder(meetings=many(20) | {"z": Meet(OTHER)})
    await run(store, fake, pages=1)
    assert store.states[LISTING]["page"] == 2
    await run(store, fake, frozenset({HELD, OTHER}), pages=1)
    assert [w for t, w in fake.calls if t == "list_meetings"] == ["1", "1"]


async def test_the_pass_stops_between_calls_when_told_to() -> None:
    store, fake = FakeStore(), FakeRecorder(meetings=many(3))
    stop = asyncio.Event()
    stop.set()
    result = await run(store, fake, stop=stop)
    assert result.stopped and fake.calls == [] and not result.complete


async def test_a_rate_limit_stops_the_pass_and_reports_how_long() -> None:
    store = FakeStore()
    fake = FakeRecorder(meetings=many(3), limit_after=3, retry_after="120")
    result = await run(store, fake)
    assert result.failed == "rate_limited" and result.retry_after == 120.0
    assert not result.complete and len(store.meetings) == 1


async def test_a_retry_after_is_kept_as_said_and_a_missing_one_is_half_an_hour() -> None:
    """Up to a year a wait is kept whole; past it, held at a year; one that can't be read
    (no number, `nan`) is half an hour. None of them breaks the pass."""
    year = 365 * 86400.0
    cases = (
        (None, 1800.0),
        ("99999", 99999.0),
        (str(3 * 86400), 3 * 86400.0),
        ("soon", 1800.0),
        ("nan", 1800.0),
        ("-5", 0.0),
        ("inf", year),
        ("1e300", year),
        ("Wed, 01 Apr 2026 11:00:00 GMT", 7200.0),
        ("Fri, 31 Dec 9999 23:59:59 GMT", year),
    )
    for header, wait in cases:
        fake = FakeRecorder(meetings=many(1), limit_after=0, retry_after=header)
        result = await run(FakeStore(), fake)
        assert result.retry_after == wait, header


async def test_the_wait_is_kept_in_the_store_so_no_pass_calls_before_it_ends() -> None:
    store = FakeStore()
    fake = FakeRecorder(meetings=many(3), limit_after=0, retry_after="600")
    await run(store, fake)
    fake.calls.clear()
    fake.limit_after = None
    waiting = await run(store, fake, at=NOW + timedelta(seconds=599))
    assert fake.calls == [] and waiting.waiting_until == NOW + timedelta(seconds=600)
    done = await run(store, fake, at=NOW + timedelta(seconds=600))
    assert done.complete and len(store.meetings) == 3


async def test_a_recorder_that_answers_with_an_event_stream_reads_the_same() -> None:
    store = FakeStore()
    fake = FakeRecorder(meetings={"m1": Meet(HELD)}, sse=True)
    result = await run(store, fake)
    assert result.complete and store.meetings["m1"].lines[-1] == ("Ada", "Hello all")


async def test_a_401_renews_once_and_retries() -> None:
    signin, fake = StubSignIn(), FakeRecorder(meetings={"m1": Meet(HELD)}, unauthorized_once=True)
    result = await run(FakeStore(), fake, api=connect(fake, signin))
    assert result.complete and "tok" in signin.stale
    assert "Bearer fresh" in fake.tokens


# --- the sign-in, through the real key store -------------------------------------------


@dataclass
class Home:
    """One workspace's copy key in the real store (`key_home.copy_key`). `saved` lists the
    writes the sign-in won; `interleave`, when set, is saved by another session just before
    the sign-in's next write, so that write loses the compare-and-swap."""

    sessions: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    saved: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    interleave: dict[str, Any] | None = None

    async def put(self, values: Mapping[str, Any]) -> None:
        async with self.sessions.begin() as s:
            await space_keys.save_copy_key(
                s, tenant_id=self.tenant_id, name=RECORDER_KEY, values=values
            )

    async def values(self) -> dict[str, Any]:
        """What another session reads now: only what was committed."""
        async with self.sessions() as s:
            found = await key_home.copy_key(s, self.tenant_id, RECORDER_KEY)
        return {} if isinstance(found, NoKey) else dict(found.values)


@pytest.fixture
async def home(db_committing_engine: AsyncEngine) -> AsyncIterator[Home]:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as s:
        tenant = await make_tenant(s, workspace_id=f"w-{uuid.uuid4().hex[:10]}", id=uuid.uuid4())
    try:
        yield Home(sessions, tenant.id)
    finally:
        async with sessions.begin() as s:
            await delete_tenant(s, tenant_id=tenant.id)


def sign_in(
    home: Home,
    handler: Callable[[httpx.Request], Any],
    monkeypatch: pytest.MonkeyPatch,
    now: Callable[[], datetime] = clock,
) -> tuple[SignIn, list[httpx.Request]]:
    real = key_home.replace_copy_key

    async def replace(
        session: AsyncSession,
        tenant_id: uuid.UUID,
        name: str,
        old: SavedKey,
        values: Mapping[str, Any],
    ) -> bool:
        if home.interleave is not None:
            other, home.interleave = home.interleave, None
            await home.put(other)
        won = await real(session, tenant_id, name, old, values)
        if won:
            home.saved.append(dict(values))
        return won

    monkeypatch.setattr(recorder_module.key_home, "replace_copy_key", replace)
    seen: list[httpx.Request] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        answer = handler(request)
        return await answer if asyncio.iscoroutine(answer) else answer

    http = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    return SignIn(home.sessions, home.tenant_id, http, timeout_s=5.0, clock=now, now=now), seen


def saved(access: str, refresh: str, minutes: float) -> dict[str, Any]:
    return {
        "access_token": access,
        "refresh_token": refresh,
        "expires_at": (NOW + timedelta(minutes=minutes)).isoformat(),
        "token_url": TOKEN_URL,
        "client_id": "client-1",
    }


def renewal(request: httpx.Request) -> httpx.Response:
    form = dict(x.split("=") for x in request.content.decode().split("&"))
    assert form["grant_type"] == "refresh_token" and form["client_id"] == "client-1"
    return httpx.Response(
        200, json={"access_token": "new-a", "refresh_token": "new-r", "expires_in": 900}
    )


def mark(at: datetime, *, retry: bool = False) -> dict[str, Any]:
    return {"at": at.isoformat(), "retry": retry}


async def test_a_token_far_from_its_end_is_used_as_saved() -> None:
    values = saved("old-a", "old-r", 10)
    ends = datetime.fromisoformat(values["expires_at"])
    assert token_until(values["access_token"], ends, NOW) == "old-a"
    assert token_until("old-a", NOW + timedelta(seconds=30), NOW) is None


async def test_a_token_near_expiry_is_renewed_and_saved_before_it_is_used(
    home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The mark is committed before the token call (another session sees it during the
    call), and the answer is committed before the new token is used."""
    await home.put(saved("old-a", "old-r", 0.5))
    during: list[dict[str, Any]] = []

    async def watched(request: httpx.Request) -> httpx.Response:
        during.append(await home.values())
        return renewal(request)

    signin, seen = sign_in(home, watched, monkeypatch)
    assert await signin.access() == "new-a"
    assert during[0][RENEWING] == mark(NOW) and during[0]["refresh_token"] == "old-r"
    after = await home.values()
    assert after["refresh_token"] == "new-r" and after["access_token"] == "new-a"
    assert after["token_url"] == TOKEN_URL and RENEWING not in after
    assert b"refresh_token=old-r" in seen[0].content
    assert await signin.access() == "new-a" and len(seen) == 1, "the saved one is used now"


async def test_a_refused_token_is_renewed_even_when_it_looks_fresh(
    home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    await home.put(saved("old-a", "old-r", 10))
    signin, seen = sign_in(home, renewal, monkeypatch)
    assert await signin.access(stale="old-a") == "new-a" and len(seen) == 1


async def test_a_lost_swap_uses_the_other_writers_key_and_never_resends_the_old_refresh(
    home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    await home.put(saved("old-a", "old-r", 0.5))
    home.interleave = saved("other-a", "other-r", 10)
    signin, seen = sign_in(home, renewal, monkeypatch)
    assert await signin.access() == "other-a"
    assert seen == [], "the old refresh token is never sent"
    assert home.saved == [], "the lost write changed nothing"
    assert (await home.values())["refresh_token"] == "other-r"


async def test_a_lost_swap_with_an_expired_copy_renews_that_copy_not_the_old_one(
    home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    await home.put(saved("old-a", "old-r", 0.5))
    home.interleave = saved("other-a", "other-r", 0.1)
    signin, seen = sign_in(home, renewal, monkeypatch)
    assert await signin.access() == "new-a"
    assert len(seen) == 1 and b"other-r" in seen[0].content


@pytest.mark.parametrize("winner", ["usable", "connect again"])
async def test_a_renewal_whose_save_loses_uses_the_saved_winner_or_stops(
    home: Home, monkeypatch: pytest.MonkeyPatch, winner: str
) -> None:
    """Another writer wrote over the mark while the token call was out: the answer is never
    used unsaved. The saved copy's token is used, or the pass stops."""
    await home.put(saved("old-a", "old-r", 0.5))
    won = saved("winner-a", "winner-r", 10) | ({RECONNECT: True} if winner != "usable" else {})

    async def overtaken(request: httpx.Request) -> httpx.Response:
        await home.put(won)
        return renewal(request)

    signin, seen = sign_in(home, overtaken, monkeypatch)
    if winner == "usable":
        assert await signin.access() == "winner-a"
    else:
        with pytest.raises(ReconnectNeeded):
            await signin.access()
    assert len(seen) == 1 and await home.values() == won, "the winner's copy stands"


async def test_a_refused_renewal_marks_the_sign_in_to_connect_again_and_stops_quietly(
    home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A refusal saves "connect again": the pass ends quietly, the collection shows it, and
    no later pass asks the recorder again until an admin connects it, which clears it."""
    await home.put(saved("old-a", "old-r", 0.5))
    signin, seen = sign_in(
        home, lambda _r: httpx.Response(400, json={"error": "invalid_grant"}), monkeypatch
    )
    fake, store = FakeRecorder(meetings=many(1)), FakeStore()
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handler))
    api = Connection(http, URL, signin, 5.0)
    with capture_logs() as logs:
        result = await run(store, fake, api=api)
        again = await run(store, fake, api=api)
    assert result.failed == again.failed == "sign_in" and fake.calls == [] and len(seen) == 1
    values = await home.values()
    assert values[RECONNECT] is True and RENEWING not in values
    assert store.notes[meetings_unit(HELD)] == "sign_in"
    assert "old-r" not in json.dumps(logs, default=str) and "old-a" not in str(logs)
    await home.put(saved("admin-a", "admin-r", 10))
    done = await run(store, fake, api=api)
    assert done.complete and store.notes[meetings_unit(HELD)] is None
    assert "sign_in" not in store.states[LISTING]


async def test_a_renewal_under_way_elsewhere_holds_off_and_a_cut_off_one_is_tried_once(
    home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every user goes through the saved mark: a fresh one means another renewal is under
    way; one past the lease was cut off (its refresh token may be spent), so the renewal is
    tried once more, and a refusal then saves "connect again"."""
    await home.put(saved("old-a", "old-r", 0.5) | {RENEWING: mark(NOW)})
    now = [NOW + timedelta(seconds=30)]
    signin, seen = sign_in(home, lambda _r: httpx.Response(400), monkeypatch, lambda: now[0])
    with pytest.raises(RenewalBusy):
        await signin.access()
    assert seen == []
    now[0] = NOW + signin.lease
    with pytest.raises(ReconnectNeeded):
        await signin.access()
    assert len(seen) == 1 and (await home.values())[RECONNECT] is True


async def test_repeated_answers_that_never_come_retry_exactly_once_then_stop(
    home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The mark records that the one try after a cut-off renewal is used: a second cut-off
    saves "connect again", and nothing calls the recorder's sign-in after that."""
    await home.put(saved("old-a", "old-r", 0.5))
    now = [NOW]

    def lost(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("lost", request=request)

    signin, seen = sign_in(home, lost, monkeypatch, lambda: now[0])
    with pytest.raises(RecorderError):
        await signin.access()
    assert (await home.values())[RENEWING] == mark(NOW)
    now[0] = NOW + signin.lease
    with pytest.raises(RecorderError):
        await signin.access()
    assert (await home.values())[RENEWING] == mark(now[0], retry=True)
    for step in (2, 3):
        now[0] = NOW + step * signin.lease
        with pytest.raises(ReconnectNeeded):
            await signin.access()
    assert len(seen) == 2, "exactly one retry"
    values = await home.values()
    assert values[RECONNECT] is True and RENEWING not in values


async def test_an_answer_that_never_comes_keeps_the_mark_until_the_lease_ends(
    home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    await home.put(saved("old-a", "old-r", 0.5))
    now = [NOW]
    calls: list[int] = []

    def flaky(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        if len(calls) == 1:
            raise httpx.ConnectError("lost", request=request)
        return renewal(request)

    signin, _ = sign_in(home, flaky, monkeypatch, lambda: now[0])
    with pytest.raises(RecorderError):
        await signin.access()
    assert (await home.values())[RENEWING] == mark(NOW), "the mark stays: the token may be spent"
    with pytest.raises(RenewalBusy):
        await signin.access()
    now[0] = NOW + signin.lease
    assert await signin.access() == "new-a" and RENEWING not in await home.values()


async def test_a_rate_limited_renewal_clears_its_mark_and_keeps_the_wait(
    home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    await home.put(saved("old-a", "old-r", 0.5))
    signin, _ = sign_in(
        home, lambda _r: httpx.Response(429, headers={"retry-after": "7200"}), monkeypatch
    )
    with pytest.raises(RateLimited) as limited:
        await signin.access()
    values = await home.values()
    assert limited.value.retry_after == 7200.0 and RENEWING not in values
    assert values["refresh_token"] == "old-r"


async def test_no_saved_sign_in_ends_the_pass_quietly(
    home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    signin, _ = sign_in(home, renewal, monkeypatch)
    fake = FakeRecorder()
    api = Connection(
        httpx.AsyncClient(transport=httpx.MockTransport(fake.handler)), URL, signin, 5.0
    )
    result = await run(FakeStore(), fake, api=api)
    assert result.failed == "no_sign_in" and fake.calls == []
    with pytest.raises(SignInMissing):
        await signin.access()


@pytest.mark.parametrize(
    "address",
    [
        "http://app.bluedothq.com/api/v1/mcp",
        "https://recorder.example.test/mcp",
        "https://app.bluedothq.com.example.test/mcp",
        "https://evilbluedothq.com/mcp",
        "https://app.bluedothq.com:8443/mcp",
        "https://user@app.bluedothq.com/mcp",
    ],
    ids=["plain-http", "another-host", "suffixed-host", "lookalike", "another-port", "userinfo"],
)
async def test_the_sign_in_s_secrets_go_to_the_recorder_s_https_hosts_alone(
    home: Home, monkeypatch: pytest.MonkeyPatch, address: str
) -> None:
    """A call anywhere but HTTPS to the recorder's domain is refused before the bearer
    token is put on it. A saved sign-in whose `token_url` is anywhere else is one Daimon
    can't use: when it next needs renewing no refresh token is sent, the renewal mark is
    cleared, and it is marked as needing connecting again, once."""
    fake = FakeRecorder(meetings={"m1": Meet(HELD)})
    api = Connection(
        httpx.AsyncClient(transport=httpx.MockTransport(fake.handler)),
        address,
        StubSignIn(),  # pyright: ignore[reportArgumentType]
        5.0,
    )
    result = await run(FakeStore(), fake, api=api)
    assert result.failed == "recorder_failed" and fake.calls == []

    await home.put(saved("old-a", "old-r", 0.5) | {"token_url": address})
    signin, seen = sign_in(home, renewal, monkeypatch)
    with pytest.raises(ReconnectNeeded):
        await signin.access()
    kept = await home.values()
    assert seen == [] and RENEWING not in kept and kept[RECONNECT] is True
    # The next pass reads "connect again" from the saved sign-in: no claim, no call.
    with pytest.raises(ReconnectNeeded):
        await signin.access()
    assert seen == [] and await home.values() == kept
    with pytest.raises(ValueError):
        Recorders(home.sessions, httpx.AsyncClient(follow_redirects=True), timeout_s=5.0)


async def test_a_pass_renews_through_the_copy_key_and_uses_the_new_token(
    home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    await home.put(saved("old-a", "old-r", 0.5))
    signin, _ = sign_in(home, renewal, monkeypatch)
    fake = FakeRecorder(meetings={"m1": Meet(HELD)})
    api = Connection(
        httpx.AsyncClient(transport=httpx.MockTransport(fake.handler)), URL, signin, 5.0
    )
    result = await run(FakeStore(), fake, api=api)
    assert result.complete and set(fake.tokens) == {"Bearer new-a"}
    assert home.saved[-1]["refresh_token"] == "new-r"
