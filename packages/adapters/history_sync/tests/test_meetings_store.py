"""The meetings pass against the real history store, as the worker's own login.

The pass itself is tested on an in-memory store (`test_meetings_source`); here the same
pass writes the real store through `store.Writer`, so the SQL behind each write is what
decides: what lands, what a rebuilt part holds, what the listing's end removes, and that
an erased person's lines never come back.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import httpx
import pytest
from daimon.adapters.history_sync import worker as worker_module
from daimon.adapters.history_sync.meetings_source import (
    Budget,
    Result,
    copy_meetings,
    recorder_waiting,
)
from daimon.adapters.history_sync.recorder import Recorders
from daimon.adapters.history_sync.store import MEETINGS, Writer, meetings_unit
from daimon.core import recorder_handover
from daimon.core._models import Tenant
from daimon.core.history_copy import RECORDER_KEY
from daimon.core.stores import history as history_store
from daimon.core.stores import space_keys
from daimon.core.stores.domain import TenantRow
from daimon.testing.factories import make_account
from sqlalchemy import text
from structlog.testing import capture_logs

from . import test_history_sync as chat
from .test_history_sync import World
from .test_meetings_source import (
    HELD,
    NOW,
    OTHER,
    FakeRecorder,
    Meet,
    clock,
    connect,
    saved,
)

world = chat.world  # the worker's store, as the chat copy's tests use it
ADA = "email::ada@example.test"


async def _pass(
    world: World, fake: FakeRecorder, held: frozenset[str] = frozenset({HELD})
) -> Result:
    async with Writer.hold(world.writer, world.tenant_id, MEETINGS, schema=world.schema) as writer:
        assert writer is not None
        return await copy_meetings(
            writer, connect(fake), held, budget=Budget(10, 50), stop=asyncio.Event(), clock=clock
        )


async def _parts(world: World) -> dict[str, list[str]]:
    """Each stored meeting's rebuilt part texts, in order."""
    rows = await world.rows(
        "SELECT i.ext_id, p.text FROM {s}.items i JOIN {s}.parts p"
        " ON p.tenant_id = i.tenant_id AND p.item_id = i.id ORDER BY i.ext_id, p.ord"
    )
    out: dict[str, list[str]] = {}
    for meeting, body in rows:
        out.setdefault(meeting, []).append(body)
    return out


async def _units(world: World) -> set[str]:
    return {u for (u,) in await world.rows("SELECT DISTINCT unit FROM {s}.items")}


async def test_the_pass_writes_the_store_and_removes_what_the_recorder_no_longer_shows(
    world: World,
) -> None:
    """A held meeting lands with its lines in a rebuilt part, and its collection's copy is
    complete; a personal recording and a meeting of a collection no Space holds never
    land. A meeting moved out, then the collection a Space lost, leave the store."""
    fake = FakeRecorder(
        meetings={"m1": Meet(HELD), "m2": Meet(HELD), "mine": Meet(None), "x": Meet(OTHER)}
    )
    result = await _pass(world, fake)
    assert result.complete and result.failed is None
    parts = await _parts(world)
    assert set(parts) == {"m1", "m2"}
    assert parts["m1"] == ["Decisions\nShip it\nPlan B\nAda: Hello all"]
    passes = await world.rows("SELECT unit, complete_at IS NOT NULL FROM {s}.passes")
    assert (meetings_unit(HELD), True) in passes

    fake.meetings["m2"].collection = OTHER
    await _pass(world, fake)
    assert set(await _parts(world)) == {"m1"}

    await _pass(world, fake, frozenset())
    assert await _units(world) == set()
    assert await world.rows("SELECT count(*) FROM {s}.meeting_lines") == [(0,)]


async def _erase(world: World, *keys: str) -> int:
    async with world.sessions.begin() as s:
        return (
            await s.execute(
                text(
                    f"SELECT {world.schema}.erase_person(CAST(:t AS uuid), CAST(:k AS text[]), NULL)"
                ),
                {"t": world.tenant_id, "k": list(keys)},
            )
        ).scalar_one()


async def _preview(world: World, *keys: str) -> int:
    async with world.sessions.begin() as s:
        return (
            await s.execute(
                text(f"SELECT {world.schema}.erase_preview(CAST(:t AS uuid), CAST(:k AS text[]))"),
                {"t": world.tenant_id, "k": list(keys)},
            )
        ).scalar_one()


async def _note(world: World, delivery: str, meeting: str, collection: str | None = HELD) -> bool:
    async with world.sessions.begin() as s:
        return await history_store.note_meeting_delivery(
            s,
            tenant_id=world.tenant_id,
            delivery_id=delivery,
            meeting_id=meeting,
            collection=collection,
            held=frozenset({HELD}),
            schema=world.schema,
        )


async def _rebuild(world: World) -> None:
    async with Writer.hold(world.writer, world.tenant_id, MEETINGS, schema=world.schema) as w:
        assert w is not None
        await w.rebuild()


async def test_an_erased_speaker_s_lines_go_and_never_come_back(world: World) -> None:
    """Erasure removes the lines the person spoke and cuts their name from the rest and the
    title; the record kept for the meeting applies to every later copy, even one whose
    participant list no longer names them."""
    said = (("Ada", "Hello all"), ("Ben", "Thanks Ada, noted."))
    fake = FakeRecorder(meetings={"m1": Meet(HELD, title="Ada's review", said=said)})
    await _pass(world, fake)
    assert await _preview(world, ADA) == 1, "one spoken line would go"
    assert await _erase(world, ADA) == 1
    await _rebuild(world)
    assert (await _parts(world))["m1"] == [
        "Decisions\nShip it\nPlan B\nBen: Thanks former member, noted."
    ]
    titles: list[Any] = await world.rows("SELECT title FROM {s}.items")
    assert titles == [("former member's review",)]
    stored = await world.rows("SELECT name IS NOT NULL, whole FROM {s}.meeting_erasures")
    assert stored == [(True, False)], "digests only, by lines"

    assert await _note(world, "msg_1", "m1", None), "the stored meeting's collection is held"
    assert not await _note(world, "msg_1", "m1", None), "a replayed delivery changes nothing"
    fake.meetings["m1"].title = "Ada's review, again"
    fake.meetings["m1"].people = ()
    await _pass(world, fake)
    assert fake.reads().count("m1") == 2, "the noted meeting was read again"
    assert (await _parts(world))["m1"] == [
        "Decisions\nShip it\nPlan B\nBen: Thanks former member, noted."
    ]
    assert await world.rows("SELECT title FROM {s}.items") == [("former member's review, again",)]
    assert await world.rows("SELECT count(*) FROM {s}.meeting_people") == [(0,)]


@pytest.mark.parametrize(
    ("people", "said"),
    [
        pytest.param(
            (("ada@example.test", "Ada"), ("ada.b@example.test", "Ada")),
            (("Ada", "Hello"),),
            id="two-people-one-name",
        ),
        pytest.param((("ada@example.test", "Ada"),), (("Speaker 1", "Hello"),), id="no-label"),
        pytest.param(
            (("ada@example.test", "Ada"),), (("Ada", "Hello"), ("ADA", "Bye")), id="two-labels"
        ),
        pytest.param((("ada@example.test", "Ada J."),), (("Ada J.", "Hello"),), id="ends-in-stop"),
        pytest.param((("ada@example.test", "Zoë"),), (("Zoë", "Hello"),), id="other-letters"),
    ],
)
async def test_where_the_lines_cannot_be_told_apart_the_whole_meeting_goes_and_stays_out(
    world: World, people: tuple[tuple[str, str], ...], said: tuple[tuple[str, str], ...]
) -> None:
    ben = Meet(HELD, people=(("ben@example.test", "Ben"),), said=(("Ben", "Hi"),))
    fake = FakeRecorder(meetings={"m1": Meet(HELD, people=people, said=said), "m2": ben})
    await _pass(world, fake)
    assert await _preview(world, ADA) == 1, "one whole meeting would go"
    assert await _erase(world, ADA) == 1
    assert set(await _parts(world)) == {"m2"}
    assert await world.rows("SELECT name, whole FROM {s}.meeting_erasures") == [(None, True)]
    assert await _note(world, "msg_1", "m1")
    fake.calls.clear()
    result = await _pass(world, fake)
    assert fake.reads() == [] and set(await _parts(world)) == {"m2"}, "never read again"
    assert result.deliveries == 1


async def test_a_person_erased_before_a_meeting_is_first_copied_is_cut_from_it(
    world: World,
) -> None:
    await _erase(world, ADA)
    fake = FakeRecorder(
        meetings={
            "m1": Meet(HELD, said=(("Ada", "Hi"), ("Ben", "Hi Ada"))),
            "m2": Meet(HELD, people=(("ada@example.test", "Ada"), ("x@example.test", "Ada"))),
        }
    )
    await _pass(world, fake)
    assert await _parts(world) == {"m1": ["Decisions\nShip it\nPlan B\nBen: Hi former member"]}


async def test_an_unchanged_meeting_read_again_invalidates_nothing(world: World) -> None:
    said = tuple((("Ada", "Ben")[i % 2], f"line {i} " + "word " * 60) for i in range(12))
    fake = FakeRecorder(meetings={"m1": Meet(HELD, said=said)})
    await _pass(world, fake)
    before = await world.rows(
        "SELECT p.id, p.need, p.text, i.stamp FROM {s}.parts p JOIN {s}.items i"
        " ON i.tenant_id = p.tenant_id AND i.id = p.item_id ORDER BY p.ord"
    )
    assert len(before) > 1, "a meeting of several parts"
    assert await _note(world, "msg_1", "m1")
    result = await _pass(world, fake)
    assert fake.reads().count("m1") == 2 and result.put == 0
    after = await world.rows(
        "SELECT p.id, p.need, p.text, i.stamp FROM {s}.parts p JOIN {s}.items i"
        " ON i.tenant_id = p.tenant_id AND i.id = p.item_id ORDER BY p.ord"
    )
    assert after == before, "no text emptied, no version bumped"


async def test_a_long_line_is_cut_at_a_sentence_and_keeps_its_speaker(world: World) -> None:
    long = " ".join(f"Sentence {i} is here." for i in range(120))
    fake = FakeRecorder(meetings={"m1": Meet(HELD, said=(("Ada", long),))})
    await _pass(world, fake)
    parts = (await _parts(world))["m1"]
    assert len(parts) > 2 and all(len(p) <= 1100 for p in parts)
    assert all(p.startswith(("Ada: ", "Decisions")) for p in parts)
    assert all(line.endswith(".") for p in parts for line in p.split("\n") if "Sentence" in line)


async def test_deliveries_are_kept_only_for_held_collections_and_within_bounds(
    world: World,
) -> None:
    assert not await _note(world, "d1", "m9", OTHER), "a collection no Space holds"
    assert not await _note(world, "d2", "m9", None), "an unknown meeting naming no collection"
    assert await _note(world, "d3", "m9", HELD)
    async with world.sessions.begin() as s:
        for name, at, n in (("old", "now() - interval '8 days'", 5), ("q", "now()", 999)):
            await s.execute(
                text(
                    f"INSERT INTO {world.schema}.meeting_deliveries"
                    " (tenant_id, delivery, meeting, received_at)"
                    f" SELECT CAST(:t AS uuid), '{name}-' || g, 'm9', {at}"
                    f" FROM generate_series(1, {n}) g"
                ),
                {"t": world.tenant_id},
            )
    assert not await _note(world, "d4", "m9", HELD), "a full queue takes no more"
    unread = await world.rows("SELECT count(*) FROM {s}.meeting_deliveries WHERE read_at IS NULL")
    assert unread == [(1000,)], "the expired ones went"

    # Admission is one at a time: of six deliveries at once with room for three, exactly
    # three are kept, and none that waits is pushed out.
    await _sql(world, "DELETE FROM {s}.meeting_deliveries WHERE delivery IN ('q-1', 'q-2', 'q-3')")
    taken = await asyncio.gather(*(_note(world, f"c{i}", "m9", HELD) for i in range(6)))
    assert sum(taken) == 3
    unread = await world.rows("SELECT count(*) FROM {s}.meeting_deliveries WHERE read_at IS NULL")
    assert unread == [(1000,)]

    # Every pass's read of the waiting deliveries forgets the ones done with, though no
    # delivery or acknowledgement came: unread for 7 days, or read a day ago.
    await _sql(
        world,
        "UPDATE {s}.meeting_deliveries SET received_at = now() - interval '8 days'"
        " WHERE delivery LIKE 'q-%'",
    )
    await _sql(
        world,
        "UPDATE {s}.meeting_deliveries SET read_at = now() - interval '2 days'"
        " WHERE delivery LIKE 'c%'",
    )
    async with Writer.hold(world.writer, world.tenant_id, MEETINGS, schema=world.schema) as w:
        assert w is not None
        waiting = await w.meeting_changes(10)
    assert [meeting for _, meeting, _ in waiting] == ["m9"]
    assert await world.rows("SELECT delivery FROM {s}.meeting_deliveries") == [("d3",)]


async def _sql(world: World, statement: str) -> None:
    async with world.sessions.begin() as s:
        await s.execute(text(statement.format(s=world.schema)))


@dataclass
class _Recording:
    """The worker with a fake recorder, a held collection and a token near its end saved."""

    fake: FakeRecorder
    tokens: list[httpx.Request]
    recorders: Recorders

    def calls(self) -> int:
        return len(self.fake.calls) + len(self.fake.tokens) + len(self.tokens)


async def _recording(
    world: World,
    monkeypatch: pytest.MonkeyPatch,
    person: Callable[[httpx.Request], httpx.Response] | None = None,
) -> _Recording:
    """`person` answers the renewal of a person's own sign-in (its refresh token starts
    `person-r`), when given."""

    async def held(*_args: Any) -> frozenset[str]:
        return frozenset({HELD})

    monkeypatch.setattr(worker_module, "held_collections", held)
    fake = FakeRecorder(meetings={"m1": Meet(HELD)})
    tokens: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/token":
            tokens.append(request)
            if person is not None and b"person-r" in request.content:
                return person(request)
            return httpx.Response(200, json={"access_token": "new-a", "expires_in": 900})
        return fake.handler(request)

    http = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    # Saved as the switch saves it: the operator's hand-over, which sends nothing itself.
    file = recorder_handover.parse({"workspace": saved("a", "r", 0.5)})
    said = await recorder_handover.hand_over(
        world.sessions, world.tenant_id, file, http, dry_run=False
    )
    assert [r.outcome for r in said] == ["saved"] and fake.calls == [] and tokens == []
    return _Recording(fake, tokens, Recorders(world.sessions, http, timeout_s=5.0, clock=clock))


async def _near_its_end(world: World) -> None:
    """A saved sign-in whose token any call would renew first."""
    async with world.sessions.begin() as s:
        await space_keys.save_copy_key(
            s, tenant_id=world.tenant_id, name=RECORDER_KEY, values=saved("a", "r", 0.5)
        )


async def test_the_recorder_is_called_only_while_history_search_is_report_only_or_on(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A copy kept for Spaces alone never calls the recorder: with `history_search` Off the
    worker sends it nothing, not even a sign-in renewal, and removes the meetings copy."""
    rec = await _recording(world, monkeypatch)
    await world.switch("spaces", "on")
    await world.switch("history_search", "shadow")
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    assert set(await _parts(world)) == {"m1"} and len(rec.tokens) == 1

    await world.switch("history_search", "off")
    await _near_its_end(world)
    before = rec.calls()
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    assert rec.calls() == before
    assert await _units(world) == set() and await _parts(world) == {}


@pytest.mark.parametrize("off", ["both switches", "a failing chat pass"])
async def test_meetings_are_removed_at_off_whatever_the_chat_copy_does(
    world: World, monkeypatch: pytest.MonkeyPatch, off: str
) -> None:
    """The meetings step runs on its own: with both switches Off (no chat copy kept), and
    with Spaces On while the chat pass fails, the meetings copy is removed with no call to
    the recorder. Once nothing is left, later passes do not open the copy at all."""
    rec = await _recording(world, monkeypatch)
    await world.switch("spaces", "on")
    await world.switch("history_search", "shadow")
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    assert set(await _parts(world)) == {"m1"}

    await world.switch("history_search", "off")
    if off == "both switches":
        await world.switch("spaces", "off")
    else:

        async def broken(*_args: Any) -> None:
            raise RuntimeError("the chat pass failed")

        monkeypatch.setattr(worker_module.HistorySync, "_copy_discord", broken)
    await _near_its_end(world)
    before = rec.calls()
    worker = world.worker(at=NOW, recorder=rec.recorders)
    await worker.pass_once()
    assert rec.calls() == before
    assert await _units(world) == set() and await _parts(world) == {}
    await worker.pass_once()  # finds nothing left
    world.connections.clear()
    await worker.pass_once()
    assert world.connections == [] and rec.calls() == before


async def test_a_person_s_own_sign_in_is_kept_alive_only_while_history_search_copies(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each pass renews a person's own recorder sign-in when it is due, while
    `history_search` is Report only or On; at Off, or with the recorder not set up, nothing
    is sent for it."""
    rec = await _recording(world, monkeypatch)
    async with world.sessions.begin() as s:
        tenant = await s.get(Tenant, world.tenant_id)
        assert tenant is not None
        account = await make_account(s, tenant=TenantRow.model_validate(tenant))
        await space_keys.save_person_copy_key(
            s,
            tenant_id=world.tenant_id,
            account_id=account.id,
            name=RECORDER_KEY,
            access_token="person-a",
            refresh_token="person-r",
            client_id="client-1",
            token_endpoint="https://signin.bluedothq.com/token",
            expires_at=NOW + timedelta(seconds=30),
        )
    await world.switch("history_search", "off")
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    await world.worker(at=NOW).pass_once()
    assert not [r for r in rec.tokens if b"person-r" in r.content]

    await world.switch("history_search", "shadow")
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    sent = [r for r in rec.tokens if b"person-r" in r.content]
    assert len(sent) == 1 and sent[0].url.host == "signin.bluedothq.com"
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    assert len([r for r in rec.tokens if b"person-r" in r.content]) == 1, "fresh now"


async def test_recordings_in_no_collection_are_copied_only_while_someone_can_open_them(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A recording in no collection is copied only while someone in the workspace has their
    own sign-in to the recorder, kept under the unit no Space holds with the people it is
    for (never its participants). Erasing one of them takes them off it; once nobody has a
    sign-in, the next pass removes every such copy and its people."""
    rec = await _recording(world, monkeypatch)
    rec.fake.personal = True
    rec.fake.meetings["mine"] = Meet(
        None, people=(("Pat@Example.test", "Pat"),), shared=({"email": "Ana@Example.test"},)
    )
    await world.switch("spaces", "on")
    await world.switch("history_search", "shadow")
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    assert set(await _parts(world)) == {"m1"}

    async with world.sessions.begin() as s:
        tenant = await s.get(Tenant, world.tenant_id)
        assert tenant is not None
        account = await make_account(s, tenant=TenantRow.model_validate(tenant))
        await space_keys.save_person_copy_key(
            s,
            tenant_id=world.tenant_id,
            account_id=account.id,
            name=RECORDER_KEY,
            access_token="person-a",
            refresh_token="person-r",
            client_id="client-1",
            token_endpoint="https://signin.bluedothq.com/token",
            expires_at=NOW + timedelta(hours=1),
        )
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    assert set(await _parts(world)) == {"m1", "mine"}
    viewers = (
        "SELECT i.unit, v.person, v.uploader FROM {s}.meeting_viewers v"
        " JOIN {s}.items i ON i.id = v.item_id ORDER BY 2"
    )
    assert await world.rows(viewers) == [
        (meetings_unit(""), "email::ana@example.test", False),
        (meetings_unit(""), "email::uma@example.test", True),
    ]
    assert await _erase(world, "email::ana@example.test") == 0, "no copied text was hers"
    assert await world.rows("SELECT person FROM {s}.meeting_viewers") == [
        ("email::uma@example.test",)
    ]
    # Its uploader erased: the recording goes whole, and no later pass reads it again.
    assert await _preview(world, "email::uma@example.test") == 1
    assert await _erase(world, "email::uma@example.test") == 1
    assert set(await _parts(world)) == {"m1"}
    rec.fake.calls.clear()
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    assert "mine" not in rec.fake.reads() and set(await _parts(world)) == {"m1"}

    async with world.sessions.begin() as s:
        found = await space_keys.read_person_copy_key(
            s, tenant_id=world.tenant_id, account_id=account.id, name=RECORDER_KEY
        )
        assert found is not None
        await space_keys.delete_person_copy_key(
            s, tenant_id=world.tenant_id, name=RECORDER_KEY, version=found.version
        )
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    assert set(await _parts(world)) == {"m1"}
    assert await world.rows("SELECT count(*) FROM {s}.meeting_viewers") == [(0,)]


async def _signed_in(world: World, *ends: timedelta) -> None:
    """A person with their own sign-in per end, its refresh token `person-r<n>`, ending at
    `NOW + end`: long before the database's now, so each is due."""
    async with world.sessions.begin() as s:
        tenant = await s.get(Tenant, world.tenant_id)
        assert tenant is not None
        for n, end in enumerate(ends):
            account = await make_account(s, tenant=TenantRow.model_validate(tenant))
            await space_keys.save_person_copy_key(
                s,
                tenant_id=world.tenant_id,
                account_id=account.id,
                name=RECORDER_KEY,
                access_token=f"person-a{n}",
                refresh_token=f"person-r{n}",
                client_id="client-1",
                token_endpoint="https://signin.bluedothq.com/token",
                expires_at=NOW + end,
            )


def _renewed(rec: _Recording) -> list[str]:
    """The people's refresh tokens sent, in order."""
    return [
        part.split("=", 1)[1]
        for r in rec.tokens
        for part in r.content.decode().split("&")
        if part.startswith("refresh_token=person-r")
    ]


async def test_the_keep_alive_takes_a_bounded_batch_soonest_end_first_and_goes_on_next_pass(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A pass renews at most its batch of people, the sign-in ending soonest first, and
    starts none once its time is spent; a renewed one's end moves on, so the people not
    reached come first on the next pass."""
    rec = await _recording(world, monkeypatch)
    await _signed_in(world, *(timedelta(minutes=m) for m in (4, 0, 3, 1, 2)))
    await world.switch("history_search", "shadow")
    ticks = [0.0]
    real = rec.recorders.keep_alive

    async def slow(tenant_id: Any, account_id: Any) -> Any:
        ticks[0] += 20.0  # each renewal takes 20 s of the pass's time
        return await real(tenant_id, account_id)

    monkeypatch.setattr(rec.recorders, "keep_alive", slow)

    def worker(**kw: Any) -> worker_module.HistorySync:
        return world.worker(at=NOW, recorder=rec.recorders, elapsed=lambda: ticks[0], **kw)

    await worker(sign_ins=2).pass_once()
    assert _renewed(rec) == ["person-r1", "person-r3"]
    with capture_logs() as logs:
        await worker(sign_in_seconds=30.0).pass_once()
    assert _renewed(rec)[2:] == ["person-r4", "person-r2"], "the time ran out at the third"
    (kept,) = [e for e in logs if e["event"] == "history_sync.sign_ins_kept"]
    assert (kept["fresh"], kept["left"]) == (2, 3), "two renewed, three left for later"
    await worker().pass_once()
    assert _renewed(rec)[4:] == ["person-r0"]


async def test_people_whose_renewal_fails_never_hold_the_others_back(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each person a pass starts counts as tried in the round, whatever came of it: after a
    whole batch whose renewals fail, the next pass takes the person after them, not that
    batch again. Once everyone has been tried, a new round starts from the soonest end."""

    def two_fail(request: httpx.Request) -> httpx.Response:
        if b"person-r2" not in request.content:
            return httpx.Response(500)
        return httpx.Response(200, json={"access_token": "person-new", "expires_in": 900})

    rec = await _recording(world, monkeypatch, person=two_fail)
    await _signed_in(world, *(timedelta(minutes=m) for m in (0, 1, 2)))
    await world.switch("history_search", "shadow")
    worker = world.worker(at=NOW, recorder=rec.recorders, sign_ins=2)
    await worker.pass_once()
    assert _renewed(rec) == ["person-r0", "person-r1"]
    await worker.pass_once()
    assert _renewed(rec)[2:] == ["person-r2"], "the one after the failed batch"
    with capture_logs() as logs:
        await worker.pass_once()
    (kept,) = [e for e in logs if e["event"] == "history_sync.sign_ins_kept"]
    assert kept.get("busy") == 2, "a new round: the two that failed, their renewals still marked"


@pytest.mark.parametrize("asked_by", ["a person's renewal", "the meetings copy"])
async def test_nothing_is_sent_while_the_recorder_s_asked_wait_lasts(
    world: World, monkeypatch: pytest.MonkeyPatch, asked_by: str
) -> None:
    """The recorder's asked wait is one rule for the workspace: asked for by a person's
    renewal or by the meetings copy, it is kept, and until it ends neither the copy nor
    anyone's renewal sends anything to the recorder."""

    def limited(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"retry-after": "120"})

    rec = await _recording(
        world, monkeypatch, person=limited if asked_by == "a person's renewal" else None
    )
    if asked_by == "the meetings copy":
        rec.fake.limit_after = 0
    await _signed_in(world, timedelta(0))
    await world.switch("history_search", "shadow")
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    sent = _renewed(rec)
    assert sent == (["person-r0"] if asked_by == "a person's renewal" else [])
    async with Writer.hold(world.writer, world.tenant_id, MEETINGS, schema=world.schema) as w:
        assert w is not None
        assert await recorder_waiting(w, lambda: NOW) == NOW + timedelta(seconds=120)

    before = rec.calls()
    await world.worker(at=NOW + timedelta(seconds=119), recorder=rec.recorders).pass_once()
    assert rec.calls() == before, "nothing during the wait"
    await world.worker(at=NOW + timedelta(seconds=121), recorder=rec.recorders).pass_once()
    assert rec.calls() > before
