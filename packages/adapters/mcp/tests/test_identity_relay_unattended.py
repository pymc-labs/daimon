"""Where Spaces is On, a routine, a queued continuation, a watch report and a helper's turn
are decided once, against the binding the relay verified.

Each call goes through the real relay. Between the relay's own check of the caller and the
decision's snapshot, the test changes one thing the call is bound to, or moves the clock past
an expiry: the decision checks the caller again in its snapshot, at its one clock, and places
the call nowhere (`contained`), never where the change points. Every other claim stays what
the same call signs unchanged.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import dataclasses
import datetime as dt
import uuid
from collections.abc import Awaitable, Callable

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import httpx
import pytest
from daimon.adapters.mcp import identity_relay
from daimon.core import place_decision
from daimon.core.errors import WatchFeatureUnreadable
from daimon.core.mcp_identity import (
    RelayBinding,
    generate_signing_key,
    routine_conversation,
    routine_destination_key,
)
from daimon.core.stores import watches
from daimon.core.stores.discord_raw_facts import Channel
from daimon.core.stores.domain import FeatureTarget, Role, helper_thread_key
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import get_routine
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import bind_origin_session, create_origin
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_identity_relay import (
    SERVER,
    _call,
    _chat_session,
    _colleague,
    _dm_fire,
    _identity,
    _owner,
    _Person,
    _person,
    _post,
    _relay,
    _routine,
    _sent_meta,
    _token,
    _tool_call,
    _Upstream,
)
from .test_identity_relay_room import GUILD, _routine_token, _spaces
from .test_identity_relay_wake import (
    NEW_THREAD,
    REPORT_PARENT,
    REPORT_THREAD,
    _continuation,
    _fired,
    _report_turn,
)

Sessions = async_sessionmaker[AsyncSession]
ALL = SERVER.model_copy(
    update={"wake_claims": True, "routine_claims": True, "dm_routine_claims": True}
)
#: guild-1's facts (`GUILD`) with the rooms and threads these callers post to: the report
#: watch's room, the thread its firing made, and the timer's thread under `chan-1`.
FACTS = dataclasses.replace(
    GUILD,
    channels=(
        *GUILD.channels,
        Channel("chan-1-thr", 11, "chan-1", "timer"),
        Channel(REPORT_PARENT, 0, None, "reports"),
        Channel(REPORT_THREAD, 11, REPORT_PARENT, "watched"),
        Channel(NEW_THREAD, 11, REPORT_PARENT, "report"),
    ),
)
#: Claims that differ on every token.
_PER_TOKEN = {"iat", "exp", "jti", "nbf"}
#: How far the clock moves while the decision reads; expiries set inside it lapse.
_STEP = dt.timedelta(seconds=60)


async def _sql(factory: Sessions, sql: str, **params: object) -> None:
    async with factory() as db, db.begin():
        await db.execute(text(sql), params)


class _Journey:
    """One caller: its credential, and whether it posts to its owner's DM (where `contained`
    names no person, as the claims have always done for a room that is not `dm`)."""

    def __init__(self, token: str, *, dm: bool) -> None:
        self.token, self.dm = token, dm


async def _watch_report_dm(factory: Sessions, person: _Person) -> _Journey:
    _, key = await _fired(factory, person, "dm")
    return _Journey(await _report_turn(factory, person, key, dm=True), dm=True)


async def _watch_report_thread(factory: Sessions, person: _Person) -> _Journey:
    _, key = await _fired(factory, person, "new_thread")
    return _Journey(await _report_turn(factory, person, key, dm=False), dm=False)


async def _watch_report_here(factory: Sessions, person: _Person) -> _Journey:
    """A watch's report in the thread it watches, on that thread's session: the report row
    claimed under its lease and the turn that took the claim's owner as its id."""
    _, key = await _fired(factory, person, "thread")
    now, owner = dt.datetime.now(dt.UTC), uuid.uuid4()
    async with factory() as db, db.begin():
        mapping = (
            await db.execute(
                text("SELECT id FROM thread_sessions WHERE thread_id = :t"), {"t": REPORT_THREAD}
            )
        ).scalar_one()
        origin = await create_origin(
            db, tenant_id=person.tenant_id, account_id=person.account_id, platform="discord",
            parent_channel_id=REPORT_PARENT, thread_id=REPORT_THREAD,
            responder_ma_agent_id="agent_a", responder_name="Helper",
            configuration_target_ma_agent_id=None, configuration_target_name=None,
            role=Role.USER, expires_at=now + dt.timedelta(hours=1), now=now,
            sender_foreign=False, shared_channel=False, attended=False,
            platform_channel_id=REPORT_THREAD, origin_id=owner,
        )  # fmt: skip
        await bind_origin_session(
            db, origin_id=origin.id, chat_session_id="g-here", human_invocation=False
        )
        await db.execute(
            text(
                "UPDATE task_continuations SET status = 'claimed', claimed_at = :now,"
                " started_at = :now, lease_owner = :owner, lease_expires_at = :until,"
                " attempts = 1 WHERE idempotency_key = :key"
            ),
            {"now": now, "owner": owner.hex, "until": now + dt.timedelta(minutes=5), "key": key},
        )
    token = await _token(factory, person, RelayBinding("Agent A", mapping, grant="g-here"))
    return _Journey(token, dm=False)


async def _new_session(factory: Sessions, person: _Person) -> None:
    """The watched thread's session replaced: the calling one is gone, a new one is live,
    and the watch moved to it."""
    async with factory() as db, db.begin():
        await db.execute(
            text("UPDATE thread_sessions SET status = 'dead' WHERE thread_id = :t"),
            {"t": REPORT_THREAD},
        )
        await create_thread_session(
            db, tenant_id=person.tenant_id, platform="discord", thread_id=REPORT_THREAD,
            account_id=person.account_id, ma_session_id="sess_new", ma_agent_id="agent_a",
            channel_id=REPORT_PARENT,
        )  # fmt: skip
        await db.execute(text("UPDATE watches SET session_id = 'sess_new'"))


async def _timer(factory: Sessions, person: _Person) -> _Journey:
    token = await _continuation(factory, person, thread="chan-1-thr", parent="chan-1")
    return _Journey(token, dm=False)


async def _channel_routine(factory: Sessions, person: _Person) -> _Journey:
    routine_id = await _routine(
        factory, person, destination_kind="channel", destination_id="chan-1"
    )
    async with factory() as db:
        row = await get_routine(db, routine_id, tenant_id=person.tenant_id)
    assert row is not None
    token = await _routine_token(
        factory, person, routine_id, owner="user-1", destination=routine_destination_key(row)
    )
    return _Journey(token, dm=False)


async def _dm_routine(factory: Sessions, person: _Person) -> _Journey:
    _, combined, _ = await _dm_fire(factory, person)
    return _Journey(combined, dm=True)


async def _helper(factory: Sessions, person: _Person) -> _Journey:
    """A turn another agent asked for in `chan-1`, holding the session's grant."""
    session = helper_thread_key("chan-1", "agent_a")
    token, _ = await _chat_session(factory, person, session, turn=False, grant="g-help")
    now = dt.datetime.now(dt.UTC)
    async with factory() as db, db.begin():
        origin = await create_origin(
            db, tenant_id=person.tenant_id, account_id=person.account_id, platform="discord",
            parent_channel_id="chan-1", thread_id="chan-1", responder_ma_agent_id="agent_a",
            responder_name="Helper", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER,
            expires_at=now + dt.timedelta(hours=1), now=now, sender_foreign=False,
            shared_channel=False, platform_channel_id="chan-1", helper_of=uuid.uuid4(),
        )  # fmt: skip
        await bind_origin_session(
            db, origin_id=origin.id, chat_session_id="g-help", human_invocation=False
        )
    return _Journey(token, dm=False)


async def _persons_turn(factory: Sessions, person: _Person) -> _Journey:
    """A person's own turn in `chan-1`, started by their message, holding the session's grant."""
    token, _ = await _chat_session(factory, person, "chan-1", grant="g-1")
    return _Journey(token, dm=False)


_JOURNEYS: dict[str, Callable[[Sessions, _Person], Awaitable[_Journey]]] = {
    "person's turn": _persons_turn,
    "watch report to a DM": _watch_report_dm,
    "watch report in its new thread": _watch_report_thread,
    "watch report in its own thread": _watch_report_here,
    "timer continuation": _timer,
    "channel routine": _channel_routine,
    "DM routine": _dm_routine,
    "helper turn": _helper,
}

#: A change made in Python, for the person whose world it is.
Change = Callable[[Sessions, _Person], Awaitable[None]]

#: One change per thing a call is bound to, made after the relay checked the caller and
#: before the decision's snapshot. `time` sets the expiry it names inside the clock's step.
_CHANGES: list[tuple[str, str, str | Change]] = [
    ("watch report to a DM", "delivery", "UPDATE watches SET delivery = 'new_thread'"),
    ("watch report to a DM", "owner", "UPDATE watches SET owner_external_id = 'user-9'"),
    ("watch report to a DM", "session", "UPDATE watch_firings SET delivery_session_id = 'x'"),
    ("watch report to a DM", "revision", "UPDATE watches SET revision = revision + 1"),
    ("watch report to a DM", "lease", "UPDATE task_continuations SET lease_owner = 'other'"),
    ("watch report to a DM", "time", "watches.expires_at"),
    ("watch report to a DM", "lease time", "task_continuations.lease_expires_at"),
    ("watch report in its new thread", "delivery", "UPDATE watch_firings SET delivery_thread_id = '4999'"),
    ("watch report in its new thread", "revision", "UPDATE watches SET revision = revision + 1"),
    ("watch report in its new thread", "lease", "UPDATE task_continuations SET lease_owner = 'x'"),
    ("watch report in its new thread", "time", "watches.expires_at"),
    ("watch report in its own thread", "revision", "UPDATE watches SET revision = revision + 1"),
    ("watch report in its own thread", "delivery", "UPDATE watches SET delivery = 'new_thread', session_id = NULL"),
    ("watch report in its own thread", "session", _new_session),
    ("watch report in its own thread", "time", "watches.expires_at"),
    ("timer continuation", "lease", "UPDATE task_continuations SET lease_owner = 'other'"),
    ("timer continuation", "session", "UPDATE turn_origins SET chat_session_id = 'g-other'"),
    ("timer continuation", "time", "task_continuations.lease_expires_at"),
    ("channel routine", "owner", "UPDATE routines SET created_by_user_id = 'user-9'"),
    ("channel routine", "revision", "UPDATE routines SET trigger_message = 'again', updated_at = now() + interval '1 second'"),
    ("channel routine", "destination", "UPDATE routines SET destination_id = 'chan-2'"),
    ("channel routine", "fire", "DELETE FROM lead_intake_executions"),
    ("channel routine", "time", "lead_intake_executions.expires_at"),
    ("DM routine", "revision", "UPDATE routines SET trigger_message = 'again', updated_at = now() + interval '1 second'"),
    ("DM routine", "session", "UPDATE turn_origins SET chat_session_id = 'g-other'"),
    ("DM routine", "fire", "DELETE FROM lead_intake_executions"),
    ("DM routine", "time", "lead_intake_executions.expires_at"),
    ("person's turn", "session", "UPDATE turn_origins SET chat_session_id = 'g-other'"),
    ("person's turn", "time", "turn_origins.expires_at"),
    ("helper turn", "session", "UPDATE turn_origins SET chat_session_id = 'g-other'"),
    ("helper turn", "time", "turn_origins.expires_at"),
]  # fmt: skip


async def _signed(
    factory: Sessions,
    journey: _Journey,
    *,
    clock: Callable[[], dt.datetime],
    monkeypatch: pytest.MonkeyPatch,
    server: object = ALL,
    body: str | None = None,
) -> tuple[dict[str, object], list[place_decision.PlaceDecision], httpx.Request]:
    """The claims one call signs, the decisions it made, and the request forwarded."""
    decide = identity_relay.decide_operation
    made: list[place_decision.PlaceDecision] = []

    async def counted(*args: object, **kwargs: object) -> place_decision.PlaceDecision:
        found = await decide(*args, **kwargs)  # type: ignore[arg-type]
        made.append(found)
        return found

    monkeypatch.setattr(identity_relay, "decide_operation", counted)
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(factory, upstream, key, server, clock=clock) as client:  # type: ignore[arg-type]
        await (_call(client, journey.token) if body is None else _post(client, journey.token, body))
    monkeypatch.setattr(identity_relay, "decide_operation", decide)
    (sent,) = upstream.requests
    claims = _identity(sent, key)
    return {k: v for k, v in claims.items() if k not in _PER_TOKEN}, made, sent


def _after_the_switch(monkeypatch: pytest.MonkeyPatch, then: Callable[[], Awaitable[None]]) -> None:
    """Run `then` once the decision has read the switch, before its snapshot."""
    read = place_decision.spaces_on

    async def changed(session: AsyncSession, tenant_id: uuid.UUID) -> bool:
        monkeypatch.setattr(place_decision, "spaces_on", read)
        on = await read(session, tenant_id)
        await then()
        return on

    monkeypatch.setattr(place_decision, "spaces_on", changed)


def _contained(unchanged: dict[str, object], journey: _Journey) -> dict[str, object]:
    """What `unchanged` signs placed nowhere: room `contained`. Only room `dm` names a DM's
    owner as the person, so a DM caller names none, and a DM routine's owner is then its own
    claim, as for a routine posting to a room."""
    expected = {**unchanged, "room": "contained"}
    if journey.dm:
        sub = expected.pop("sub")
        if "routine" in expected:
            expected["owner"] = sub
    return expected


async def _world(factory: Sessions, name: str, switch: str | None) -> tuple[_Person, _Journey]:
    person = await (_owner if name == "DM routine" else _person)(factory)
    await _spaces(factory, person, switch, guild=FACTS)
    return person, await _JOURNEYS[name](factory, person)


@pytest.fixture(autouse=True)
def _watches_on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")


@pytest.mark.parametrize(
    ("name", "change", "how"), _CHANGES, ids=[f"{n}: {c}" for n, c, _ in _CHANGES]
)
async def test_a_binding_changed_during_the_decision_places_the_call_nowhere(
    db_session_factory: Sessions,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    change: str,
    how: str | Change,
) -> None:
    """The same call unchanged is placed where it posts; changed between the relay's check
    and the snapshot it is `contained`, with exactly one decision and every other claim as
    the unchanged call signs it (a DM's owner aside: only room `dm` names the owner)."""
    factory = db_session_factory
    person, journey = await _world(factory, name, "on")
    start = dt.datetime.now(dt.UTC)
    now = [start]

    def clock() -> dt.datetime:
        return now[0]

    unchanged, made, _ = await _signed(factory, journey, clock=clock, monkeypatch=monkeypatch)
    assert len(made) == 1 and unchanged.get("room") not in (None, "contained"), unchanged

    if isinstance(how, str) and change.endswith("time"):
        table, column = how.split(".")
        await _sql(factory, f"UPDATE {table} SET {column} = :t", t=start + _STEP / 2)

        async def then() -> None:
            now[0] = start + _STEP
    else:

        async def then() -> None:
            await (_sql(factory, how) if isinstance(how, str) else how(factory, person))

    _after_the_switch(monkeypatch, then)
    during, made, _ = await _signed(factory, journey, clock=clock, monkeypatch=monkeypatch)

    expected = _contained(unchanged, journey)
    assert [type(d) for d in made] == [place_decision.Unplaced]
    assert during == expected, during


@pytest.mark.parametrize("name", list(_JOURNEYS))
@pytest.mark.parametrize("switch", [None, "off", "shadow"])
async def test_without_spaces_on_a_change_during_the_switch_read_signs_as_before(
    db_session_factory: Sessions, monkeypatch: pytest.MonkeyPatch, name: str, switch: str | None
) -> None:
    """Off, unset and Report only read the switch alone: a change made while it is read
    does not reach the call, which signs what it signed when the relay checked it."""
    factory = db_session_factory
    _, journey = await _world(factory, name, switch)
    clock = lambda: dt.datetime.now(dt.UTC)  # noqa: E731
    before, made, _ = await _signed(factory, journey, clock=clock, monkeypatch=monkeypatch)
    sql = next(
        how for n, _, how in _CHANGES if n == name and isinstance(how, str) and "." not in how
    )

    async def then() -> None:
        await _sql(factory, sql)

    _after_the_switch(monkeypatch, then)
    during, again, _ = await _signed(factory, journey, clock=clock, monkeypatch=monkeypatch)
    assert [type(d) for d in made + again] == [place_decision.Off] * 2
    assert during == before, during


#: Every caller with a failed switch or snapshot read; a watch report also with its watch's
#: feature unreadable when its check runs again.
_FAILURES = [
    *((name, failure) for failure in ("switch", "snapshot") for name in _JOURNEYS),
    *((name, "watch feature") for name in _JOURNEYS if "watch" in name),
]


@pytest.mark.parametrize(("name", "failure"), _FAILURES)
async def test_a_failed_read_places_the_call_nowhere(
    db_session_factory: Sessions, monkeypatch: pytest.MonkeyPatch, name: str, failure: str
) -> None:
    """The switch, a fact of the snapshot, or the watch feature the caller's check reads
    again cannot be read: the call is `contained`, as a changed binding is, never Off."""
    factory = db_session_factory
    _, journey = await _world(factory, name, "on")
    clock = lambda: dt.datetime.now(dt.UTC)  # noqa: E731
    unchanged, _, _ = await _signed(factory, journey, clock=clock, monkeypatch=monkeypatch)

    async def refused(*_: object) -> bool:
        raise asyncpg.TargetServerAttributeNotMatched("no primary server")

    if failure == "switch":
        monkeypatch.setattr(place_decision, "spaces_on", refused)
    elif failure == "snapshot":
        monkeypatch.setattr(place_decision, "raw_facts_in", refused)
    else:

        async def unreadable(*_: object) -> bool:
            raise WatchFeatureUnreadable("watches feature unreadable")

        async def then() -> None:
            monkeypatch.setattr(watches, "is_watch_enabled", unreadable)

        _after_the_switch(monkeypatch, then)
    failed, made, _ = await _signed(factory, journey, clock=clock, monkeypatch=monkeypatch)
    expected = _contained(unchanged, journey)
    assert [type(d) for d in made] == [place_decision.Unreadable]
    assert failed == expected, failed


@pytest.mark.parametrize("switch", [None, "on"])
async def test_a_routine_run_whose_credential_is_not_its_owner_s_is_placed_nowhere_where_on(
    db_session_factory: Sessions, monkeypatch: pytest.MonkeyPatch, switch: str | None
) -> None:
    """A run's credential minted for a colleague of the routine's owner: today it signs the
    routine's room. Where On, placing it needs the credential's person to be the owner the
    routine runs for, so it is `contained`."""
    factory = db_session_factory
    owner = await _person(factory)
    await _spaces(factory, owner, switch, guild=FACTS)
    colleague = await _colleague(factory, owner)
    routine_id = await _routine(factory, owner, destination_kind="channel", destination_id="chan-1")
    async with factory() as db:
        row = await get_routine(db, routine_id, tenant_id=owner.tenant_id)
    assert row is not None
    token = await _routine_token(
        factory, colleague, routine_id, owner="user-1", destination=routine_destination_key(row)
    )
    clock = lambda: dt.datetime.now(dt.UTC)  # noqa: E731
    claims, made, _ = await _signed(
        factory, _Journey(token, dm=False), clock=clock, monkeypatch=monkeypatch
    )
    assert len(made) == 1
    assert (claims["routine"], claims["channel"], claims["owner"]) == (
        str(routine_id),
        "chan-1",
        "discord:user-1",
    )
    assert claims["room"] == ("contained" if switch == "on" else "team")


async def _switch(factory: Sessions, person: _Person, value: str) -> None:
    async with factory() as db, db.begin():
        await set_feature_value(
            db, tenant_id=person.tenant_id, target=FeatureTarget("workspace"), key="spaces",
            value=value, set_by=None, surface="cli",
        )  # fmt: skip


@pytest.mark.parametrize("failure", ["watch feature", "lease"])
async def test_a_report_its_first_check_could_not_vouch_for_is_never_placed_as_a_turn(
    db_session_factory: Sessions, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """A watch report in its new thread whose watch feature cannot be read when the relay
    checks it, or whose lease lapsed before then: that check finds no report, and Off signs
    the call as an ordinary turn, as it always has (no room facts name its room, so it is
    `contained`). Where On, the decision finds the report the turn ran for and places it
    nowhere: never the turn's own room, decided, with its requester."""
    factory = db_session_factory
    person, journey = await _world(factory, "watch report in its new thread", "off")
    clock = lambda: dt.datetime.now(dt.UTC)  # noqa: E731
    if failure == "lease":
        await _sql(
            factory, "UPDATE task_continuations SET lease_expires_at = now() - interval '1 minute'"
        )
    enabled = watches.is_watch_enabled

    def fail_first() -> None:
        calls: list[object] = []

        async def once(*args: object) -> bool:
            calls.append(args)
            if len(calls) == 1:
                raise WatchFeatureUnreadable("watches feature unreadable")
            return await enabled(*args)  # type: ignore[arg-type]

        monkeypatch.setattr(watches, "is_watch_enabled", once)

    if failure == "watch feature":
        fail_first()
    off, off_made, _ = await _signed(factory, journey, clock=clock, monkeypatch=monkeypatch)
    await _switch(factory, person, "on")
    if failure == "watch feature":
        fail_first()
    on, on_made, _ = await _signed(factory, journey, clock=clock, monkeypatch=monkeypatch)

    assert [type(d) for d in off_made + on_made] == [place_decision.Off, place_decision.Unplaced]
    assert (off["sub"], off["channel"], off["room"], off.get("wake")) == (
        "discord:user-1", NEW_THREAD, "contained", None,
    ), off  # fmt: skip
    assert on == {**off, "room": "contained"}, on


@pytest.mark.parametrize("switch", [None, "on"])
@pytest.mark.parametrize("fire", ["edited since it began", "began with no revision"])
async def test_a_routine_run_is_placed_only_under_the_revision_its_fire_began_with(
    db_session_factory: Sessions, monkeypatch: pytest.MonkeyPatch, switch: str | None, fire: str
) -> None:
    """The owner gives a channel routine a new prompt while it runs, before its next call;
    or its fire could not read the routine's revision when it began. Today the run signs its
    routine's room. Where On, a run is placed only under the revision its fire began with:
    otherwise nowhere."""
    factory = db_session_factory
    _, journey = await _world(factory, "channel routine", switch)
    if fire == "edited since it began":
        await _sql(factory, "UPDATE routines SET trigger_message = 'again'")
    else:
        await _sql(factory, "UPDATE lead_intake_executions SET routine_revision = NULL")
    clock = lambda: dt.datetime.now(dt.UTC)  # noqa: E731
    claims, made, _ = await _signed(factory, journey, clock=clock, monkeypatch=monkeypatch)
    on = switch == "on"
    assert [type(d) for d in made] == [place_decision.Unplaced if on else place_decision.Off]
    assert (claims["channel"], claims["owner"], claims["room"]) == (
        "chan-1", "discord:user-1", "contained" if on else "team",
    ), claims  # fmt: skip


async def test_a_routine_moved_during_the_decision_is_stamped_for_the_room_it_was_verified_in(
    db_session_factory: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A channel routine moved to another room while the switch is read, on a server that
    takes the requester stamp: the token is `contained` and names the room the relay
    verified, and the stamp names that room too, never the one the routine moved to."""
    factory = db_session_factory
    person, journey = await _world(factory, "channel routine", "on")
    async with factory() as db:
        (routine_id,) = (await db.execute(text("SELECT id FROM routines"))).scalars().all()
        verified = await get_routine(db, routine_id, tenant_id=person.tenant_id)

    async def then() -> None:
        await _sql(factory, "UPDATE routines SET destination_id = 'chan-2'")

    _after_the_switch(monkeypatch, then)
    clock = lambda: dt.datetime.now(dt.UTC)  # noqa: E731
    stamped = ALL.model_copy(update={"requester_meta": True})
    claims, made, sent = await _signed(
        factory, journey, clock=clock, monkeypatch=monkeypatch, server=stamped, body=_tool_call()
    )
    assert verified is not None
    meta = _sent_meta(sent)
    assert [type(d) for d in made] == [place_decision.Unplaced]
    assert (claims["routine"], claims["channel"], claims["room"]) == (
        str(routine_id), "chan-1", "contained",
    ), claims  # fmt: skip
    assert (meta["requester_kind"], meta["requester_platform_user_id"]) == ("routine", "user-1")
    assert meta["requester_conversation"] == routine_conversation(verified)
    assert meta["requester_conversation"] == {
        "channel_id": "chan-1", "parent_channel_id": None, "place_type": "channel",
    }  # fmt: skip


async def test_a_report_of_more_events_than_a_turn_is_seeded_with_signs_as_a_turn(
    db_session_factory: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A report whose firing holds more than 20 events is never run, so its watch does not
    vouch for it: the call signs as an ordinary turn, as it always has: no wake, and its
    requester named as the person."""
    factory = db_session_factory
    _, journey = await _world(factory, "watch report in its new thread", "off")
    clock = lambda: dt.datetime.now(dt.UTC)  # noqa: E731
    vouched, _, _ = await _signed(factory, journey, clock=clock, monkeypatch=monkeypatch)
    await _sql(
        factory,
        "UPDATE watch_firings SET events ="
        " (SELECT jsonb_agg(jsonb_build_object('n', i::text)) FROM generate_series(1, 21) i)",
    )
    crowded, _, _ = await _signed(factory, journey, clock=clock, monkeypatch=monkeypatch)
    assert vouched["wake"] == "watch_report", vouched
    turn = {k: v for k, v in vouched.items() if k != "wake"}
    assert crowded == {**turn, "sub": "discord:user-1"}, crowded
