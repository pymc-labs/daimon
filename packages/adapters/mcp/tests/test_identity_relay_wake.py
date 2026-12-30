"""The relay signs `wake` on a call with no fresh message only where its own checks pass:
a person's turn still running, or a queued continuation running in its own thread."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import datetime as dt
import json
import uuid
from typing import cast, get_args

import pytest
from daimon.core.config import SignedIdentityServer
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.mcp_identity import RelayBinding, generate_signing_key
from daimon.core.stores import watches
from daimon.core.stores.domain import ContinuationReason, Role, WatchDelivery
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import bind_origin_session, create_origin
from daimon.core.turn.invocation import human_invocation
from daimon.testing.factories import make_task_continuation, make_tenant
from daimon.testing.watch_fixtures import install_poll_ports
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_identity_relay import (
    SERVER,
    _call,
    _chat_session,
    _colleague,
    _identity,
    _Person,
    _person,
    _post,
    _relay,
    _token,
    _Upstream,
)
from .test_identity_relay_room import NARROW, TEAM, _facts, _routine_claims

REASONS: tuple[str, ...] = get_args(ContinuationReason)
#: Claims that differ on every token.
_PER_TOKEN = {"iat", "exp", "jti"}


async def _claims(
    factory: async_sessionmaker[AsyncSession],
    token: str,
    server: SignedIdentityServer = SERVER,
    body: str | None = None,
) -> dict[str, object]:
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(factory, upstream, key, server) as client:
        await (_call(client, token) if body is None else _post(client, token, body))
    return {k: v for k, v in _identity(upstream.requests[0], key).items() if k not in _PER_TOKEN}


def _signed(person: _Person, **claims: object) -> dict[str, object]:
    """Every claim but the per-token ones: the agent and workspace every call here signs, and
    `claims`."""
    return {
        "iss": SERVER.issuer,
        "aud": SERVER.audience,
        "agent": str(person.agent_id),
        "agent_name": "Helper",
        "ws": "discord:guild-1",
        **claims,
    }


async def _sql(factory: async_sessionmaker[AsyncSession], sql: str, **params: object) -> None:
    async with factory() as db, db.begin():
        await db.execute(text(sql), params)


async def _continuation(
    factory: async_sessionmaker[AsyncSession],
    person: _Person,
    *,
    reason: str = "timer",
    thread: str = "thr-1",
    parent: str = "chan-1",
    human: bool = False,
    grant: str = "g-wake",
    mapping_id: uuid.UUID | None = None,
) -> str:
    """A queued continuation's turn running in `thread`: a claimed, started row under a
    live lease, and the origin that took the claim's owner as its id, holding the session's
    grant, with no message, in the session `mapping_id` names. Returns the session's relay
    credential."""
    now = dt.datetime.now(dt.UTC)
    owner, mapping_id = uuid.uuid4(), mapping_id or uuid.uuid4()
    async with factory() as db, db.begin():
        await create_thread_session(
            db, id=mapping_id, tenant_id=person.tenant_id, platform="discord",
            thread_id=thread, account_id=person.account_id, ma_session_id=f"sess_{grant}",
            ma_agent_id="agent_a",
        )  # fmt: skip
        origin = await create_origin(
            db, tenant_id=person.tenant_id, account_id=person.account_id, platform="discord",
            parent_channel_id=parent, thread_id=thread, responder_ma_agent_id="agent_a",
            responder_name="Helper", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER,
            expires_at=now + dt.timedelta(hours=1), now=now, sender_foreign=False,
            shared_channel=False, attended=human, platform_channel_id=thread, origin_id=owner,
        )  # fmt: skip
        await bind_origin_session(
            db, origin_id=origin.id, chat_session_id=grant, human_invocation=human
        )
        row = await make_task_continuation(
            db, tenant_id=person.tenant_id, platform="discord", parent_channel_id=parent,
            thread_id=thread, requester_account_id=person.account_id,
            requester_external_user_id="user-1", target_ma_agent_id="agent_a",
            target_name="Helper", requested_work="check again",
            reason=cast(ContinuationReason, reason), idempotency_key=uuid.uuid4(),
        )  # fmt: skip
        await db.execute(  # claimed and started under this owner's live lease
            text(
                "UPDATE task_continuations SET status = 'claimed', claimed_at = :now,"
                " started_at = :now, lease_owner = :owner, lease_expires_at = :until,"
                " attempts = 1 WHERE id = :id"
            ),
            {"now": now, "owner": owner.hex, "until": now + dt.timedelta(minutes=5), "id": row.id},
        )
    return await _token(factory, person, RelayBinding("Agent A", mapping_id, grant=grant))


# A person's live turn


async def test_a_live_turn_holding_its_grant_signs_wake_turn_and_everything_else_unchanged(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    token, _ = await _chat_session(db_session_factory, person, "chan-1", grant="g-1")
    assert await _claims(db_session_factory, token) == _signed(
        person, sub="discord:user-1", channel="chan-1", msg="msg-chan-1", room="team", wake="turn"
    ), "the person's claims, with wake"


#: What a turn the relay cannot vouch for signs: its own claims, never a wake.
_UNVOUCHED: dict[str, dict[str, object]] = {
    "grant-less": {
        "sub": "discord:user-1",
        "channel": "chan-1",
        "msg": "msg-chan-1",
        "room": "team",
    },
    "expired": {"agent_name": "Agent A"},
    "helper": {"sub": "discord:user-1", "channel": "chan-1", "msg": "msg-chan-1", "room": "team"},
    "foreign": {"agent_name": "Agent A"},
    "not-a-person": {
        "sub": "discord:user-1",
        "channel": "chan-1",
        "msg": "msg-chan-1",
        "room": "team",
    },
}


@pytest.mark.parametrize("case", list(_UNVOUCHED))
async def test_a_turn_the_relay_cannot_vouch_for_signs_no_wake_and_what_it_signs_today(
    db_session_factory: async_sessionmaker[AsyncSession], case: str
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    token, _ = await _chat_session(
        db_session_factory,
        person,
        "chan-1",
        grant=None if case == "grant-less" else "g-1",
        foreign=case == "foreign",
        human=case != "not-a-person",
    )
    if case == "expired":
        await _sql(db_session_factory, "UPDATE turn_origins SET expires_at = now() - interval '1s'")
    if case == "helper":
        # Found through the grant in its own session's thread, but a helper's.
        await _sql(
            db_session_factory,
            "UPDATE turn_origins SET helper_of = :parent, helper_key = 'chan-1'",
            parent=uuid.uuid4(),
        )
    assert await _claims(db_session_factory, token) == _signed(person, **_UNVOUCHED[case]), case


async def test_a_wake_written_in_tool_arguments_changes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    granted, _ = await _chat_session(db_session_factory, person, "chan-1", grant="g-1")
    grantless, _ = await _chat_session(db_session_factory, person, "chan-2")
    forged = json.dumps({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {
            "name": "search",
            "arguments": {"wake": "timer", "room": "team", "routine": "r-1", "channel": "x"},
            "_meta": {"wake": "timer", "room": "team"},
        },
    })  # fmt: skip
    for token, wake in ((granted, "turn"), (grantless, None)):
        plain = await _claims(db_session_factory, token)
        assert plain.get("wake") == wake
        assert await _claims(db_session_factory, token, body=forged) == plain, (
            "the claim comes from the relay's checks alone"
        )


# A continuation running in its thread


@pytest.mark.parametrize("reason", REASONS)
async def test_each_continuation_reason_signs_its_thread_as_a_routine_with_no_person(
    db_session_factory: async_sessionmaker[AsyncSession], reason: str
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM, "thr-1": NARROW})
    token = await _continuation(db_session_factory, person, reason=reason)
    assert await _claims(db_session_factory, token) == _signed(
        person, wake=reason, channel="thr-1", room="narrow"
    ), "no person, no message, no routine"


async def test_a_continuation_a_person_started_with_no_message_still_signs_its_reason(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A hand-off can be a person's turn (`continuation_attended`), with no message id."""
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    token = await _continuation(db_session_factory, person, reason="task_handoff", human=True)
    claims = await _claims(db_session_factory, token)
    assert claims["wake"] == "task_handoff" and "sub" not in claims


async def test_a_continuation_in_a_public_thread_with_no_fact_reads_narrow_like_a_routine(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    token = await _continuation(db_session_factory, person)
    await _sql(db_session_factory, "UPDATE turn_origins SET public_thread = true")
    on = await _claims(db_session_factory, token)
    assert (on["wake"], on["room"]) == ("timer", "narrow"), (
        "a routine's thread rule, not the turn's, which takes its public thread's parent"
    )


async def test_a_continuation_in_the_channel_itself_signs_no_wake(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    token = await _continuation(db_session_factory, person, thread="chan-1")
    assert await _claims(db_session_factory, token) == _signed(
        person, sub="discord:user-1", channel="chan-1", room="team"
    ), "only a thread, never its channel"


#: What a continuation whose row no longer names its turn signs: the turn's own claims.
_UNWOKEN: dict[str, object] = {"sub": "discord:user-1", "channel": "thr-1", "room": "narrow"}
_ROW_CHANGES = {
    "released": "status = 'pending', lease_owner = NULL, lease_expires_at = NULL,"
    " started_at = NULL",
    "expired": "lease_expires_at = now() - interval '1s'",
    "taken-over": "lease_owner = md5('another claim')",
    "not-started": "started_at = NULL",
    "settled": "status = 'delivered'",
    "another-requester": "requester_account_id = :colleague",
    "another-requester-id": "requester_external_user_id = 'user-2'",
    "another-agent": "target_ma_agent_id = 'agent_b'",
    "another-tenant": "tenant_id = :tenant",
    "another-thread": "thread_id = 'thr-0'",
    "another-parent": "parent_channel_id = 'chan-0'",
}


@pytest.mark.parametrize("case", list(_ROW_CHANGES))
async def test_a_row_that_no_longer_names_this_turn_signs_no_wake(
    db_session_factory: async_sessionmaker[AsyncSession], case: str
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    token = await _continuation(db_session_factory, person)
    params: dict[str, object] = {}
    if case == "another-requester":
        params["colleague"] = (await _colleague(db_session_factory, person)).account_id
    if case == "another-tenant":
        async with db_session_factory() as db, db.begin():
            params["tenant"] = (await make_tenant(db, platform="discord", workspace_id="g-2")).id
    await _sql(db_session_factory, f"UPDATE task_continuations SET {_ROW_CHANGES[case]}", **params)
    assert await _claims(db_session_factory, token) == _signed(person, **_UNWOKEN), case


@pytest.mark.parametrize(
    ("case", "thread", "moved", "signed"),
    [
        # The turn and its session run in a new thread its firing never recorded.
        ("unrecorded-new-thread", "thr-1", "thr-new", {"channel": "thr-new", "room": "team"}),
        ("dm-scope", "dm:user-1", None, {"channel": "dm:user-1", "room": "dm"}),
        ("channel-scope", "ch:chan-1:1", None, {"channel": "ch:chan-1:1", "room": "narrow"}),
    ],
)
async def test_a_turn_outside_its_rows_own_thread_signs_no_wake(
    db_session_factory: async_sessionmaker[AsyncSession],
    case: str,
    thread: str,
    moved: str | None,
    signed: dict[str, object],
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM, "thr-new": TEAM})
    token = await _continuation(db_session_factory, person, reason="watch_report", thread=thread)
    if moved is not None:
        await _sql(
            db_session_factory,
            "UPDATE turn_origins SET thread_id = :t, platform_channel_id = :t",
            t=moved,
        )
        await _sql(db_session_factory, "UPDATE thread_sessions SET thread_id = :t", t=moved)
    assert await _claims(db_session_factory, token) == _signed(
        person, sub="discord:user-1", **signed
    ), case


async def test_a_continuation_whose_signed_channel_is_not_its_thread_signs_no_wake(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    token = await _continuation(db_session_factory, person)
    await _sql(db_session_factory, "UPDATE turn_origins SET platform_channel_id = 'chan-1'")
    assert await _claims(db_session_factory, token) == _signed(
        person, sub="discord:user-1", channel="chan-1", room="narrow"
    )


async def test_a_helpers_turn_in_a_wakes_thread_signs_no_wake(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    token = await _continuation(db_session_factory, person)
    await _sql(
        db_session_factory,
        "UPDATE turn_origins SET helper_of = :parent, helper_key = 'thr-1'",
        parent=uuid.uuid4(),
    )
    assert await _claims(db_session_factory, token) == _signed(person, **_UNWOKEN)


async def test_a_run_signs_a_routine_or_a_wake_never_both(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    turn, _ = await _chat_session(db_session_factory, person, "chan-1", grant="g-1")
    wake = await _continuation(db_session_factory, person)
    routine_fields: dict[str, object] = {"destination_kind": "channel", "destination_id": "chan-1"}
    turn_claims = await _claims(db_session_factory, turn)
    wake_claims = await _claims(db_session_factory, wake)
    _, routine_claims = await _routine_claims(db_session_factory, person, routine_fields)
    assert (turn_claims.get("wake"), wake_claims.get("wake")) == ("turn", "timer")
    assert "routine" in routine_claims and "wake" not in routine_claims
    assert "routine" not in turn_claims and "routine" not in wake_claims


# The turn after Approve or a saved key


@pytest.mark.parametrize("started_by", ["chat", "confirmed_call", "private_input_applied"])
@pytest.mark.parametrize("platform", ["discord", "web"])
async def test_a_web_turn_signs_no_person_whoever_started_it(
    db_session_factory: async_sessionmaker[AsyncSession], platform: str, started_by: str
) -> None:
    """The web app queues no row for the turn after a press, and needs none: a web turn signs
    its agent and workspace alone, the person's own message included. In Discord the same turn
    runs a queued row, and signs its thread and why it runs."""
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    if platform == "discord" and started_by != "chat":
        token = await _continuation(db_session_factory, person, reason=started_by)
        assert await _claims(db_session_factory, token) == _signed(
            person, wake=started_by, channel="thr-1", room="narrow"
        )
        return
    if platform == "discord":
        token, _ = await _chat_session(db_session_factory, person, "chan-1", grant="g-1")
        assert (await _claims(db_session_factory, token))["sub"] == "discord:user-1"
        return
    now, mapping, place = dt.datetime.now(dt.UTC), uuid.uuid4(), f"web:{person.account_id}"
    async with db_session_factory() as db, db.begin():
        await create_thread_session(
            db, id=mapping, tenant_id=person.tenant_id, platform="web", thread_id="web:t",
            channel_id=place, account_id=person.account_id, ma_session_id="sess_web",
            ma_agent_id="agent_a",
        )  # fmt: skip
        origin = await create_origin(
            db, tenant_id=person.tenant_id, account_id=person.account_id, platform="web",
            parent_channel_id=place, thread_id="web:t", responder_ma_agent_id="agent_a",
            responder_name="Helper", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER,
            expires_at=now + dt.timedelta(hours=1), now=now, sender_foreign=False,
            shared_channel=False, platform_channel_id="web:t",
            platform_message_id=str(uuid.uuid4()),
        )  # fmt: skip
        await bind_origin_session(
            db,
            origin_id=origin.id,
            chat_session_id="g-web",
            human_invocation=human_invocation(started_by, True),
        )
    token = await _token(
        db_session_factory, person, RelayBinding("Agent A", mapping, grant="g-web")
    )
    assert await _claims(db_session_factory, token) == _signed(person, agent_name="Agent A")


# A watch report, where it is posted


REPORT_PARENT, REPORT_THREAD, NEW_THREAD = "4241", "4242", "4250"


async def _fired(
    factory: async_sessionmaker[AsyncSession], person: _Person, delivery: str
) -> tuple[uuid.UUID, uuid.UUID]:
    """The person's poll watch in `REPORT_THREAD`, reporting by `delivery`, fired once: its
    id and the firing's wake key, which names the queued report row."""
    async with factory() as db, db.begin():
        # On the database's clock, which decides below whether the poll is due.
        now = (await db.execute(select(func.now()))).scalar_one()
        await install_poll_ports(db)
        await watches.set_watch_control(db, scope="global", enabled=True)
        await create_thread_session(
            db, id=uuid.uuid4(), tenant_id=person.tenant_id, platform="discord",
            thread_id=REPORT_THREAD, account_id=person.account_id, ma_session_id="sess_thr",
            ma_agent_id="agent_a", channel_id=REPORT_PARENT,
        )  # fmt: skip
        request = ContinuationRequest(
            tenant_id=person.tenant_id, platform="discord", parent_channel_id=REPORT_PARENT,
            thread_id=REPORT_THREAD, requester_account_id=person.account_id,
            requester_external_user_id="user-1", target_ma_agent_id="agent_a",
            target_name="Helper", requested_work=None, reason="watch_fired",
            idempotency_key=uuid.uuid4(),
        )  # fmt: skip
        watch = await watches.register_poll_watch(
            db, request, instructions="Summarize.", tool="read_thread",
            arguments={"thread_id": "4343"}, projection=".", rule="change", interval=60,
            expires_at=now + dt.timedelta(days=1), now=now,
            delivery=cast("WatchDelivery", delivery),
        )  # fmt: skip
    async with factory() as db, db.begin():
        lease = (await watches.claim_poll_watches(db))[0]["lease"]
        key = await watches.finish_poll(db, watch, lease, value={"n": 1}, payload='{"n":1}')
    assert key is not None
    return watch.id, key


async def _report_turn(
    factory: async_sessionmaker[AsyncSession],
    person: _Person,
    key: uuid.UUID,
    *,
    dm: bool,
    recorded: str | None = None,
) -> str:
    """The report row `key` names, claimed and running under its lease, and its turn: in the
    owner's fresh DM scope (`dm`), on the session the firing recorded, or in `NEW_THREAD`,
    the thread the firing recorded; `recorded` records another. Returns the credential: its
    session and grant, and for a DM the DM opened before the turn."""
    now = dt.datetime.now(dt.UTC)
    owner, mapping = uuid.uuid4(), uuid.uuid4()
    scope = f"dm:{uuid.uuid4()}" if dm else NEW_THREAD
    async with factory() as db, db.begin():
        await create_thread_session(
            db, id=mapping, tenant_id=person.tenant_id, platform="discord", thread_id=scope,
            account_id=person.account_id, ma_session_id="sess_report", ma_agent_id="agent_a",
        )  # fmt: skip
        if dm:
            await watches.record_delivery_session(db, key, recorded or "sess_report")
        else:
            await watches.record_delivery_thread(db, key, recorded or NEW_THREAD)
        origin = await create_origin(
            db, tenant_id=person.tenant_id, account_id=person.account_id, platform="discord",
            parent_channel_id=scope if dm else REPORT_PARENT, thread_id=scope,
            responder_ma_agent_id="agent_a", responder_name="Helper",
            configuration_target_ma_agent_id=None, configuration_target_name=None,
            role=Role.USER, expires_at=now + dt.timedelta(hours=1), now=now,
            sender_foreign=False, shared_channel=False, attended=False,
            platform_channel_id=None if dm else scope, origin_id=owner,
        )  # fmt: skip
        await bind_origin_session(
            db, origin_id=origin.id, chat_session_id="g-report", human_invocation=False
        )
        await db.execute(  # claimed and started under this owner's live lease
            text(
                "UPDATE task_continuations SET status = 'claimed', claimed_at = :now,"
                " started_at = :now, lease_owner = :owner, lease_expires_at = :until,"
                " attempts = 1 WHERE idempotency_key = :key"
            ),
            {"now": now, "owner": owner.hex, "until": now + dt.timedelta(minutes=5), "key": key},
        )
    binding = RelayBinding("Agent A", mapping, grant="g-report", dm_channel="555" if dm else None)
    return await _token(factory, person, binding)


@pytest.fixture
def watches_on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")


#: A change that leaves a report's watch no longer running it.
_STOPPED = "UPDATE watches SET expires_at = now() - interval '1 minute'"
#: A firing of more events than a report's turn is ever run with.
_CROWDED = (
    "UPDATE watch_firings SET events ="
    " (SELECT jsonb_agg(jsonb_build_object('n', i::text)) FROM generate_series(1, 21) i)"
)


@pytest.mark.usefixtures("watches_on")
async def test_a_watch_report_in_the_new_thread_its_firing_made_signs_wake_there(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Finding: the lookup used the new thread while the row holds the watch's own, so a
    report in a new thread signed nothing and read nothing. Its room is the new thread."""
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {REPORT_PARENT: TEAM, NEW_THREAD: NARROW})
    _, key = await _fired(db_session_factory, person, "new_thread")
    token = await _report_turn(db_session_factory, person, key, dm=False)
    assert await _claims(db_session_factory, token) == _signed(
        person, wake="watch_report", channel=NEW_THREAD, room="narrow"
    ), "no person, message or routine"


@pytest.mark.usefixtures("watches_on")
@pytest.mark.parametrize("case", ["another-thread-recorded", "watch-stopped", "over-20-events"])
async def test_a_new_thread_report_its_firing_does_not_vouch_for_signs_no_wake(
    db_session_factory: async_sessionmaker[AsyncSession], case: str
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {REPORT_PARENT: TEAM, NEW_THREAD: TEAM})
    _, key = await _fired(db_session_factory, person, "new_thread")
    recorded = "4999" if case == "another-thread-recorded" else None
    token = await _report_turn(db_session_factory, person, key, dm=False, recorded=recorded)
    if case != "another-thread-recorded":
        await _sql(db_session_factory, _STOPPED if case == "watch-stopped" else _CROWDED)
    assert await _claims(db_session_factory, token) == _signed(
        person, sub="discord:user-1", channel=NEW_THREAD, room="team"
    ), case


@pytest.mark.usefixtures("watches_on")
async def test_a_watch_report_in_its_owners_dm_signs_wake_the_owner_and_the_dm(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Finding: a report to a DM signed nothing. Now it signs as a DM routine does: the
    owner as `sub`, the DM opened for it, room `dm`, with `wake` and no message."""
    person = await _person(db_session_factory)
    _, key = await _fired(db_session_factory, person, "dm")
    token = await _report_turn(db_session_factory, person, key, dm=True)
    assert await _claims(db_session_factory, token) == _signed(
        person, wake="watch_report", sub="discord:user-1", channel="555", room="dm"
    ), "no message, no routine"


@pytest.mark.usefixtures("watches_on")
@pytest.mark.parametrize(
    ("case", "change"),
    [
        ("another-session", None),
        ("not-a-dm-watch", "UPDATE watches SET delivery = 'new_thread'"),
        ("another-owner", "UPDATE watches SET owner_external_id = 'user-9'"),
        ("watch-stopped", _STOPPED),
        ("over-20-events", _CROWDED),
        ("lease-lost", "UPDATE task_continuations SET lease_owner = 'other'"),
    ],
)
async def test_a_dm_report_any_check_fails_signs_what_it_signs_today(
    db_session_factory: async_sessionmaker[AsyncSession], case: str, change: str | None
) -> None:
    person = await _person(db_session_factory)
    _, key = await _fired(db_session_factory, person, "dm")
    recorded = "sess_other" if case == "another-session" else None
    token = await _report_turn(db_session_factory, person, key, dm=True, recorded=recorded)
    if change is not None:
        await _sql(db_session_factory, change)
    assert await _claims(db_session_factory, token) == _signed(person, sub="discord:user-1"), case
