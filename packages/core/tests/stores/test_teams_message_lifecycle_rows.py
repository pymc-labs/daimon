"""What a Teams message's row records once a writer may own it: claim, take-over, hold, prune."""

import asyncio
import uuid
from collections.abc import AsyncIterator, Collection
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast

import pytest
from daimon.core._models import TeamsMessageAdmission
from daimon.core.stores.message_endings import decide, live_failure, scan
from daimon.core.stores.message_workers import prune_workers, register_worker, stop_worker
from daimon.core.stores.teams_message_admissions import (
    TEAMS_MESSAGES,
    Claim,
    channel_rows,
    claim_teams_message,
    classify,
    finish_teams_messages,
    forget_teams_messages_for_user,
    hold_teams_messages,
    own_teams_messages,
    prune_teams_messages,
    reclaim_teams_messages,
    record_settled_teams_message,
    teams_key,
    teams_message_exists,
    teams_message_standing,
    unhold_teams_message,
)
from daimon.core.stores.wizard_session import (
    create_wizard_session,
    delete_wizard_sessions_for_platform_user,
    try_claim_submit,
)
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from pydantic import JsonValue
from sqlalchemy import event, false, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from ..conftest import wait_for_pg_blocker
from .row_lock_race import backend, run_behind

type Mode = Literal["reader", "writer"]

CHANNEL = "19:abc@thread.tacv2"
CHAT = f"{CHANNEL};messageid=0"
DM = "a:one-to-one"
ME, GONE_READER, GONE_WRITER, LIVE = 2**40 + 1, 2**40 + 2, 2**40 + 3, 2**40 + 4
NOW = datetime(2026, 1, 1, tzinfo=UTC)
MARK = uuid.UUID(int=7)
WORDS: dict[str, JsonValue] = {"text": "hi", "kind": "channel", "is_targeted": False}
NEW_COLUMNS = (
    "ending",
    "decided_at",
    "shown_at",
    "offered_intent_id",
    "pass_seen_at",
    "picker_id",
)


@pytest.fixture
async def tenant(db_session: AsyncSession) -> uuid.UUID:
    """A tenant, a dead reader, a dead writer and another process that is alive."""
    made = await make_tenant(db_session)
    for owner, mode in ((GONE_READER, "reader"), (GONE_WRITER, "writer"), (LIVE, "writer")):
        await register_worker(db_session, owner_key=owner, platform="teams", mode=cast(Mode, mode))
    for owner in (GONE_READER, GONE_WRITER):
        await stop_worker(db_session, owner_key=owner)
    await db_session.commit()
    return made.id


@pytest.fixture
async def sessions(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    yield async_sessionmaker(db_nullpool_engine, expire_on_commit=False)


async def _me(session: AsyncSession, mode: Mode = "writer") -> None:
    await register_worker(session, owner_key=ME, platform="teams", mode=mode)


async def _put(
    session: AsyncSession, tenant: uuid.UUID, message_id: str, owner: int, **values: Any
) -> None:
    """A row as some process left it: waiting in a channel, unless `values` say otherwise."""
    row = {
        "tenant_id": tenant,
        "channel_id": CHANNEL,
        "message_id": message_id,
        "conversation_id": CHAT,
        "user_id": "u-1",
        "owner_key": owner,
        "handled": False,
        "message": WORDS,
        "sent_at": NOW,
        "kind": "channel",
        "sender_only": False,
    } | values
    session.add(TeamsMessageAdmission(**row))
    await session.flush()


async def _rows(session: AsyncSession) -> dict[str, dict[str, Any]]:
    table = TeamsMessageAdmission.__table__
    found = await session.execute(select(table))
    return {row["message_id"]: dict(row) for row in found.mappings()}


async def _claim(
    session: AsyncSession,
    tenant: uuid.UUID,
    *,
    mode: Mode = "writer",
    message: dict[str, JsonValue] | None = WORDS,
    message_id: str = "1",
    **how: Any,
) -> Claim:
    return await claim_teams_message(
        session,
        tenant_id=tenant,
        channel_id=CHANNEL,
        message_id=message_id,
        conversation_id=CHAT,
        owner_key=ME,
        sent_at=NOW,
        user_id="u-1",
        message=message,
        mode=mode,
        **how,
    )


async def _reclaim(
    session: AsyncSession, tenant: uuid.UUID, mode: Mode = "writer"
) -> tuple[list[str], list[str]]:
    now = datetime.now(UTC)
    taken = await reclaim_teams_messages(
        session,
        tenant_id=tenant,
        owner_key=ME,
        replay_after=now - timedelta(minutes=10),
        horizon=now - timedelta(days=1),
        mode=mode,
    )
    return [r.message_id for r in taken.replay], [r.message_id for r in taken.stale]


@pytest.mark.parametrize(
    ("kind", "sender_only"), [("channel", False), ("personal", False), ("channel", True)]
)
async def test_a_claim_records_the_kind_and_who_saw_the_message(
    db_session: AsyncSession,
    tenant: uuid.UUID,
    kind: Literal["channel", "personal"],
    sender_only: bool,
) -> None:
    await _me(db_session)
    assert await _claim(db_session, tenant, kind=kind, sender_only=sender_only) is Claim.ROW
    row = (await _rows(db_session))["1"]
    assert (row["kind"], row["sender_only"], row["handled"]) == (kind, sender_only, False)
    assert [row[name] for name in NEW_COLUMNS] == [None] * 6


async def test_a_claim_without_an_organisation_stores_nothing(db_session: AsyncSession) -> None:
    assert await _claim(db_session, uuid.uuid4()) is Claim.ROWLESS
    assert await _rows(db_session) == {}


_DEAD: dict[str, dict[str, Any]] = {
    "reader": {"owner": GONE_READER},
    "writer": {"owner": GONE_WRITER},
    "writer, offered": {"owner": GONE_WRITER, "offered_intent_id": MARK},
    "writer, personal": {"owner": GONE_WRITER, "kind": "personal", "pass_seen_at": NOW},
}


@pytest.mark.parametrize(
    ("mode", "left", "claimed"),
    [
        ("reader", "reader", Claim.ROW),
        ("reader", "writer", Claim.NO),
        ("reader", "writer, offered", Claim.NO),
        ("reader", "writer, personal", Claim.ROW),
        ("writer", "reader", Claim.NO),
        ("writer", "writer", Claim.NO),
        ("writer", "writer, offered", Claim.NO),
        ("writer", "writer, personal", Claim.ROW),
    ],
)
async def test_conflict_table(
    db_session: AsyncSession, tenant: uuid.UUID, mode: Mode, left: str, claimed: Claim
) -> None:
    await _me(db_session, mode)
    await _put(db_session, tenant, "1", notice_sent=True, **_DEAD[left])
    before = (await _rows(db_session))["1"]

    assert await _claim(db_session, tenant, mode=mode) is claimed

    after = (await _rows(db_session))["1"]
    if claimed is Claim.NO:
        assert after == before
    else:
        kind = "personal" if "personal" in left else "channel"
        assert after == before | {
            "owner_key": ME,
            "notice_sent": False,
            "offered_intent_id": None,
            "pass_seen_at": None,
            "kind": kind,
        }


async def test_a_claim_settles_what_an_earlier_release_did_not_say(
    db_session: AsyncSession, tenant: uuid.UUID
) -> None:
    await _me(db_session, "reader")
    said = {"kind": "channel", "is_targeted": True}
    await _put(db_session, tenant, "1", GONE_READER, kind=None, sender_only=None, message=said)
    assert await _claim(db_session, tenant, mode="reader") is Claim.ROW
    taken = (await _rows(db_session))["1"]
    assert (taken["owner_key"], taken["kind"], taken["sender_only"]) == (ME, "channel", True)


@pytest.mark.parametrize("mode", ["reader", "writer"])
@pytest.mark.parametrize("owner", [GONE_READER, GONE_WRITER])
async def test_receipt_never_takes_over(
    db_session: AsyncSession, tenant: uuid.UUID, mode: Mode, owner: int
) -> None:
    await _me(db_session, mode)
    await _put(db_session, tenant, "1", owner)
    before = await _rows(db_session)
    assert await _claim(db_session, tenant, mode=mode, message=None) is Claim.NO
    assert await _rows(db_session) == before, "its words still wait for whoever runs them"


@pytest.mark.parametrize(
    ("body", "conversation", "expected"),
    [
        ({"kind": "dm", "is_targeted": False}, DM, ("personal", False)),
        ({"kind": "channel", "is_targeted": True}, CHAT, ("channel", True)),
        ({"kind": "group", "is_targeted": True}, "19:x@thread.v2", ("channel", True)),
        ({"kind": "dm", "is_targeted": False, "shape": [1]}, CHAT, ("personal", False)),
        ({}, DM, ("personal", None)),
        ({}, CHAT, ("channel", None)),
    ],
)
def test_classify(
    body: dict[str, Any], conversation: str, expected: tuple[str, bool | None]
) -> None:
    row = TeamsMessageAdmission(message=body, conversation_id=conversation)
    assert classify(row) == expected


@pytest.mark.parametrize("mode", ["reader", "writer"])
async def test_a_settled_receipt_leaves_a_writers_row_alone(
    db_session: AsyncSession, tenant: uuid.UUID, mode: Mode
) -> None:
    """Whether the writer lives or not, and also while a running reply is asked to take it."""
    await _me(db_session, mode)
    await _put(db_session, tenant, "alive", LIVE, offered_intent_id=MARK)
    await _put(db_session, tenant, "dead", GONE_WRITER)
    await _put(db_session, tenant, "personal", GONE_WRITER, kind="personal")
    await _put(db_session, tenant, "reader", GONE_READER)
    before = await _rows(db_session)
    for message_id in (*before, "new"):
        await record_settled_teams_message(
            db_session,
            tenant_id=tenant,
            channel_id=CHANNEL,
            message_id=message_id,
            conversation_id=CHAT,
            owner_key=ME,
            sent_at=NOW,
            mode=mode,
        )
    after = await _rows(db_session)
    assert {k: after[k] == before[k] for k in before} == {
        "alive": True,
        "dead": True,
        "personal": False,
        "reader": False,
    }
    assert [
        (after[k]["owner_key"], after[k]["handled"]) for k in ("personal", "reader", "new")
    ] == [(ME, True)] * 3


async def test_words_are_dropped_as_earlier_releases_drop_them(
    db_session: AsyncSession, tenant: uuid.UUID
) -> None:
    """A JSON null, which `message IS NULL` does not find, on every path of theirs."""
    await _me(db_session, "reader")
    for message_id in ("finished", "settled"):
        await _put(db_session, tenant, message_id, ME)
    await _put(db_session, tenant, "stale", GONE_READER, created_at=datetime.now(UTC) - HOUR)
    assert await _claim(db_session, tenant, mode="reader", message=None, message_id="receipt")
    await finish_teams_messages(
        db_session, tenant_id=tenant, channel_id=CHANNEL, message_ids=["finished"], owner_key=ME
    )
    await record_settled_teams_message(
        db_session,
        tenant_id=tenant,
        channel_id=CHANNEL,
        message_id="settled",
        conversation_id=CHAT,
        owner_key=ME,
        sent_at=NOW,
    )
    assert await _reclaim(db_session, tenant, "reader") == ([], ["stale"])
    found = await db_session.execute(
        text("SELECT message_id, message::text FROM teams_message_admissions")
    )
    assert {row.message_id: row.message for row in found} == dict.fromkeys(
        ("finished", "settled", "stale", "receipt"), "null"
    )


@pytest.mark.parametrize("sender_only", [False, True])
async def test_an_old_row_a_writer_takes_over_owes_its_notice(
    db_session: AsyncSession, tenant: uuid.UUID, sender_only: bool
) -> None:
    """One of an earlier release: who saw it is settled from its words. A 1:1 chat's is told by
    the caller, as before."""
    await _me(db_session)
    old: dict[str, Any] = {"created_at": datetime.now(UTC) - HOUR, "kind": None}
    words = WORDS | {"is_targeted": sender_only}
    await _put(db_session, tenant, "old", GONE_READER, sender_only=None, message=words, **old)
    await _put(db_session, tenant, "dm", GONE_READER, message={"kind": "dm"}, **old)
    assert await _reclaim(db_session, tenant) == ([], ["dm"])
    found = await _rows(db_session)
    kept = ("owner_key", "handled", "ending", "shown_at", "kind", "sender_only", "message")
    assert [found["old"][name] for name in kept] == [
        *(ME, True, "failed", None, "channel", sender_only, words)
    ]
    assert found["old"]["decided_at"] is not None and found["dm"]["ending"] is None
    owed = await scan(db_session, TEAMS_MESSAGES, me=ME, scope=channel_rows(tenant), window_s=600)
    assert [(row.key[2], row.ending, row.stamped) for row in owed] == [("old", "failed", False)]


async def test_a_taken_row_is_judged_in_one_read(
    db_session: AsyncSession, tenant: uuid.UUID
) -> None:
    """Whether its owner lives, and what it was: the second read would be one more wait
    under the row's lock, for every message of a dead process."""
    await _me(db_session, "reader")
    await _put(db_session, tenant, "1", GONE_READER)
    asked: list[str] = []
    connection = (await db_session.connection()).sync_connection

    def count(*args: Any) -> None:
        if "message_workers" in args[2]:
            asked.append(args[2])

    event.listen(connection, "before_cursor_execute", count)
    try:
        assert await _claim(db_session, tenant, mode="reader") is Claim.ROW
    finally:
        event.remove(connection, "before_cursor_execute", count)
    assert len(asked) == 3, "the row's owner once; this process pinned, then judged"


async def test_reclaim_condition(db_session: AsyncSession, tenant: uuid.UUID) -> None:
    await _me(db_session)
    old = {"kind": None, "sender_only": None}
    await _put(db_session, tenant, "1", GONE_READER, **old)
    await _put(db_session, tenant, "2", GONE_WRITER)
    await _put(db_session, tenant, "3", GONE_WRITER, kind="personal")
    await _put(db_session, tenant, "4", GONE_READER, offered_intent_id=MARK, pass_seen_at=NOW)
    await _put(db_session, tenant, "5", GONE_WRITER, message={"kind": "dm"}, **old)
    before = await _rows(db_session)

    assert await _reclaim(db_session, tenant) == (["1", "3", "4", "5"], [])

    after = await _rows(db_session)
    assert {k: (r["owner_key"], r["kind"]) for k, r in after.items()} == {
        "1": (ME, "channel"),
        "2": (GONE_WRITER, "channel"),
        "3": (ME, "personal"),
        "4": (ME, "channel"),
        "5": (ME, "personal"),
    }
    assert after["2"] == before["2"], "the pass's"
    assert (after["4"]["offered_intent_id"], after["4"]["pass_seen_at"]) == (None, None)


async def test_an_old_row_reclaimed_by_a_writer_is_found_again_after_it_dies(
    db_session: AsyncSession, tenant: uuid.UUID
) -> None:
    """A 1:1 message without a `kind`: two restarts later the reclaim must still see it."""
    await _me(db_session)
    await _put(
        db_session, tenant, "1", GONE_READER, kind=None, sender_only=None, message={"kind": "dm"}
    )
    assert await _reclaim(db_session, tenant) == (["1"], [])
    await stop_worker(db_session, owner_key=ME)
    later = 2**40 + 9
    await register_worker(db_session, owner_key=later, platform="teams", mode="reader")
    now = datetime.now(UTC)
    found = await reclaim_teams_messages(
        db_session,
        tenant_id=tenant,
        owner_key=later,
        replay_after=now - timedelta(minutes=10),
        horizon=now - timedelta(days=1),
    )
    assert [row.message_id for row in found.replay] == ["1"]


@pytest.mark.parametrize("act", ["words", "receipt", "reclaim"])
async def test_fenced_writer_keeps_its_mode(
    db_session: AsyncSession, tenant: uuid.UUID, act: str
) -> None:
    """Its registration was pruned and its key is free: what it stores is still the pass's."""
    if act == "reclaim":
        await _put(db_session, tenant, "1", GONE_READER)
        assert await _reclaim(db_session, tenant) == ([], [])
    else:
        message = WORDS if act == "words" else None
        assert await _claim(db_session, tenant, message=message) is Claim.NO
    registered = (
        await db_session.execute(
            text("SELECT mode, last_seen_at FROM message_workers WHERE owner_key = :me"),
            {"me": ME},
        )
    ).all()
    rows = await _rows(db_session)
    if act != "words":
        assert registered == []
        assert [r["owner_key"] for r in rows.values()] == ([GONE_READER] if rows else [])
        return
    assert [tuple(row) for row in registered] == [("writer", None)]
    owed = await scan(db_session, TEAMS_MESSAGES, me=LIVE, scope=channel_rows(tenant), window_s=600)
    assert [(row.key, row.waiting) for row in owed] == [(teams_key(tenant, CHANNEL, "1"), True)]


async def _hold(
    session: AsyncSession, tenant: uuid.UUID, *ids: str, proceed: Any = lambda: True
) -> str | None:
    return await hold_teams_messages(
        session,
        tenant_id=tenant,
        channel_id=CHANNEL,
        conversation_id=CHAT,
        message_ids=ids,
        owner_key=ME,
        proceed=proceed,
    )


async def test_a_hold_names_one_message_to_answer_once_per_chat(
    db_session: AsyncSession, tenant: uuid.UUID
) -> None:
    await _me(db_session)
    earlier = NOW - timedelta(minutes=1)
    for message_id, at in (("b", earlier), ("a", NOW), ("c", NOW + timedelta(minutes=1))):
        await _put(db_session, tenant, message_id, ME, created_at=at)
    assert await _hold(db_session, tenant, "a", "b") == "a", "the later of the two"
    assert await _hold(db_session, tenant, "a", "b") is None
    assert await _hold(db_session, tenant, "c") is None, "the chat was told"


@pytest.mark.parametrize("written_by", ["this release", "an earlier one", "nobody can tell"])
async def test_a_notice_for_one_person_covers_only_that_persons_messages(
    db_session: AsyncSession, tenant: uuid.UUID, written_by: str
) -> None:
    await _me(db_session)
    alone: dict[str, Any] = {"sender_only": True}
    openly: dict[str, Any] = {}
    if written_by == "an earlier one":
        alone = {"sender_only": None, "message": WORDS | {"is_targeted": True}}
        openly = {"sender_only": None, "message": WORDS | {"is_targeted": False}}
    if written_by == "nobody can tell":
        alone = {"sender_only": None, "message": {"kind": "channel"}}
    await _put(db_session, tenant, "1", ME, **alone)
    await _put(db_session, tenant, "2", ME)
    await _put(db_session, tenant, "3", ME, user_id="u-2", **openly)
    await _put(db_session, tenant, "4", ME, user_id="u-3")
    held = [await _hold(db_session, tenant, message_id) for message_id in "1234"]
    assert held == ["1", None, "3", None], "the third is open, and told everyone"


@pytest.mark.parametrize("left", [None, "waiting", "card"])
async def test_a_message_stored_as_ended_owes_its_notice_or_changes_nothing(
    db_session: AsyncSession, tenant: uuid.UUID, left: str | None
) -> None:
    await _me(db_session)
    if left is not None:
        ended = {"handled": True, "ending": "card"} if left == "card" else {}
        await _put(db_session, tenant, "1", GONE_WRITER, **ended)
    before = (await _rows(db_session)).get("1")
    claimed = await _claim(db_session, tenant, ended=True)
    stored = (await _rows(db_session))["1"]
    if left is not None:
        assert claimed is Claim.NO and stored == before
        return
    assert claimed is Claim.ROW
    assert (stored["handled"], stored["ending"], stored["shown_at"]) == (True, "failed", None)
    assert stored["decided_at"] is not None and stored["message"] == WORDS


async def test_a_hold_that_was_not_sent_is_owed_by_the_next_message(
    db_session: AsyncSession, tenant: uuid.UUID
) -> None:
    await _me(db_session)
    for message_id in ("1", "2"):
        await _put(db_session, tenant, message_id, ME)
    assert await _hold(db_session, tenant, "1") == "1"
    key = teams_key(tenant, CHANNEL, "1")
    assert not await unhold_teams_message(db_session, key=key, owner_key=LIVE)
    assert await unhold_teams_message(db_session, key=key, owner_key=ME)
    assert await _hold(db_session, tenant, "2") == "2"


async def test_a_hold_skips_what_was_decided_meanwhile(
    db_session: AsyncSession, tenant: uuid.UUID
) -> None:
    await _me(db_session)
    await _put(db_session, tenant, "1", ME)
    await _put(db_session, tenant, "2", ME, handled=True, ending="failed")
    assert await _hold(db_session, tenant, "1", "2") == "1"


async def test_hold_asks_proceed_under_the_lock(
    db_session: AsyncSession, sessions: async_sessionmaker[AsyncSession], tenant: uuid.UUID
) -> None:
    await _me(db_session)
    await _put(db_session, tenant, "1", ME)
    await db_session.commit()
    live = [True]
    async with sessions() as other, sessions() as mine:
        await other.execute(text("SELECT 1 FROM teams_message_admissions FOR UPDATE"))
        blocker = await backend(other)
        waiting = asyncio.create_task(_hold(mine, tenant, "1", proceed=lambda: live[0]))
        await wait_for_pg_blocker(sessions, blocker=blocker, work=waiting, boundary="the hold")
        live[0] = False
        await other.rollback()
        async with hang_limit("the hold"):
            assert await waiting is None
        await mine.commit()
    assert (await _rows(db_session))["1"]["notice_sent"] is False


DAY, HOUR = timedelta(days=1), timedelta(hours=1)


async def _old_rows(session: AsyncSession, tenant: uuid.UUID) -> None:
    """Twelve rows that arrived 48 h ago, one for each line of the prune's rule."""
    decided: dict[str, Any] = {
        "handled": True,
        "decided_at": datetime.now(UTC) - 2 * DAY,
        "created_at": datetime.now(UTC) - 2 * DAY,
    }
    waiting = {"created_at": decided["created_at"]}
    shown = {"shown_at": decided["decided_at"]}
    just_now = {"decided_at": datetime.now(UTC) - timedelta(minutes=1)}
    for message_id, owner, values in (
        ("01", ME, decided | {"ending": "card"}),
        ("02", ME, decided | {"ending": "card"} | just_now),
        ("03", ME, decided | {"ending": "failed"}),
        ("04", GONE_WRITER, decided | {"ending": "failed"}),
        ("05", GONE_WRITER, decided | {"ending": "failed"} | shown),
        ("06", LIVE, decided | {"ending": "expired"}),
        ("07", ME, waiting),
        ("08", GONE_WRITER, waiting),
        ("09", GONE_READER, waiting),
        ("10", LIVE, {"handled": True, "created_at": decided["created_at"]}),
        ("11", GONE_WRITER, waiting | {"kind": "personal"}),
        ("12", GONE_WRITER, decided | {"ending": "failed", "user_id": None}),
    ):
        await _put(session, tenant, message_id, owner, **values)
    await session.commit()


@pytest.mark.parametrize(
    ("outside", "kept", "owing"),
    [
        (False, ["02", "03", "04", "07", "08"], 1),
        (True, ["02", "03", "07"], 3),
    ],
)
async def test_prune_table(
    db_session: AsyncSession, tenant: uuid.UUID, outside: bool, kept: list[str], owing: int
) -> None:
    await _me(db_session)
    await _old_rows(db_session, tenant)
    other = (await make_tenant(db_session, workspace_id="another")).id
    await _put(db_session, other, "04", GONE_WRITER, created_at=NOW - 2 * DAY)
    with capture_logs() as logs:
        pruned = await prune_teams_messages(
            db_session,
            tenant_id=tenant,
            before=datetime.now(UTC) - DAY,
            owner_key=ME,
            scope=false() if outside else None,
        )
    table = TeamsMessageAdmission
    left = await db_session.scalars(
        select(table.message_id).where(table.tenant_id == tenant).order_by(table.message_id)
    )
    assert list(left) == kept
    assert pruned == 12 - len(kept)
    assert [e["rows"] for e in logs if e["event"] == "teams.admission.pruned_owing"] == [owing]
    untouched = await db_session.scalar(select(table.message_id).where(table.tenant_id == other))
    assert untouched == "04", "another organisation's row is not this process's to prune"


async def test_prune_unknown_kind(db_session: AsyncSession, tenant: uuid.UUID) -> None:
    await _me(db_session)
    created = datetime.now(UTC) - 2 * DAY
    await _put(db_session, tenant, "1", GONE_WRITER, kind=None, message={}, created_at=created)
    before = datetime.now(UTC) - DAY
    assert (
        await prune_teams_messages(db_session, tenant_id=tenant, before=before, owner_key=ME) == 1
    )


async def test_purge(db_session: AsyncSession, tenant: uuid.UUID) -> None:
    await _me(db_session)
    at = datetime.now(UTC) - timedelta(hours=30)
    aged = {"created_at": at}
    for message_id, values in {
        "failed": {"handled": True, "ending": "failed", "decided_at": at, "pass_seen_at": at},
        "card": {"handled": True, "ending": "card", "decided_at": at},
        "waiting": {"offered_intent_id": MARK},
        "shown": {"handled": True, "ending": "failed", "decided_at": at, "shown_at": at},
        "old": {"handled": True},
    }.items():
        await _put(db_session, tenant, message_id, ME, **(aged | values))

    assert await forget_teams_messages_for_user(db_session, tenant_id=tenant, user_id="u-1") == 5

    rows = await _rows(db_session)
    assert {k: (r["ending"], r["decided_at"], r["offered_intent_id"]) for k, r in rows.items()} == {
        "failed": ("expired", at, None),
        "card": ("expired", at, None),
        "waiting": ("expired", None, None),
        "shown": ("failed", at, None),
        "old": (None, None, None),
    }
    assert {
        (r["user_id"], r["message"], r["handled"], r["pass_seen_at"]) for r in rows.values()
    } == {(None, None, True, None)}
    before = datetime.now(UTC) - DAY
    assert (
        await prune_teams_messages(db_session, tenant_id=tenant, before=before, owner_key=ME) == 5
    ), "a purge keeps none of them longer"


async def test_old_purge_then_restore(db_session: AsyncSession, tenant: uuid.UUID) -> None:
    """An earlier release clears the person and the words, and leaves `ending` in place."""
    await _me(db_session)
    await _put(db_session, tenant, "card", ME, handled=True, ending="card")
    await _put(db_session, tenant, "failed", ME, handled=True, ending="failed")
    await db_session.execute(
        update(TeamsMessageAdmission).values(user_id=None, message=None, handled=True)
    )
    keys = {name: teams_key(tenant, CHANNEL, name) for name in ("card", "failed")}

    told = await live_failure(
        db_session,
        TEAMS_MESSAGES,
        list(keys.values()),
        me=ME,
        bodies=dict.fromkeys(keys.values(), WORDS),
    )

    assert (told.decided, set(told.others)) == ([], set(keys.values())), "nothing is ours to tell"
    rows = await _rows(db_session)
    assert {k: (r["ending"], r["message"]) for k, r in rows.items()} == {
        "card": ("card", None),
        "failed": ("failed", None),
    }
    scope = channel_rows(tenant)
    assert await scan(db_session, TEAMS_MESSAGES, me=ME, scope=scope, window_s=600) == []


async def test_what_a_lost_claim_left_is_read_back(
    db_session: AsyncSession, tenant: uuid.UUID
) -> None:
    await _me(db_session)
    await _put(db_session, tenant, "mine", ME)
    await _put(db_session, tenant, "ended", ME, handled=True)
    await _put(db_session, tenant, "theirs", LIVE)
    found = {
        name: (
            await teams_message_standing(
                db_session, key=(key := teams_key(tenant, CHANNEL, name)), owner_key=ME
            ),
            await teams_message_exists(db_session, key=key),
        )
        for name in ("mine", "ended", "theirs", "absent")
    }
    assert found == {
        "mine": ("mine", True),
        "ended": ("other", True),
        "theirs": ("other", True),
        "absent": ("none", False),
    }


async def test_only_waiting_unoffered_messages_of_mine_are_still_mine(
    db_session: AsyncSession, tenant: uuid.UUID
) -> None:
    await _put(db_session, tenant, "mine", ME)
    await _put(db_session, tenant, "offered", ME, offered_intent_id=MARK)
    await _put(db_session, tenant, "ended", ME, handled=True)
    await _put(db_session, tenant, "theirs", LIVE)
    mine = await own_teams_messages(
        db_session,
        tenant_id=tenant,
        channel_id=CHANNEL,
        message_ids=("mine", "offered", "ended", "theirs", "absent"),
        owner_key=ME,
    )
    assert mine == {"mine"}


async def test_a_batch_of_any_size_sends_the_same_number_of_parameters(
    db_session: AsyncSession, tenant: uuid.UUID
) -> None:
    await _me(db_session)
    await _put(db_session, tenant, "1", ME)

    async def run(ids: Collection[str]) -> list[int]:
        keys = [teams_key(tenant, CHANNEL, i) for i in ids]
        counts: list[int] = []

        def count(*args: Any) -> None:
            counts.append(len(args[3]))

        engine = db_session.get_bind().engine
        event.listen(engine, "before_cursor_execute", count)
        try:
            named = {"tenant_id": tenant, "channel_id": CHANNEL, "message_ids": ids}
            await own_teams_messages(db_session, owner_key=ME, **named)
            await _hold(db_session, tenant, *ids)
            await decide(db_session, TEAMS_MESSAGES, keys, me=ME, ending="failed")
            await finish_teams_messages(db_session, owner_key=ME, answered=True, **named)
        finally:
            event.remove(engine, "before_cursor_execute", count)
        return counts

    one = await run(["1"])
    await db_session.execute(
        update(TeamsMessageAdmission).values(handled=False, ending=None, notice_sent=False)
    )
    assert await run([str(i) for i in range(40_000)]) == one


async def test_opposite_batches_never_deadlock(
    sessions: async_sessionmaker[AsyncSession], db_session: AsyncSession, tenant: uuid.UUID
) -> None:
    """Each locks its rows in the order of their key. The run beside each other could pass by
    luck without it, so the statements are read too."""
    await _me(db_session)
    ids = [f"{i:03}" for i in range(60)]
    for message_id in ids:
        await _put(db_session, tenant, message_id, ME)
    await db_session.commit()
    named = {"tenant_id": tenant, "channel_id": CHANNEL}

    async def go(work: int, order: list[str]) -> None:
        async with sessions.begin() as session:
            if work == 0:
                await _hold(session, tenant, *order)
            elif work == 1:
                keys = [teams_key(tenant, CHANNEL, i) for i in order]
                await decide(session, TEAMS_MESSAGES, keys, me=ME, ending="failed")
            elif work == 2:
                await finish_teams_messages(session, message_ids=order, owner_key=ME, **named)
            elif work == 3:
                before = datetime.now(UTC) + DAY
                await prune_teams_messages(session, tenant_id=tenant, before=before, owner_key=ME)
            else:
                await forget_teams_messages_for_user(session, tenant_id=tenant, user_id="u-1")

    locks: list[str] = []

    def note(*args: Any) -> None:
        if "FOR UPDATE" in args[2]:
            locks.append(" ".join(args[2].split()))

    engine = sessions.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", note)
    try:
        async with hang_limit("the batches"):
            batches = [go(work, order) for work in range(5) for order in (ids, ids[::-1])]
            await asyncio.gather(*batches)
    finally:
        event.remove(engine, "before_cursor_execute", note)
    in_order = "ORDER BY " + ", ".join(
        f"teams_message_admissions.{name}" for name in ("tenant_id", "channel_id", "message_id")
    )
    assert len(locks) >= 10 and [lock for lock in locks if in_order not in lock] == []


@pytest.mark.parametrize("first", ["the form", "the purge"])
async def test_a_purge_and_a_form_submit_leave_nothing_of_the_person(
    sessions: async_sessionmaker[AsyncSession],
    db_session: AsyncSession,
    tenant: uuid.UUID,
    first: str,
) -> None:
    """Both write the form and then the message. Whichever is between the two when the other
    begins, both finish, and no words of the person stay."""
    await _me(db_session)
    await create_wizard_session(
        db_session,
        short_id="form1",
        tenant_id=tenant,
        account_id=None,
        requester_platform_user_id="u-1",
        channel_id=CHANNEL,
        message_id="5",
        spec={},
        answers={},
        current_step=0,
        status="open",
        expires_at=NOW + DAY,
        now=NOW,
    )
    await db_session.commit()

    async def submit(session: AsyncSession) -> bool:
        claimed = await try_claim_submit(
            session, short_id="form1", answers={}, current_step=0, expected_updated_at=NOW, now=NOW
        )
        return claimed is not None

    async def store(session: AsyncSession) -> None:
        assert await _claim(session, tenant, message_id="form1") is Claim.ROW

    async def forms(session: AsyncSession) -> None:
        await delete_wizard_sessions_for_platform_user(
            session, platform_user_id="u-1", tenant_id=tenant
        )

    async def messages(session: AsyncSession) -> None:
        await forget_teams_messages_for_user(session, tenant_id=tenant, user_id="u-1")

    async def purge(session: AsyncSession) -> None:
        await forms(session)
        await messages(session)

    if first == "the form":
        await run_behind(sessions, hold=submit, meanwhile=store, run=purge)
    else:
        assert await run_behind(sessions, hold=forms, meanwhile=messages, run=submit) is False

    async with sessions() as session:
        kept = [(r["user_id"], r["message"], r["ending"]) for r in (await _rows(session)).values()]
    assert kept == ([(None, None, "expired")] if first == "the form" else [])


async def test_workers_named_by_a_row_stay_registered(
    db_session: AsyncSession, tenant: uuid.UUID
) -> None:
    await _put(db_session, tenant, "1", GONE_WRITER)
    await db_session.commit()
    assert await prune_workers(db_session, platform="teams", rows=TEAMS_MESSAGES) == 1
    left = await db_session.scalars(text("SELECT owner_key FROM message_workers ORDER BY 1"))
    assert list(left) == [GONE_WRITER, LIVE]


@pytest.mark.parametrize("open_rows", [0, 200])
async def test_the_pass_reads_what_is_open_and_not_the_table(
    db_session: AsyncSession, tenant: uuid.UUID, open_rows: int
) -> None:
    """Each round asks, also an idle one and with the setting off."""
    await _me(db_session)
    await db_session.execute(
        text(
            "INSERT INTO teams_message_admissions (tenant_id, channel_id, message_id,"
            " conversation_id, user_id, owner_key, handled, sent_at, created_at, kind)"
            " SELECT :tenant, 'c', n::text, 'c', 'u', :me, n > :open, now(),"
            " now() - interval '1 day' + n * interval '1 second', 'channel'"
            " FROM generate_series(1, 20000) n"
        ),
        {"tenant": tenant, "me": ME, "open": open_rows},
    )
    await db_session.execute(text("ANALYZE teams_message_admissions"))
    read: list[tuple[str, Any]] = []
    connection = (await db_session.connection()).sync_connection

    def note(*args: Any) -> None:
        read.append((args[2], args[3]))

    event.listen(connection, "before_cursor_execute", note)
    try:
        found = await scan(
            db_session, TEAMS_MESSAGES, me=ME, scope=channel_rows(tenant), window_s=600
        )
    finally:
        event.remove(connection, "before_cursor_execute", note)
    assert len(found) == open_rows
    [(statement, given)] = read
    plan = await (await db_session.connection()).exec_driver_sql(f"EXPLAIN {statement}", given)
    shown = "\n".join(plan.scalars())
    assert "ix_teams_message_admissions_open" in shown and "Seq Scan on teams_" not in shown, shown
