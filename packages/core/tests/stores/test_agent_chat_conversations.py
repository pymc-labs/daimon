"""Agent chat conversations: one turn at a time, a queued follow-up, a claim on a stale runner."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from daimon.core._models import AgentChatConversation
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.turn import steering
from daimon.testing.factories import make_account
from mux.contracts.ids import ResourceRef
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

NOW = datetime(2026, 12, 18, 12, tzinfo=UTC)


async def test_a_conversation_runs_one_turn_then_its_queued_follow_up(
    db_session: AsyncSession,
) -> None:
    account = await make_account(db_session)
    tenant, conversation = account.tenant_id, uuid.uuid4()
    row = await conversations.create(
        db_session,
        conversation_id=conversation,
        tenant_id=tenant,
        account_id=account.id,
        external_user_id="person",
        agent_id="agent",
        agent_name="helper",
        platform="discord",
        channel_id="channel",
        surface="agent_chat",
        personal_memory=False,
        billing_exempt=None,
        agent_revision="revision",
        title=None,
        now=NOW,
    )
    assert row.status == "idle", "a new conversation has no turn yet"
    key = {"tenant_id": tenant, "conversation_id": conversation}
    began = await conversations.begin_turn(db_session, **key, turn_id="t1", message="hi", now=NOW)
    assert began is not None and began.status == "running", "its first turn starts"
    assert await conversations.begin_turn(db_session, **key, turn_id="x", message="m", now=NOW) is (
        None
    ), "a second turn never starts while one runs"
    await conversations.queue_next(db_session, **key, turn_id="t2", message="a", now=NOW)
    queued = await conversations.queue_next(db_session, **key, turn_id="t3", message="b", now=NOW)
    assert queued is not None and (queued.next_turn_id, queued.next_message) == ("t2", "a\n\nb"), (
        "later messages join the one queued follow-up"
    )
    stale = await conversations.finish_turn(
        db_session, **key, turn_id="old", error=None, cost_usd=None, now=NOW
    )
    assert stale is None, "a runner that lost its turn changes nothing"
    after = await conversations.finish_turn(
        db_session, **key, turn_id="t1", error=None, cost_usd=Decimal(1), now=NOW
    )
    assert after is not None and (after.status, after.turn_id, after.message) == (
        "running",
        "t2",
        "a\n\nb",
    ), "the follow-up starts as the turn ends"
    later = NOW + timedelta(minutes=5)
    assert await conversations.request_cancel(db_session, **key, now=NOW), "a stop is asked"
    assert not await conversations.heartbeat(
        db_session, **key, turn_id="t2", now=later, stale_before=NOW
    ), "a runner seen at the cutoff is not stale"
    claimed = await conversations.heartbeat(
        db_session, **key, turn_id="t2", now=later, stale_before=later
    )
    assert claimed is not None and claimed.cancel_requested, "a stale runner is claimed once"
    done = await conversations.finish_turn(
        db_session, **key, turn_id="t2", error="boom", cost_usd=None, now=later
    )
    assert done is not None and (done.status, done.error, done.cancel_requested) == (
        "failed",
        "boom",
        False,
    ), "it rests failed, its stop answered"
    assert await conversations.set_cost(db_session, **key, turn_id="t2", cost_usd=Decimal("0.5"))
    assert await conversations.archive(db_session, **key, now=later) is not None, "archived once"
    assert await conversations.begin_turn(
        db_session, **key, turn_id="t4", message="m", now=later
    ) is (None), "an archived conversation takes no turn"
    owned = await conversations.list_owned(
        db_session, tenant_id=tenant, account_id=account.id, agent_id="agent"
    )
    assert [each.cost_usd for each in owned] == [Decimal("0.5")], "the late cost is kept"


async def test_a_queued_follow_up_from_before_keyed_rows_still_starts(
    db_session: AsyncSession,
) -> None:
    account = await make_account(db_session)
    key = {"tenant_id": account.tenant_id, "conversation_id": uuid.uuid4()}
    await conversations.create(
        db_session,
        **key,
        account_id=account.id,
        external_user_id="person",
        agent_id="agent",
        agent_name="helper",
        platform="discord",
        channel_id="channel",
        surface="agent_chat",
        personal_memory=False,
        billing_exempt=None,
        agent_revision="revision",
        title=None,
        now=NOW,
    )
    await conversations.begin_turn(db_session, **key, turn_id="first", message="first", now=NOW)
    await conversations.queue_next(db_session, **key, turn_id="next", message="next", now=NOW)
    following = await conversations.finish_turn(
        db_session, **key, turn_id="first", error=None, cost_usd=None, now=NOW
    )
    assert following is not None and (following.turn_id, following.message) == ("next", "next")


@pytest.mark.parametrize("processed_receipt", [False, True])
async def test_replay_never_uses_an_appended_queue_as_offered_text(
    db_session: AsyncSession,
    processed_receipt: bool,
) -> None:
    account = await make_account(db_session)
    key = {"tenant_id": account.tenant_id, "conversation_id": uuid.uuid4()}
    await conversations.create(
        db_session,
        **key,
        account_id=account.id,
        external_user_id="person",
        agent_id="agent",
        agent_name="helper",
        platform="discord",
        channel_id="channel",
        surface="agent_chat",
        personal_memory=False,
        billing_exempt=None,
        agent_revision="revision",
        title=None,
        now=NOW,
    )
    await conversations.begin_turn(db_session, **key, turn_id="first", message="first", now=NOW)
    await conversations.set_session(db_session, **key, session_id="session-offer")
    await conversations.queue_next(db_session, **key, turn_id="A", message="A", now=NOW)
    await conversations.queue_next(db_session, **key, turn_id="B", message="B", now=NOW)
    if processed_receipt:
        await conversations.record_processed_offer(db_session, **key, key="A", text="A")
    target = ResourceRef(
        id="session-offer",
        kind="session",
        provider="selfhosted",
        account_scope_id="account",
        tenant_id="tenant",
        account_id="account",
    )
    assert await conversations.queued_text_for_input(
        db_session, tenant_id=account.tenant_id, target=target, input_id="A"
    ) == (("A", "A") if processed_receipt else None)
    following = await conversations.finish_turn(
        db_session, **key, turn_id="first", error=None, cost_usd=None, now=NOW
    )
    assert following is not None and following.message == "A\n\nB"


async def test_mixed_workers_use_the_legacy_queue_as_the_authority(
    db_session: AsyncSession,
) -> None:
    account = await make_account(db_session)

    async def running() -> dict[str, uuid.UUID]:
        key = {"tenant_id": account.tenant_id, "conversation_id": uuid.uuid4()}
        await conversations.create(
            db_session,
            **key,
            account_id=account.id,
            external_user_id="person",
            agent_id="agent",
            agent_name="helper",
            platform="discord",
            channel_id="channel",
            surface="agent_chat",
            personal_memory=False,
            billing_exempt=None,
            agent_revision="revision",
            title=None,
            now=NOW,
        )
        await conversations.begin_turn(db_session, **key, turn_id="first", message="first", now=NOW)
        return key

    appended = await running()
    await conversations.queue_next(
        db_session, **appended, turn_id="keyed", message="keyed", offer_key="keyed", now=NOW
    )
    await db_session.execute(
        update(AgentChatConversation)
        .where(AgentChatConversation.id == appended["conversation_id"])
        .values(next_message="keyed\n\nolder")
    )
    read = await conversations.get(db_session, **appended)
    assert read is not None and read.next_message == "keyed\n\nolder"
    joined = await conversations.queue_next(
        db_session, **appended, turn_id="newer", message="newer", now=NOW
    )
    assert joined is not None and joined.next_message == "keyed\n\nolder\n\nnewer"
    added = await conversations.finish_turn(
        db_session, **appended, turn_id="first", error=None, cost_usd=None, now=NOW
    )
    assert added is not None and (added.turn_id, added.message) == (
        "keyed",
        "keyed\n\nolder\n\nnewer",
    )

    drained = await running()
    await conversations.queue_next(
        db_session, **drained, turn_id="keyed", message="keyed", offer_key="keyed", now=NOW
    )
    await db_session.execute(
        update(AgentChatConversation)
        .where(AgentChatConversation.id == drained["conversation_id"])
        .values(next_turn_id=None, next_message=None)
    )
    read = await conversations.get(db_session, **drained)
    assert read is not None and read.next_message is None
    cleared = await conversations.finish_turn(
        db_session, **drained, turn_id="first", error=None, cost_usd=None, now=NOW
    )
    assert cleared is not None and cleared.status == "idle" and cleared.next_message is None

    processed = await running()
    queued = await conversations.queue_next(
        db_session,
        **processed,
        turn_id="keyed",
        message="already answered",
        offer_key="keyed",
        receipt_processed=True,
        now=NOW,
    )
    assert queued is not None and queued.next_message is None
    assert queued.processed_offers == {"keyed": "already answered"}
    await conversations.set_session(db_session, **processed, session_id="processed-session")
    assert await conversations.queued_text_for_input(
        db_session,
        tenant_id=account.tenant_id,
        target=ResourceRef(
            id="processed-session",
            kind="session",
            provider="selfhosted",
            account_scope_id="account",
            tenant_id="tenant",
            account_id="account",
        ),
        input_id="keyed",
    ) == ("keyed", "already answered")
    # A rolled-back worker finishes using only the scalar fields. On upgrade,
    # the durable receipt remains, without a second waiting queue.
    await db_session.execute(
        update(AgentChatConversation)
        .where(AgentChatConversation.id == processed["conversation_id"])
        .values(status="idle", message=None, next_turn_id=None, next_message=None)
    )
    began = await conversations.begin_turn(
        db_session, **processed, turn_id="after-upgrade", message="new request", now=NOW
    )
    assert began is not None and began.message == "new request"
    upgraded = await conversations.finish_turn(
        db_session, **processed, turn_id="after-upgrade", error=None, cost_usd=None, now=NOW
    )
    assert upgraded is not None and upgraded.status == "idle" and upgraded.next_message is None
    assert upgraded.processed_offers == {}
    await conversations.record_processed_offer(
        db_session, **processed, key="late", text="late answer"
    )
    archived = await conversations.archive(db_session, **processed, now=NOW)
    assert archived is not None and archived.processed_offers == {}


async def test_old_drain_then_same_text_from_a_new_sender_keeps_the_new_identity(
    db_session: AsyncSession,
) -> None:
    """An old worker clears the scalar queue and queues a new sender's message."""
    from daimon.core.stores.agent_chat_conversations import Sender

    account = await make_account(db_session)
    key = {"tenant_id": account.tenant_id, "conversation_id": uuid.uuid4()}
    await conversations.create(
        db_session,
        **key,
        account_id=account.id,
        external_user_id="person",
        agent_id="agent",
        agent_name="helper",
        platform="discord",
        channel_id="channel",
        surface="agent_chat",
        personal_memory=False,
        billing_exempt=None,
        agent_revision="revision",
        title=None,
        now=NOW,
    )
    await conversations.begin_turn(db_session, **key, turn_id="first", message="first", now=NOW)
    await conversations.queue_next(
        db_session,
        **key,
        turn_id="old-offer",
        message="continue",
        offer_key="old-offer",
        receipt_processed=True,
        now=NOW,
    )
    for new_text in ("continue", "continue\n\nmore"):
        await db_session.execute(
            update(AgentChatConversation)
            .where(AgentChatConversation.id == key["conversation_id"])
            .values(
                next_turn_id="new-message",
                next_message=new_text,
                next_role="member",
                next_role_ids=["r_member"],
                next_sender=Sender(
                    platform="discord", external_user_id="member1", surface="agent_chat"
                ).model_dump(mode="json"),
            )
        )
        following = await conversations.finish_turn(
            db_session, **key, turn_id="first", error=None, cost_usd=None, now=NOW
        )
        assert following is not None
        assert (following.turn_id, following.message) == ("new-message", new_text)
        assert (following.role, following.role_ids) == ("member", ["r_member"])
        assert following.sender is not None and following.sender.external_user_id == "member1"
        # Reset the row to another old worker's drain and append in this same scenario.
        await db_session.execute(
            update(AgentChatConversation)
            .where(AgentChatConversation.id == key["conversation_id"])
            .values(turn_id="first", message="first", next_turn_id=None, next_message=None)
        )


async def test_settlement_receipt_survives_restart_before_finish(
    db_session: AsyncSession,
) -> None:
    account = await make_account(db_session)
    key = {"tenant_id": account.tenant_id, "conversation_id": uuid.uuid4()}
    await conversations.create(
        db_session,
        **key,
        account_id=account.id,
        external_user_id="person",
        agent_id="agent",
        agent_name="helper",
        platform="discord",
        channel_id="channel",
        surface="agent_chat",
        personal_memory=False,
        billing_exempt=None,
        agent_revision="revision",
        title=None,
        now=NOW,
    )
    await conversations.begin_turn(db_session, **key, turn_id="first", message="first", now=NOW)
    await conversations.queue_next(
        db_session, **key, turn_id="offered", message="follow-up", offer_key="offered", now=NOW
    )
    reply = steering.begin()
    assert steering.bind("person", "session") is reply
    answers = iter(("queued", "processed"))

    async def steer(_text: str, _key: str, _media: object) -> str:
        return next(answers)

    async def end() -> None:
        return None

    async def save(offer_key: str, text: str) -> None:
        await conversations.record_processed_offer(db_session, **key, key=offer_key, text=text)

    reply.persist_processed = save
    reply.open("session", steer, end)
    assert await steering.offer(reply, "person", "follow-up", "offered")
    await steering.settle(reply)
    queued = await conversations.get(db_session, **key)
    assert queued is not None and queued.next_message is None
    assert queued.processed_offers == {"offered": "follow-up"}
    assert reply.confirmed("offered") is False
    assert steering.take_processed("offered")
    # A new worker has no reply object or in-memory receipt.
    steering.current.set(None)
    await db_session.flush()
    db_session.expunge_all()
    following = await conversations.finish_turn(
        db_session, **key, turn_id="first", error=None, cost_usd=None, now=NOW
    )
    assert following is not None and following.status == "idle"
    assert following.next_message is None
    assert following.processed_offers == {}, "completed replies shed settled receipts"


async def test_exact_receipt_for_one_paragraph_message_still_counts_after_restart(
    db_session: AsyncSession,
) -> None:
    account = await make_account(db_session)
    key = {"tenant_id": account.tenant_id, "conversation_id": uuid.uuid4()}
    await conversations.create(
        db_session,
        **key,
        account_id=account.id,
        external_user_id="person",
        agent_id="agent",
        agent_name="helper",
        platform="discord",
        channel_id="channel",
        surface="agent_chat",
        personal_memory=False,
        billing_exempt=None,
        agent_revision="revision",
        title=None,
        now=NOW,
    )
    await conversations.begin_turn(db_session, **key, turn_id="first", message="first", now=NOW)
    text = "paragraph one\n\nparagraph two"
    await conversations.queue_next(
        db_session, **key, turn_id="one-offer", message=text, offer_key="one-offer", now=NOW
    )
    # The receipt is durable, then an older scalar writer leaves the same
    # waiting message. No text separator is an identity signal.
    await db_session.execute(
        update(AgentChatConversation)
        .where(AgentChatConversation.id == key["conversation_id"])
        .values(processed_offers={"one-offer": text})
    )
    db_session.expunge_all()
    following = await conversations.finish_turn(
        db_session, **key, turn_id="first", error=None, cost_usd=None, now=NOW
    )
    assert following is not None and following.status == "idle"
    assert following.next_message is None


async def test_a_conversations_turn_costs_answer_from_any_start(db_session: AsyncSession) -> None:
    """A running turn costs its requests so far; an earlier turn of a conversation nobody
    pays for still answers; a late measure moves an earlier turn's cost only, and the
    latest turn's cost is the one read from its start."""
    from daimon.core.stores.agent_chat_conversations import RequestCost, TurnCost, cost_since

    account = await make_account(db_session)
    key = {"tenant_id": account.tenant_id, "conversation_id": uuid.uuid4()}
    await conversations.create(
        db_session,
        **key,
        account_id=account.id,
        external_user_id="person",
        agent_id="agent",
        agent_name="helper",
        platform="discord",
        channel_id="channel",
        surface="agent_chat",
        personal_memory=False,
        billing_exempt="mcp-internal-caller",
        agent_revision="revision",
        title=None,
        now=NOW,
    )
    await conversations.begin_turn(db_session, **key, turn_id="t1", message="hi", now=NOW)
    await conversations.set_session(db_session, **key, session_id="s")

    async def note(request: str, usd: str, *, revision: int, measured: bool, running: bool):
        await conversations.note_request_cost(
            db_session,
            tenant_id=account.tenant_id,
            session_id="s",
            turn_id="h1",
            request_id=request,
            cost=RequestCost(usd=Decimal(usd), estimated=not measured, revision=revision),
            measured=measured,
            running=running,
        )
        row = await conversations.get(db_session, **key)
        assert row is not None
        return row

    row = await note("r0", "0.002", revision=3, measured=True, running=True)
    assert "r0" not in row.turn_costs[-1].model_dump_json(), "a measured request is only its cost"
    row = await note("r1", "0.001", revision=1, measured=False, running=True)
    so_far = cost_since(row.turn_costs, NOW)
    assert (so_far.usd, so_far.estimated) == (Decimal("0.003"), True), "a running turn so far"
    await conversations.finish_turn(
        db_session, **key, turn_id="t1", error=None, cost_usd=Decimal(9), now=NOW
    )
    second = NOW + timedelta(minutes=1)
    await conversations.begin_turn(db_session, **key, turn_id="t2", message="m", now=second)
    latest = await conversations.finish_turn(
        db_session, **key, turn_id="t2", error=None, cost_usd=Decimal("0.5"), now=second
    )
    assert latest is not None and latest.cost_usd == cost_since(latest.turn_costs, second).usd
    earlier = cost_since(latest.turn_costs, NOW)
    assert (earlier.usd, earlier.estimated, earlier.turns) == (Decimal("0.503"), True, 2)
    row = await note("r1", "0.0015", revision=3, measured=True, running=False)
    assert cost_since(row.turn_costs, NOW).usd == Decimal("0.5035"), "a late measure moves it"
    assert row.cost_usd == cost_since(row.turn_costs, second).usd == Decimal("0.5")
    # A measured request is never noted again: its receipt keeps that it was counted.
    await note("r2", "0.001", revision=3, measured=False, running=False)
    row = await note("r2", "0.005", revision=2, measured=False, running=False)
    assert cost_since(row.turn_costs, NOW).usd == Decimal("0.5045"), "an older revision is stale"
    unknown = RequestCost(usd=None, estimated=False, revision=1)
    waiting = TurnCost(turn_id="t", started_at=NOW, pending={"r": unknown})
    assert cost_since([waiting], NOW).unknown, "nothing tells a request with no estimate"


async def test_the_stale_runner_lookup_reads_running_turns_by_index(
    db_session: AsyncSession,
) -> None:
    """`list_stale` runs every housekeeping pass: an index lookup, never a table scan."""
    from sqlalchemy import text

    await db_session.execute(text("SET LOCAL enable_seqscan = off"))
    plan = (
        await db_session.execute(
            text(
                "EXPLAIN SELECT id FROM agent_chat_conversation WHERE status = 'running'"
                " AND runner_seen_at < now() ORDER BY runner_seen_at LIMIT 100"
            )
        )
    ).scalars()
    assert "ix_agent_chat_conversation_running" in "\n".join(plan)
