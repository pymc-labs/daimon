"""Tests for `ThreadParticipant` -- the Discord shell around the thread-participation decision.

Real Postgres for the scope rows and the ledger; a fake `discord.Thread` for
chat history; the classifier call is replaced by a recording fake so each test
can say what it returns and assert whether it was consulted at all. A gate
that skips must never spend a classifier call.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord import thread_participation
from daimon.adapters.discord.thread_participation import ThreadParticipant
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import ThreadParticipationSettings
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.scope import ChannelScopeRef, DeploymentDefault
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import tenant_ledger, usage_events
from daimon.core.stores import thread_participation as store
from daimon.core.stores.answering import current_answer_name
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.thread_agent_bindings import create_binding
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.thread_classifier import ClassifierOutcome
from daimon.core.thread_participation import (
    ClassifierMessage,
    ClassifierVerdict,
)
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_channel_budget, make_tenant
from mux.contracts.completions import CompletionUsage
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

BOT_ID = 999
ALICE_ID = 111
THREAD_ID = 730000000000000001
PARENT_ID = 720000000000000001

ON_THREAD = ResolvedFeature("participation", "on", "thread")


def _msg(*, author_id: int, content: str, message_id: int) -> Any:
    author = SimpleNamespace(
        id=author_id, display_name=f"user-{author_id}", bot=author_id == BOT_ID
    )
    return SimpleNamespace(
        id=message_id,
        author=author,
        content=content,
        reactions=[],
        webhook_id=None,
        application_id=None,
    )


def _thread(history: list[Any]) -> Any:
    """A `discord.Thread` stand-in. `history()` yields newest first, like discord.py."""
    thread = MagicMock(spec=discord.Thread)
    thread.id = THREAD_ID
    thread.parent_id = PARENT_ID

    def _history(*, limit: int | None = None, after: Any | None = None) -> AsyncIterator[Any]:
        async def _gen() -> AsyncIterator[Any]:
            newest_first = sorted(history, key=lambda m: m.id, reverse=True)
            for m in newest_first[: limit or len(newest_first)]:
                yield m

        return _gen()

    thread.history = _history
    thread.fetch_message = AsyncMock(return_value=None)
    return thread


def _candidates(*contents: str) -> list[Any]:
    return [
        _msg(author_id=ALICE_ID, content=content, message_id=900 + i)
        for i, content in enumerate(contents)
    ]


class _FakeClassifier:
    def __init__(self, decision: str = "respond") -> None:
        self.decision = decision
        self.calls: list[dict[str, Any]] = []

    async def __call__(self, anthropic: Any, **kwargs: Any) -> ClassifierOutcome:
        self.calls.append(kwargs)
        return ClassifierOutcome(
            ClassifierVerdict(self.decision, "fake"),
            CompletionUsage(input_tokens=1200, output_tokens=20, cache_read_input_tokens=0),
        )


@pytest.fixture
def classifier(monkeypatch: pytest.MonkeyPatch) -> _FakeClassifier:
    fake = _FakeClassifier()
    monkeypatch.setattr(thread_participation, "classify", fake)
    return fake


def _responder(
    sessionmaker: async_sessionmaker[AsyncSession], **overrides: Any
) -> ThreadParticipant:
    return ThreadParticipant(
        settings=ThreadParticipationSettings(**overrides),
        sessionmaker=sessionmaker,
        anthropic=MagicMock(),
        bot_user_id=BOT_ID,
        bot_display_name="daimon",
        markup=Decimal("1.0"),
        deployment_default=DeploymentDefault(agent_name="daimon"),
    )


async def test_recent_window_marks_our_webhook_post_as_bot(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    responder = _responder(db_session_factory, mode="on")
    responder._application_id = 500  # pyright: ignore[reportPrivateUsage]
    message = _msg(author_id=300, content="agent answer", message_id=1)
    message.webhook_id = 300
    message.application_id = 500
    recent = await responder._recent_window(_thread([message]), exclude_ids=set())  # pyright: ignore[reportPrivateUsage]
    assert recent == [ClassifierMessage("user-300", "agent answer", is_bot=True)]


async def _funded_tenant(session: AsyncSession) -> Any:
    """A tenant with trial credit: the balance gate runs before the classifier."""
    tenant = await make_tenant(session)
    await tenant_ledger.insert_entry(
        session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    return tenant


async def _set(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    target: FeatureTarget,
    value: str,
    *,
    locked: bool = False,
) -> None:
    await set_feature_value(
        session,
        tenant_id=tenant_id,
        target=target,
        key="participation",
        value=value,
        locked=locked,
        set_by=None,
        surface="web",
    )


async def test_resolve_walks_the_cascade_from_real_rows(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await _funded_tenant(db_session)
    thread_row = FeatureTarget("thread", channel_id=str(PARENT_ID), thread_key=str(THREAD_ID))
    await _set(db_session, tenant.id, thread_row, "on")
    await db_session.commit()
    responder = _responder(db_session_factory, mode="off")
    thread = _thread([])

    assert await responder.resolve(tenant_id=tenant.id, thread=thread) == ON_THREAD, (
        "a thread turned on overrides an off deployment"
    )

    channel_row = FeatureTarget("channel", channel_id=str(PARENT_ID))
    await _set(db_session, tenant.id, channel_row, "off", locked=True)
    await db_session.commit()
    assert await responder.resolve(tenant_id=tenant.id, thread=thread) == ResolvedFeature(
        "participation", "off", "channel", locked=True
    ), "Off and locked at the channel is final for every thread under it"


async def test_rate_limited_thread_skips_without_a_classifier_call(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    classifier: _FakeClassifier,
) -> None:
    tenant = await _funded_tenant(db_session)
    for i in range(2):
        await store.record_auto_response(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id=str(THREAD_ID),
            message_id=str(100 + i),
            created_at=datetime.now(UTC) - timedelta(minutes=10 * (i + 1)),
        )
    await db_session.commit()
    burst = _candidates("and again?")

    assert (
        await _responder(db_session_factory, mode="on", max_per_hour=2).should_respond(
            _thread([]), burst, trigger=burst[-1], tenant_id=tenant.id, resolved=ON_THREAD
        )
        is False
    ), "a thread at its hourly cap stays silent"
    assert classifier.calls == [], "a pre-classifier skip must not spend a model call"

    assert (
        await _responder(db_session_factory, mode="on", max_per_hour=3).should_respond(
            _thread([]), burst, trigger=burst[-1], tenant_id=tenant.id, resolved=ON_THREAD
        )
        is True
    ), "rows older than the window aside, one slot left is enough"


async def test_two_agents_in_one_thread_share_the_hourly_automatic_reply_cap(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    classifier: _FakeClassifier,
) -> None:
    tenant = await _funded_tenant(db_session)
    staff_role, outside_role = "710000000000000001", "710000000000000002"
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=str(PARENT_ID)),
        tenant_id=tenant.id,
        agent_name="staff-agent",
        mode="agent",
    )
    await seed_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy.model_validate(
            from_yaml_spaces(
                {
                    "outside": {
                        "rooms": [str(PARENT_ID)],
                        "guest_roles": [outside_role],
                        "agent": "outside-agent",
                    }
                }
            )
        ).model_copy(update={"internal_role_ids": (staff_role,)}),
    )
    for key in ("spaces", "audience_hold"):
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key=key,
            value="on",
            locked=False,
            set_by=None,
            surface="web",
        )
    for user, role in (("staff", staff_role), ("outside", outside_role)):
        await upsert_member(
            db_session,
            tenant_id=tenant.id,
            platform_user_id=user,
            is_admin=False,
            role_ids=(role,),
            now=datetime.now(UTC),
        )
    await db_session.commit()
    answers = [
        await current_answer_name(
            db_session_factory,
            tenant_id=tenant.id,
            platform="discord",
            channel_id=str(PARENT_ID),
            thread_id=str(THREAD_ID),
            user_id=user,
            default=DeploymentDefault(),
        )
        for user in ("staff", "outside")
    ]
    assert answers == ["staff-agent", "outside-agent"]
    for i, agent in enumerate(answers):
        await store.record_auto_response(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id=str(THREAD_ID),
            message_id=f"{agent}-{i}",
            created_at=datetime.now(UTC),
        )
    await db_session.commit()
    burst = [_msg(author_id=ALICE_ID, content="one more?", message_id=1000)]
    assert not await _responder(db_session_factory, mode="on", max_per_hour=2).should_respond(
        _thread([]), burst, trigger=burst[-1], tenant_id=tenant.id, resolved=ON_THREAD
    )
    assert classifier.calls == [], "the shared thread cap skips before classification"


async def test_two_spaces_naming_two_agents_skip_without_a_classifier_call(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    classifier: _FakeClassifier,
) -> None:
    """Admission refuses this person as `several_agents`, so nothing pays to ask first."""
    tenant = await _funded_tenant(db_session)
    first, second = 710000000000000003, 710000000000000004
    await seed_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy.model_validate(
            from_yaml_spaces(
                {
                    "north": {"guest_roles": [str(first)], "agent": "north-agent"},
                    "south": {"guest_roles": [str(second)], "agent": "south-agent"},
                }
            )
        ).model_copy(update={"internal_role_ids": ("710000000000000001",)}),
    )
    for key in ("spaces", "audience_hold"):
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key=key,
            value="on",
            locked=False,
            set_by=None,
            surface="web",
        )
    await db_session.commit()

    async def judged(*role_ids: int) -> bool:
        author = MagicMock(spec=discord.Member, display_name="Alice", bot=False)
        author.id = ALICE_ID
        author.roles = [SimpleNamespace(id=role, is_default=lambda: False) for role in role_ids]
        burst = _candidates("and again?")
        burst[0].author = author
        return await _responder(db_session_factory, mode="on").should_respond(
            _thread([]), burst, trigger=burst[0], tenant_id=tenant.id, resolved=ON_THREAD
        )

    assert await judged(first, second) is False
    assert classifier.calls == []
    assert await judged(first) is True, "one Space's agent still gets the question"
    assert len(classifier.calls) == 1


async def test_a_burst_is_one_classifier_call_over_the_window_around_it(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    classifier: _FakeClassifier,
) -> None:
    tenant = await _funded_tenant(db_session)
    await db_session.commit()
    history = [
        _msg(author_id=ALICE_ID, content="fit this", message_id=1),
        _msg(author_id=BOT_ID, content="done, here is the fit", message_id=2),
    ]
    candidates = _candidates("so what does the posterior look like?", "and the prior?")
    thread = _thread([*history, *candidates])

    assert (
        await _responder(db_session_factory, mode="on").should_respond(
            thread, candidates, trigger=candidates[-1], tenant_id=tenant.id, resolved=ON_THREAD
        )
        is True
    ), "an on thread with a fresh burst reaches the classifier"
    (call,) = classifier.calls
    assert call["recent"] == [
        ClassifierMessage("user-111", "fit this", is_bot=False),
        ClassifierMessage("user-999", "done, here is the fit", is_bot=True),
    ], "window is oldest-first, bot messages flagged, the burst excluded"
    assert [c.content for c in call["candidates"]] == [
        "so what does the posterior look like?",
        "and the prior?",
    ], "the whole burst is judged in one call, in order"
    assert call["model"] == "claude-haiku-5-5", "the configured classifier model decides"


async def test_classifier_silence_is_final(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    classifier: _FakeClassifier,
) -> None:
    classifier.decision = "silence"
    tenant = await _funded_tenant(db_session)
    await db_session.commit()
    burst = _candidates("thanks!")

    assert (
        await _responder(db_session_factory, mode="on").should_respond(
            _thread([]), burst, trigger=burst[-1], tenant_id=tenant.id, resolved=ON_THREAD
        )
        is False
    ), "a silence verdict is the end of it"
    assert len(classifier.calls) == 1, "silence still costs exactly one classifier call"


async def test_a_mode_that_is_not_on_never_reaches_the_classifier(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    classifier: _FakeClassifier,
) -> None:
    tenant = await _funded_tenant(db_session)
    await db_session.commit()
    burst = _candidates("hello?")

    assert (
        await _responder(db_session_factory, mode="on").should_respond(
            _thread([]),
            burst,
            trigger=burst[-1],
            tenant_id=tenant.id,
            resolved=ResolvedFeature("participation", "off", "deployment"),
        )
        is False
    ), "only an `on` cascade may reply unprompted"
    assert classifier.calls == [], "a mode that is not on must not spend a model call"


async def test_record_writes_one_ledger_row(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await _funded_tenant(db_session)
    await db_session.commit()

    await _responder(db_session_factory).record(
        tenant_id=tenant.id, thread_id=THREAD_ID, message_id="777"
    )

    async with db_session_factory() as fresh:
        assert (
            await store.count_auto_responses_since(
                fresh,
                tenant_id=tenant.id,
                platform="discord",
                thread_id=str(THREAD_ID),
                since=datetime.now(UTC) - timedelta(minutes=1),
            )
            == 1
        ), "record appends exactly one ledger row for this thread"


async def test_a_depleted_tenant_never_pays_for_the_classifier(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    classifier: _FakeClassifier,
) -> None:
    tenant = await make_tenant(db_session)  # no credit at all
    await db_session.commit()
    candidates = _candidates("anyone?")

    assert (
        await _responder(db_session_factory, mode="on").should_respond(
            _thread(candidates),
            candidates,
            trigger=candidates[-1],
            tenant_id=tenant.id,
            resolved=ON_THREAD,
        )
        is False
    ), "a tenant the mention path would refuse is refused here too"
    assert classifier.calls == [], "the balance gate must run before the model call"


async def test_the_classifier_call_is_metered_to_the_caller(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    classifier: _FakeClassifier,
) -> None:
    tenant = await _funded_tenant(db_session)
    await db_session.commit()
    candidates = _candidates("what about the prior?")

    await _responder(db_session_factory, mode="on").should_respond(
        _thread(candidates),
        candidates,
        trigger=candidates[-1],
        tenant_id=tenant.id,
        resolved=ON_THREAD,
    )

    async with db_session_factory() as session:
        rows = await usage_events.list_for_tenant(session, tenant_id=tenant.id)
        ledger = await tenant_ledger.list_for_tenant(session, tenant_id=tenant.id)
    (row,) = rows
    assert row.model == "claude-haiku-5-5" and row.platform_user_id == str(ALICE_ID), (
        "one usage row, priced at the classifier model, attributed to the caller"
    )
    debits = [entry for entry in ledger if entry.reason == "classifier_debit"]
    assert len(debits) == 1 and debits[0].delta_usd < 0, (
        "the tenant, not the operator, carries the classifier's cost"
    )
    assert row.channel_id == debits[0].channel_id == str(PARENT_ID), (
        "the classifier's spend counts toward the thread's parent channel"
    )


async def test_a_channel_over_its_budget_never_pays_for_the_classifier(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    classifier: _FakeClassifier,
) -> None:
    tenant = await _funded_tenant(db_session)
    await make_channel_budget(
        db_session, tenant=tenant, channel_id=str(PARENT_ID), limit_usd=Decimal("0")
    )
    await db_session.commit()
    candidates = _candidates("anyone?")

    assert (
        await _responder(db_session_factory, mode="on").should_respond(
            _thread(candidates),
            candidates,
            trigger=candidates[-1],
            tenant_id=tenant.id,
            resolved=ON_THREAD,
        )
        is False
    ), "an exhausted channel budget skips an unprompted turn silently"
    assert classifier.calls == [], "the budget gate must run before the model call"


async def test_an_outside_room_pin_is_refused_before_the_classifier(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    classifier: _FakeClassifier,
) -> None:
    """An old thread handoff is ignored; a room pin outside isolation is refused."""
    tenant = await _funded_tenant(db_session)
    for channel, agent in ((str(PARENT_ID), "local"), ("4300", "shared")):
        await set_fields(
            db_session,
            scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=channel),
            tenant_id=tenant.id,
            agent_name=agent,
            mode="agent",
        )
    await seed_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            sealed_channel_ids=(str(PARENT_ID),),
            isolated_channel_ids=(str(PARENT_ID),),
            agent_channel_pins={"local": (str(PARENT_ID),)},
        ),
    )
    await db_session.commit()
    candidates = _candidates("anyone?")

    async def responds() -> bool:
        return await _responder(db_session_factory, mode="on").should_respond(
            _thread(candidates),
            candidates,
            trigger=candidates[-1],
            tenant_id=tenant.id,
            resolved=ON_THREAD,
        )

    assert await responds(), "the channel's own agent still participates"
    assert len(classifier.calls) == 1
    await create_binding(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id=str(PARENT_ID),
        thread_id=str(THREAD_ID),
        responder_ma_agent_id="agent_shared",
        responder_name="shared",
        kind="handoff",
    )
    await db_session.commit()
    assert await responds(), "the old handoff cannot change the room's answer"
    assert len(classifier.calls) == 2
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=str(PARENT_ID)),
        tenant_id=tenant.id,
        agent_name="shared",
        mode="agent",
    )
    await db_session.commit()
    assert not await responds(), "an outside room pin is refused before classification"
    assert len(classifier.calls) == 2, "the isolation gate must run before the model call"
