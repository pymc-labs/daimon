"""Presses on Daimon's own cards in Teams: the press carries who, where and which card.

The last test presses a stored owner card through the core, on real Postgres."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.teams import own_cards as module
from daimon.adapters.teams.card_actions import Actor
from daimon.core import host_calls
from daimon.core.continuity.wakes import WakeBell
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.described.presentation import NOTEBOOK_AFTER
from daimon.core.described.table import TABLE
from daimon.core.host_calls import APPROVED_TEXT, WAITING_TEXT, CallPress, card_custom_id
from daimon.core.stores import host_call_cards
from microsoft_teams.api import (
    AdaptiveCardActionCardResponse,
    AdaptiveCardActionMessageResponse,
    InvokeActivity,
)
from pydantic import TypeAdapter
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import (
    AAD_OBJECT_ID,
    CONVERSATION_ID,
    ENTRA_TENANT_ID,
    OTHER_AAD_OBJECT_ID,
    build_teams_runtime,
    make_invoke,
)

_TENANT = uuid.uuid4()
_ACTOR = Actor(user_id="user-1", tenant_id=_TENANT, is_admin=False, conversation_id="19:c")


def _ctx(custom_id: str, reply_to_id: str | None = "activity-1") -> SimpleNamespace:
    data = {"action": module.VERB, "custom_id": custom_id}
    activity = SimpleNamespace(
        value=SimpleNamespace(action=SimpleNamespace(data=data)), reply_to_id=reply_to_id
    )
    return SimpleNamespace(activity=activity)


@pytest.fixture
def cards(monkeypatch: pytest.MonkeyPatch) -> module.TeamsOwnCards:
    monkeypatch.setattr(module, "card_actor", AsyncMock(return_value=_ACTOR))
    runtime = SimpleNamespace(sessionmaker=None, settings=object(), wake_bell=WakeBell())
    return module.TeamsOwnCards(runtime, sender=AsyncMock(), spawn=AsyncMock())  # pyright: ignore[reportArgumentType]


async def test_a_closing_press_names_the_clicker_message_and_tenant_and_replaces_the_card(
    monkeypatch: pytest.MonkeyPatch, cards: module.TeamsOwnCards
) -> None:
    """Core checks requester, message and tenant, so the handler passes exactly those."""
    pressed = AsyncMock(return_value=CallPress(APPROVED_TEXT, closed=True, approved=True))
    monkeypatch.setattr(host_calls, "press_host_call", pressed)
    card_id = uuid.uuid4()

    got = await cards.on_action(_ctx(card_custom_id(card_id, "approve")))  # pyright: ignore[reportArgumentType]

    assert pressed.await_args is not None, "the press reached the core"
    kwargs = pressed.await_args.kwargs
    assert (kwargs["clicker"], kwargs["message_id"], kwargs["card_id"], kwargs["tenant_id"]) == (
        "user-1",
        "activity-1",
        card_id,
        _TENANT,
    ), "the press names the verified clicker, the card's activity, the card and the tenant"
    runtime = cards._runtime  # pyright: ignore[reportPrivateUsage]
    assert (kwargs["settings"], kwargs["platform"]) == (runtime.settings, "teams"), (
        "the off switch is read from this process's settings, for Teams"
    )
    assert kwargs["bell"] is runtime.wake_bell, "the press rings this process's wake poller"
    assert isinstance(got, AdaptiveCardActionCardResponse), "the card shows the outcome"
    assert APPROVED_TEXT in got.model_dump_json(), "with the outcome's words"


@pytest.mark.parametrize(
    ("press", "said"),
    [(None, module.NOT_YOURS), (CallPress(WAITING_TEXT, closed=False), WAITING_TEXT)],
)
async def test_a_press_that_closes_nothing_only_toasts(
    monkeypatch: pytest.MonkeyPatch,
    cards: module.TeamsOwnCards,
    press: CallPress | None,
    said: str,
) -> None:
    """Someone else's press, or one the core refused, leaves the card as it is."""
    monkeypatch.setattr(host_calls, "press_host_call", AsyncMock(return_value=press))

    got = await cards.on_action(_ctx(card_custom_id(uuid.uuid4(), "deny")))  # pyright: ignore[reportArgumentType]

    assert isinstance(got, AdaptiveCardActionMessageResponse), "a toast, not a new card"
    assert got.value == said, "the presser hears why"


async def test_an_unverified_clicker_or_message_never_reaches_the_core(
    monkeypatch: pytest.MonkeyPatch, cards: module.TeamsOwnCards
) -> None:
    """No verified clicker, or no card message, refuses before any press."""
    pressed = AsyncMock()
    monkeypatch.setattr(host_calls, "press_host_call", pressed)

    got = await cards.on_action(_ctx(card_custom_id(uuid.uuid4(), "approve"), reply_to_id=None))  # pyright: ignore[reportArgumentType]

    assert isinstance(got, AdaptiveCardActionMessageResponse), "refused with a toast"
    assert pressed.await_count == 0, "the core was never asked"


_WAKES = "select reason, requested_work from task_continuations"


async def _owner_card(sessions: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    """A notebook's card on the owner's rule, posted as the card message `m-7` for the
    clicker `make_invoke` names, in the provisioned Teams tenant."""
    provisioned = await provision_tenant(sessions, platform="teams", workspace_id=ENTRA_TENANT_ID)
    now = datetime.now(UTC)
    async with sessions.begin() as session:
        created = await host_call_cards.create_card(
            session, tenant_id=provisioned.tenant_id, origin_id=uuid.uuid4(),
            requester_account_id=provisioned.account_id, requester_platform_user_id=AAD_OBJECT_ID,
            platform="teams", channel_id=CONVERSATION_ID, thread_id=CONVERSATION_ID,
            executing_agent_id=uuid.uuid4(), executing_ma_agent_id="agent",
            agent_name="Researcher", tool_name="publish", args_digest="d", reference={
                "args": {"what": "notebook", "slug": "q3-forecast"}, "digest": 2,
                "part": "notebook", "revision": TABLE["publish"].revision, "rule": "owner",
                "off_switch": None,
            }, expires_at=now + timedelta(minutes=10),
        )  # fmt: skip
        assert created is not None
        await host_call_cards.mark_posted(session, card_id=created.row.id, message_id="m-7")
    return created.row.id


def _press(card_id: uuid.UUID, user: str) -> SimpleNamespace:
    """A real Teams invoke pressing the card's Approve, from `user`."""
    data = {"action": module.VERB, "custom_id": card_custom_id(card_id, "approve")}
    action = {"type": "Action.Execute", "verb": module.VERB, "data": data}
    payload = make_invoke("adaptiveCard/action", {"action": action, "trigger": "manual"}, user=user)
    return SimpleNamespace(
        activity=TypeAdapter[InvokeActivity](InvokeActivity).validate_python(payload)
    )


async def _rang(bell: WakeBell) -> bool:
    """Whether `bell` was rung, read without waiting: a ring returns at once."""
    try:
        async with asyncio.timeout(0):
            await bell.wait(60)
    except TimeoutError:
        return False
    return True


async def test_an_owner_cards_press_approves_refuses_a_wrong_person_and_rings_the_bell(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A notebook's card on the owner's rule, pressed through the real clicker check and the
    core: someone else's press is a toast and wakes nothing; the asker's replaces the card,
    queues the wake with the card's own words and rings this process's bell."""
    card_id = await _owner_card(db_session_factory)
    runtime = build_teams_runtime(db_session_factory)
    cards = module.TeamsOwnCards(runtime, sender=AsyncMock(), spawn=AsyncMock())

    wrong = await cards.on_action(_press(card_id, OTHER_AAD_OBJECT_ID))  # pyright: ignore[reportArgumentType]

    assert isinstance(wrong, AdaptiveCardActionMessageResponse) and wrong.value == module.NOT_YOURS
    assert not await _rang(runtime.wake_bell)

    got = await cards.on_action(_press(card_id, AAD_OBJECT_ID))  # pyright: ignore[reportArgumentType]

    assert isinstance(got, AdaptiveCardActionCardResponse), "the card shows the outcome"
    assert APPROVED_TEXT in got.model_dump_json()
    assert await _rang(runtime.wake_bell), "the press rings this process's wake poller"
    async with db_session_factory() as session:
        queued = (await session.execute(text(_WAKES))).all()
    assert [tuple(row) for row in queued] == [("confirmed_call", NOTEBOOK_AFTER)]
