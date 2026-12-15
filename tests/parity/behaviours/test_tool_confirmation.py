"""Tool confirmation on the web app: only the requester answers a card, and the answer reaches
the waiting turn.

These cases run on the web app only; Discord, Slack and Teams have no `post_confirmation`
or `click_confirmation` yet.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from daimon.adapters.web.cards import CardChoice
from daimon.core._models import WebMessage
from daimon.core.confirmation import ConfirmationPrompt
from daimon.core.stores.domain import WebMessageBlocks
from daimon.testing.builders import provision_workspace
from daimon.testing.turn_router import build_turn_router
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..drivers.web import WebDriver

_REQUESTER = str(uuid.UUID(int=0x42))
_STRANGER = str(uuid.UUID(int=0x99))


async def _posted(driver: WebDriver, sessionmaker: async_sessionmaker[AsyncSession]) -> str:
    """A card asking the requester to approve a post; its handle."""
    workspace = await provision_workspace(
        sessionmaker, f"w-{uuid.uuid4().hex[:8]}", signup_credit=Decimal("100")
    )
    prompt = ConfirmationPrompt(
        title="Post to #general?",
        requester_platform_user_id=_REQUESTER,
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    return await driver.post_confirmation(
        prompt,
        sessionmaker=sessionmaker,
        router=build_turn_router(str(workspace.tenant_id)),
        tenant_id=workspace.tenant_id,
        requester_id=_REQUESTER,
    )


async def _stored_state(sessionmaker: async_sessionmaker[AsyncSession], handle: str) -> str:
    """The card's state as the database keeps it, read apart from the app."""
    async with sessionmaker() as db:
        [blocks] = (
            await db.scalars(
                select(WebMessage.blocks).where(WebMessage.blocks["card"]["id"].astext == handle)
            )
        ).all()
    card = WebMessageBlocks.model_validate(blocks).card
    assert card is not None and card.kind == "approval"
    return card.state


@pytest.fixture
def sessionmaker(db_committing_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(db_committing_engine, expire_on_commit=False)


@pytest.mark.parametrize(("button", "answer"), [("approve", "approved"), ("deny", "denied")])
async def test_the_requesters_answer_reaches_the_turn_and_settles_the_card(
    web_driver: WebDriver,
    sessionmaker: async_sessionmaker[AsyncSession],
    button: CardChoice,
    answer: str,
) -> None:
    handle = await _posted(web_driver, sessionmaker)
    [card] = web_driver.captured_messages()

    pressed = await web_driver.click_confirmation(handle, user_id=_REQUESTER, button=button)

    assert (card.native_flags["card_state"], card.native_flags["always_allowed"]) == (
        "pending",
        False,
    ), "the card waits, with no rule to always allow"
    assert (pressed.status, pressed.private_text, pressed.error) == (200, None, None), pressed
    assert pressed.card_after is not None, "the press settles the card"
    assert pressed.card_after.edit_of is not None, "the posted card is edited in place"
    assert pressed.card_after.native_flags["card_state"] == answer
    assert await _stored_state(sessionmaker, handle) == answer
    reply = web_driver.captured_messages()[-1]
    assert reply.edit_of is None and reply.text == answer, "the turn carries on with the answer"


async def test_always_is_refused_where_the_card_offers_no_rule(
    web_driver: WebDriver, sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    handle = await _posted(web_driver, sessionmaker)

    pressed = await web_driver.click_confirmation(handle, user_id=_REQUESTER, button="always")

    assert (pressed.status, pressed.card_after) == (409, None), pressed
    assert await _stored_state(sessionmaker, handle) == "pending"


async def test_a_stranger_is_refused_and_the_card_waits(
    web_driver: WebDriver, sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    handle = await _posted(web_driver, sessionmaker)

    pressed = await web_driver.click_confirmation(handle, user_id=_STRANGER, button="approve")

    assert (pressed.status, pressed.card_after) == (404, None), "the chat is not theirs"
    assert pressed.private_text, "only the stranger is told"
    assert await _stored_state(sessionmaker, handle) == "pending"


async def test_a_card_whose_turn_has_ended_answers_nothing(
    web_driver: WebDriver, sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    """The web chat answers a card only while its turn waits on it; later, it refuses."""
    handle = await _posted(web_driver, sessionmaker)
    await web_driver.click_confirmation(handle, user_id=_REQUESTER, button="deny")
    settled = web_driver.captured_messages()

    again = await web_driver.click_confirmation(handle, user_id=_REQUESTER, button="approve")

    assert (again.status, again.card_after) == (409, None), again
    assert again.private_text, "the requester is told it is no longer open"
    assert await _stored_state(sessionmaker, handle) == "denied"
    assert web_driver.captured_messages() == settled, "and nothing else is posted"


async def test_a_press_after_the_sign_in_has_ended_answers_nothing(
    web_driver: WebDriver, sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    """The web app's clock, not the press, decides that a sign-in has ended."""
    handle = await _posted(web_driver, sessionmaker)
    web_driver.set_now(datetime.now(UTC) + timedelta(days=3650))

    pressed = await web_driver.click_confirmation(handle, user_id=_REQUESTER, button="approve")

    assert (pressed.status, pressed.private_text) == (401, "Sign in to continue."), pressed
    assert await _stored_state(sessionmaker, handle) == "pending", "the card still waits"
