"""Host call cards on the web app: the requester closes the card and it shows what happened;
nobody else can.

These cases run on the web app only; Discord, Slack and Teams have no `post_host_call_card`
or `press_card` yet.
"""

from __future__ import annotations

import uuid
from decimal import Decimal

import pytest
from daimon.core.host_calls import APPROVED_TEXT, DENIED_TEXT
from daimon.testing.builders import provision_workspace
from daimon.testing.turn_router import build_turn_router
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from ..drivers.web import HostCallAction, WebDriver

_REQUESTER = str(uuid.UUID(int=0x42))
_STRANGER = str(uuid.UUID(int=0x99))


async def _posted(driver: WebDriver, engine: AsyncEngine) -> str:
    """A host call card waiting on the requester; its id."""
    sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
    workspace = await provision_workspace(
        sessionmaker, f"w-{uuid.uuid4().hex[:8]}", signup_credit=Decimal("100")
    )
    return await driver.post_host_call_card(
        sessionmaker=sessionmaker,
        router=build_turn_router(str(workspace.tenant_id)),
        tenant_id=workspace.tenant_id,
        requester_id=_REQUESTER,
    )


@pytest.mark.parametrize(
    ("action", "state", "outcome"),
    [("approve", "approved", APPROVED_TEXT), ("deny", "denied", DENIED_TEXT)],
)
async def test_the_requester_closes_the_card_and_it_shows_the_outcome(
    web_driver: WebDriver,
    db_committing_engine: AsyncEngine,
    action: HostCallAction,
    state: str,
    outcome: str,
) -> None:
    card_id = await _posted(web_driver, db_committing_engine)
    [posted] = web_driver.captured_messages()

    pressed = await web_driver.press_card(card_id, user_id=_REQUESTER, action=action)

    assert posted.native_flags["card_state"] == "pending", "the card waits on its requester"
    assert (pressed.status, pressed.private_text, pressed.error) == (200, None, None), pressed
    after = pressed.card_after
    assert after is not None and after.edit_of is not None, "the posted card is edited"
    assert after.native_flags["card_state"] == state
    assert after.text.endswith(outcome), "the card says what happened"


@pytest.mark.parametrize(
    ("first", "state"),
    [
        pytest.param(
            "approve",
            "approved",
            marks=pytest.mark.xfail(
                raises=AssertionError,
                strict=True,
                reason=(
                    "a second press of an approved card shows it denied: `press_host_call` "
                    "answers an answered card without `approved`, and the web route settles "
                    "it as denied"
                ),
            ),
        ),
        ("deny", "denied"),
    ],
)
async def test_a_second_press_leaves_the_answer_as_it_was(
    web_driver: WebDriver,
    db_committing_engine: AsyncEngine,
    first: HostCallAction,
    state: str,
) -> None:
    card_id = await _posted(web_driver, db_committing_engine)
    await web_driver.press_card(card_id, user_id=_REQUESTER, action=first)

    again = await web_driver.press_card(card_id, user_id=_REQUESTER, action="approve")

    shown = again.card_after or web_driver.captured_messages()[-1]
    assert shown.native_flags["card_state"] == state, again


async def test_someone_elses_press_answers_only_them_and_leaves_the_card(
    web_driver: WebDriver, db_committing_engine: AsyncEngine
) -> None:
    card_id = await _posted(web_driver, db_committing_engine)

    pressed = await web_driver.press_card(card_id, user_id=_STRANGER, action="approve")

    assert (pressed.status, pressed.card_after) == (404, None), "the chat is not theirs"
    assert pressed.private_text, "only the presser is told"
    assert [m.native_flags["card_state"] for m in web_driver.captured_messages()] == ["pending"]
