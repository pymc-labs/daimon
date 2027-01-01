"""A form submitted in a channel or group chat is stored with its submit, or not submitted."""

from __future__ import annotations

import asyncio
import contextlib
import time
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.teams import admissions, wizard
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.wizard import VERB, TeamsWizards
from daimon.core.stores.wizard_session import create_wizard_session, get_wizard_session
from daimon.core.turn.notices import FORM_FAILED_NOTICE
from daimon.core.wizard.spec import Option, Step, StepKind, WizardSpec
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.hang_limit import hang_limit
from microsoft_teams.api import AdaptiveCardInvokeActivity
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from .conftest import (
    AAD_OBJECT_ID,
    CONVERSATION_ID,
    GROUP_CHAT_ID,
    SERVICE_URL,
    THREAD_ID,
    FakeSender,
    make_invoke,
)
from .message_rows import (
    TENANT,
    Row,
    Sessions,
    Turns,
    app,
    end,
    idle,
    rounds,
    rows,
    settle,
    texts,
)
from .message_rows import scripted as scripted
from .message_rows import sessions as sessions

SHORT_ID = "abcd1234"
SPEC = WizardSpec(
    prompt="Order form",
    steps=[
        Step(
            key="color",
            question="Pick a color",
            kind=StepKind.CHOICE,
            options=[Option(label="Red", value="red")],
        )
    ],
)
WAITING = Row(None, False, True)
CARD = Row("card", False, False)
LOST = OperationalError("COMMIT", {}, Exception("connection lost"))
PLACES = {"channel": THREAD_ID, "groupChat": GROUP_CHAT_ID, "personal": CONVERSATION_ID}


async def _submit(teams: TeamsApp, place: str = "channel", *, start_turn: Any = None) -> str:
    """Answer the form and press Submit; what Teams gets back, as JSON."""
    chat = PLACES[place]
    now = datetime.now(UTC)
    async with teams.runtime.sessionmaker.begin() as session:
        if await get_wizard_session(session, short_id=SHORT_ID) is None:
            await create_wizard_session(
                session,
                short_id=SHORT_ID,
                tenant_id=TENANT,
                account_id=None,
                requester_platform_user_id=AAD_OBJECT_ID,
                channel_id=chat,
                message_id="m-7",
                spec=SPEC.model_dump(mode="json"),
                answers={"color": ["red"]},
                current_step=len(SPEC.steps),
                status="open",
                expires_at=now + timedelta(hours=1),
                now=now,
            )
    kind: Any = place
    action = {
        "type": "Action.Execute",
        "verb": VERB,
        "data": {"action": VERB, "op": "submit", "wz": SHORT_ID},
    }
    activity = make_invoke(
        "adaptiveCard/action", {"action": action, "trigger": "manual"}, chat=chat, kind=kind
    )
    ctx: Any = SimpleNamespace(
        activity=AdaptiveCardInvokeActivity.model_validate(activity),
        conversation_ref=SimpleNamespace(service_url=SERVICE_URL),
    )
    wizards = TeamsWizards(
        teams.runtime,
        start_turn=start_turn or (lambda _: None),
        draining=lambda: teams.draining,
        rows=teams.form_rows,
    )
    response = await wizards.on_action(ctx)
    return response.model_dump_json(by_alias=True)


async def _status(sessions: Sessions) -> str:
    async with sessions() as session:
        found = await get_wizard_session(session, short_id=SHORT_ID)
    assert found is not None
    return str(found.status)


@pytest.mark.parametrize("place", ["channel", "groupChat"])
async def test_a_form_is_stored_with_its_submit(
    sessions: Sessions, scripted: Turns, place: str
) -> None:
    teams = app(sessions)
    await _submit(teams, place)
    async with sessions() as session:
        kind = await session.scalar(text("SELECT kind FROM teams_message_admissions"))
    assert kind == "channel" and await _status(sessions) == "submitted"
    await settle(teams)
    assert len(scripted.seen) == 1 and "red" in scripted.seen[0]
    assert list((await rows(sessions)).values()) == [CARD]
    idle(teams)


async def test_a_stale_submit_stores_nothing(sessions: Sessions, scripted: Turns) -> None:
    teams = app(sessions)
    with patch("daimon.adapters.teams.wizard.try_claim_submit", AsyncMock(return_value=None)):
        assert "just changed" in await _submit(teams)
    assert await rows(sessions) == {} and await _status(sessions) == "open"
    idle(teams)


async def test_a_form_this_process_may_not_store_stays_open(
    sessions: Sessions, scripted: Turns
) -> None:
    teams = app(sessions)
    teams.runtime.heartbeat.lost.set()
    assert "restarting" in await _submit(teams)
    assert await rows(sessions) == {} and await _status(sessions) == "open"
    idle(teams)


@pytest.mark.parametrize("when", ["before the claim", "during the claim"])
async def test_a_form_given_up_while_it_is_stored_can_be_submitted_again(
    sessions: Sessions, scripted: Turns, when: str
) -> None:
    """A stop gave the handlers up meanwhile: its submit and its row go back together."""
    teams = app(sessions)
    claim: tuple[Any, str] = (admissions, "claim_teams_message")
    place = (wizard, "try_claim_submit") if when == "before the claim" else claim
    write, claims = getattr(*place), patch.object(*claim, wraps=getattr(*claim))

    async def given_up(*args: Any, **given: Any) -> Any:
        written = await write(*args, **given)
        teams._messages.revoke_handlers()
        return written

    with claims as claimed, patch.object(*place, given_up):
        assert "restarting" in await _submit(teams)
    if when == "before the claim":
        claimed.assert_not_called()
    assert await rows(sessions) == {} and await _status(sessions) == "open"
    assert scripted.seen == []
    idle(teams)


@pytest.mark.parametrize("left", ["mine", "other", "none", "unread"])
async def test_lost_submit_reply(sessions: Sessions, scripted: Turns, left: str) -> None:
    """Whoever has the row runs it, once; with no row the form can be submitted again."""
    teams, real = app(sessions), TeamsApp.admit_form
    decided: list[int] = []

    async def admit(self: TeamsApp, session: Any, inbound: Any) -> Any:
        await real(self, session, inbound)
        if left == "none":
            await session.rollback()
        else:
            await session.commit()
        decided.append(1)
        raise LOST

    standing = (
        patch.object(
            TeamsApp,
            "form_standing",
            AsyncMock(
                side_effect=LOST if left == "unread" else None,
                return_value=None if left == "unread" else left,
            ),
        )
        if left in ("other", "unread")
        else contextlib.nullcontext()
    )
    with patch.object(TeamsApp, "admit_form", admit), standing:
        answer = await _submit(teams)
    assert decided == [1] and scripted.seen == []
    assert await _status(sessions) == ("open" if left == "none" else "submitted")
    assert ("Something went wrong" in answer or "try again" in answer.lower()) == (
        left in ("none", "unread")
    )
    await rounds(teams, 2)
    assert len(scripted.seen) == (0 if left == "none" else 1)
    idle(teams)


@pytest.mark.parametrize("how", ["spawn", "cancel"])
async def test_a_submit_that_breaks_off_leaves_no_token(
    sessions: Sessions, scripted: Turns, how: str
) -> None:
    teams, entered = app(sessions), asyncio.Event()

    async def hangs(*_: Any) -> Any:
        entered.set()
        await asyncio.Event().wait()

    if how == "spawn":

        def fails(_: TeamsApp, coro: Any, *, name: str) -> Any:
            coro.close()
            raise RuntimeError(name)

        with patch.object(TeamsApp, "spawn", fails), pytest.raises(RuntimeError):
            await _submit(teams)
        assert list((await rows(sessions)).values()) == [WAITING]
    else:
        with patch.object(TeamsApp, "admit_form", hangs):
            task = asyncio.ensure_future(_submit(teams))
            async with hang_limit("the submit"):
                await entered.wait()
            task.cancel()
            await asyncio.wait({task})
        assert await rows(sessions) == {} and await _status(sessions) == "open"
    idle(teams)


@pytest.mark.parametrize("writes", [True, False])
async def test_a_submitted_form_at_a_stop_is_the_next_processs(
    sessions: Sessions, scripted: Turns, writes: bool
) -> None:
    """The next one has the setting on and answers it, or off and says the form was lost."""
    teams, start = app(sessions), TeamsApp.start_form_turn

    def stopped(self: TeamsApp, *args: Any) -> None:
        self.begin_stop(time.monotonic())
        start(self, *args)

    with patch.object(TeamsApp, "start_form_turn", stopped):
        await _submit(teams)
    assert list((await rows(sessions)).values()) == [WAITING] and scripted.seen == []
    idle(teams)
    await end(teams)
    sender = FakeSender()
    await rounds(app(sessions, sender, writes=writes), 2)
    assert len(scripted.seen) == (1 if writes else 0)
    assert texts(sender).count(FORM_FAILED_NOTICE) == (0 if writes else 1)


@pytest.mark.parametrize(("place", "writes"), [("personal", True), ("channel", False)])
async def test_a_form_without_a_row_runs_as_before(
    sessions: Sessions, place: str, writes: bool
) -> None:
    teams, started = app(sessions, writes=writes), list[Any]()
    await _submit(teams, place, start_turn=started.append)
    assert len(started) == 1 and await rows(sessions) == {}
    assert await _status(sessions) == "submitted"
