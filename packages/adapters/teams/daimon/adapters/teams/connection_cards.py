"""Connection cards on Teams: the press, the admin's request cards, and the round that sends them.

The core holds every rule (`daimon.core.connections.connect` and `chat_cards`). Teams waits about
five seconds for the answer to a press and then calls it failed, while a server may take longer.
So a button that answers in place is kept (`connect.hold`), answered at once with a word, and
acted on after; the card then changes. A process that dies in between leaves the kept press, and
the round of `follower` answers it. Nothing runs twice: a card is spent once, in the transaction
that does what it says. A press that opens a dialog (a key, a sign-in) is answered there when
that takes no longer than `ANSWER_S`, else by a message only the presser sees; it changes
nothing until it is done, so its button works again after a crash. A key or a link is never
logged, echoed or put in an error, and a key is never kept for later.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final

import structlog
from daimon.adapters.teams.admin_caller import admin_caller
from daimon.adapters.teams.card import notice_card
from daimon.adapters.teams.card_actions import replace_card, toast
from daimon.adapters.teams.lifecycle import TEAMS_SEND_ERRORS, TeamsSender
from daimon.adapters.teams.output_delivery import Spawn
from daimon.adapters.teams.private_replies import targeted
from daimon.core.connections import chat_cards, connect
from daimon.core.connections.connect import Step
from daimon.core.connections.connect_card import Choice
from daimon.core.connections.model import Actor, Person, Refused
from daimon.core.mcp_oauth import INVITE_BUTTON_LABEL
from daimon.core.posted_controls import CardState, PostedCard
from daimon.core.posted_controls.teams_card import build_adaptive_card
from daimon.core.stores import connection_requests as queue
from daimon.core.stores.domain import CredentialRequestRow
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.teams_bot_framework import SERVICE_URL
from daimon.core.web_links import WebAt
from microsoft_teams.api import MessageActivityInput
from microsoft_teams.cards import AdaptiveCard, OpenUrlAction, TextBlock

if TYPE_CHECKING:
    from daimon.adapters.teams.card_actions import Actor as Clicker
    from daimon.adapters.teams.runtime import TeamsRuntime
    from microsoft_teams.api import (
        AdaptiveCardInvokeActivity,
        AdaptiveCardInvokeResponse,
        InvokeActivity,
    )

log = structlog.get_logger(__name__)

#: An admin's request card and a task owner's card: `cnr:<request>:<action>`.
REQUEST_CARD_PREFIX: Final = "cnr:"
#: How long a dialog's press may take before Teams is answered without its outcome.
ANSWER_S: Final = 3.0
WORKING: Final = "Working on it. The card changes when it is done."
BUSY: Final = "Your last press on this card is still being answered."
_UNAVAILABLE: Final = "Connections are not set up on this Daimon yet. Ask whoever runs this Daimon."
_LINK_FOR: Final = "Sign in to {server}. This link is yours alone and works for ten minutes."
_FAILED: Final = Step("refused", "Something went wrong. Nothing was saved. Try again.")

#: Draws a posted card again in a state: `(row, state, service_url)`.
Edit = Callable[[CredentialRequestRow, CardState, str | None], Awaitable[None]]


def link_card(row: CredentialRequestRow, link: str) -> AdaptiveCard:
    """The presser's own sign-in link, for a place only they see."""
    text = _LINK_FOR.format(server=row.target)
    return AdaptiveCard(
        body=[TextBlock(text=text, wrap=True)],
        actions=[OpenUrlAction(title=INVITE_BUTTON_LABEL, url=link)],
        fallback_text=text,
    )


class TeamsConnectionCards:
    """Passes each press to the core as the person who pressed, and shows what comes back. The
    caller checked who presses what, and where (`TeamsCredentialRequests`)."""

    def __init__(
        self, runtime: TeamsRuntime, *, sender: TeamsSender, spawn: Spawn, edit: Edit
    ) -> None:
        self._runtime = runtime
        self._sender = sender
        self._spawn = spawn
        self._edit = edit

    async def answer(
        self,
        activity: InvokeActivity,
        clicker: Clicker,
        row: CredentialRequestRow,
        choice: str | None,
        key: str | None = None,
    ) -> Step | None:
        """The outcome of a press that opened a dialog. None where it takes too long for Teams:
        the presser then gets it by a private message."""

        async def tell(step: Step) -> None:
            await self._tell(activity, row, step)

        async def draw(step: Step) -> None:
            await self._draw(step, activity.service_url)

        return await self._in_time(self._press(clicker, row, choice, key), late=tell, then=draw)

    async def answer_later(
        self,
        activity: InvokeActivity,
        clicker: Clicker,
        row: CredentialRequestRow,
        choice: Choice,
    ) -> str:
        """Keep a press that needs no dialog and act on it after this answer. The word for the
        presser now; the card says the rest."""
        if (deps := self._runtime.connections) is None:
            return _UNAVAILABLE
        if not await connect.hold(deps, row, choice):
            return BUSY

        async def run() -> None:
            step = await self._press(clicker, row, choice)
            await self._draw(step, activity.service_url)
            if step.text:
                await self._tell(activity, row, step)
            if step.row is None:  # the card is still open
                await connect.let_go(deps, row)

        self._spawn(run(), name="teams.connection.press")
        return WORKING

    async def resume(self) -> int:
        """Answer the presses that were kept by a process that died."""
        if (deps := self._runtime.connections) is None:
            return 0
        kept = await connect.held(deps, "teams")
        for row, choice in kept:
            user = row.requester_platform_user_id
            native = (await admin_caller(self._runtime, user_id=user)).is_server_admin
            step = await self._step(row.tenant_id, user, native, row, choice, None)
            log.info("teams.connection.press_resumed", outcome=step.kind)
            await self._draw(step, SERVICE_URL)
            if step.row is None:
                await connect.let_go(deps, row)
        return len(kept)

    async def press_request_card(
        self, activity: AdaptiveCardInvokeActivity, clicker: Clicker, custom_id: str
    ) -> AdaptiveCardInvokeResponse:
        """A press on an admin's request card or a task owner's card, answered on the card; a
        refusal is shown to the presser alone. Deciding may ask the agents' host, so a slow one
        changes the card after."""

        async def late(pressed: PostedCard | Refused) -> None:
            if isinstance(pressed, Refused):
                await self._say(activity, notice_card(pressed.text))
                return
            card = AdaptiveCard.model_validate(build_adaptive_card(pressed))
            await self._say(activity, MessageActivityInput(id=activity.reply_to_id).add_card(card))

        pressed = await self._in_time(self._decide(clicker, custom_id), late=late)
        if pressed is None:
            return toast(WORKING)
        if isinstance(pressed, Refused):
            return toast(pressed.text)
        return replace_card(AdaptiveCard.model_validate(build_adaptive_card(pressed)))

    async def _decide(self, clicker: Clicker, custom_id: str) -> PostedCard | Refused:
        try:
            parsed = chat_cards.parse_custom_id(custom_id)
            deps = self._runtime.connections
            if parsed is None or deps is None:
                return Refused(chat_cards.UNAVAILABLE)
            async with self._runtime.sessionmaker() as session:
                tenant_id = await queue.tenant_of(session, parsed[0])
            if tenant_id != clicker.tenant_id:
                return Refused(chat_cards.UNAVAILABLE)
            actor = await self._actor(clicker.tenant_id, clicker.user_id, clicker.is_platform_admin)
            return await chat_cards.press(deps.changes, self._runtime.settings, actor, custom_id)
        except Exception:
            # Boundary: a failed press must answer the presser, not leave the click hanging.
            log.exception("teams.connection.request_press_failed", custom_id=custom_id)
            return Refused(chat_cards.UNAVAILABLE)

    async def _press(
        self,
        clicker: Clicker,
        row: CredentialRequestRow,
        choice: str | None,
        key: str | None = None,
    ) -> Step:
        return await self._step(
            clicker.tenant_id, clicker.user_id, clicker.is_platform_admin, row, choice, key
        )

    async def _step(
        self,
        tenant_id: uuid.UUID,
        user_id: str,
        admin: bool,
        row: CredentialRequestRow,
        choice: str | None,
        key: str | None,
    ) -> Step:
        if (deps := self._runtime.connections) is None:
            return Step("refused", _UNAVAILABLE)
        try:
            actor = await self._actor(tenant_id, user_id, admin)
            return await connect.press(deps, actor, row.token, choice=choice, key=key)
        except Exception as err:
            # Boundary: class name only, as the exception may carry the submitted key.
            log.warning("teams.connection.press_failed", err_type=type(err).__name__)
            return _FAILED

    async def _actor(self, tenant_id: uuid.UUID, user_id: str, admin: bool) -> Actor:
        """Who presses, `admin` their standing on the admin team read now."""
        async with self._runtime.sessionmaker.begin() as session:
            principal = await get_or_create_platform_principal(
                session, tenant_id=tenant_id, platform="teams", external_id=user_id
            )
        teams = self._runtime.settings.teams
        workspace = None if teams is None else teams.tenant_id
        person = Person(tenant_id, principal.account_id, "teams", user_id, workspace)
        return Actor(person, admin and principal.foreign_home_id is None)

    async def _in_time[T](
        self,
        work: Coroutine[Any, Any, T],
        *,
        late: Callable[[T], Awaitable[None]],
        then: Callable[[T], Awaitable[None]] | None = None,
    ) -> T | None:
        """What `work` gives, or None past `ANSWER_S`: `late` gets it then. `then` runs last."""
        answer: asyncio.Future[T] = asyncio.get_running_loop().create_future()

        async def run() -> None:
            outcome = await work
            if answer.done():  # Teams was answered without it
                await late(outcome)
            else:
                answer.set_result(outcome)
            if then is not None:
                await then(outcome)

        self._spawn(run(), name="teams.connection.press")
        try:
            return await asyncio.wait_for(answer, ANSWER_S)
        except TimeoutError:
            return None

    async def _draw(self, step: Step, service_url: str | None) -> None:
        if step.row is not None:
            await self._edit(step.row, step.state, service_url)

    async def _tell(self, activity: InvokeActivity, row: CredentialRequestRow, step: Step) -> None:
        """The outcome, to the presser alone. What succeeded is on the card."""
        if step.link is not None:
            await self._say(activity, MessageActivityInput().add_card(link_card(row, step.link)))
        elif step.text:
            await self._say(activity, notice_card(step.text))

    async def _say(self, activity: InvokeActivity, message: MessageActivityInput) -> None:
        """Send `message` where the press was. In a channel or a group chat only the presser sees
        a new one."""
        if activity.conversation.conversation_type != "personal" and message.id is None:
            targeted(message, activity.from_)
        try:
            await self._sender.send(
                activity.conversation.id, message, service_url=activity.service_url
            )
        except TEAMS_SEND_ERRORS as err:
            # A sign-in link must not fall back to a message everyone reads.
            log.warning("teams.connection.tell_failed", err_type=type(err).__name__)


def follower(
    runtime: TeamsRuntime,
    *,
    send: chat_cards.CardSender,
    links: WebAt,
    workflow_round: Callable[[], Awaitable[int]],
    resume: Callable[[], Awaitable[int]],
) -> Callable[[], Awaitable[int]]:
    """One round of the workflow cards, one of the presses a dead process kept, then one of the
    connection requests."""

    async def once() -> int:
        moved = await workflow_round()
        if runtime.connections is None:
            return moved
        moved += await resume()
        return moved + await chat_cards.follow_connection_requests(
            runtime.connections.changes,
            runtime.settings,
            platform="teams",
            send=send,
            links=links,
            now=datetime.now(UTC),
        )

    return once


__all__ = [
    "ANSWER_S",
    "BUSY",
    "REQUEST_CARD_PREFIX",
    "WORKING",
    "TeamsConnectionCards",
    "follower",
    "link_card",
]
