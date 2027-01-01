"""The card of the person who asked for GitHub access, after an admin decided.

Each decision is saved first and then written on that card. Writes of several people can arrive
in any order, so the card has to say how the request stands, and not what the writer last knew.
"""

from __future__ import annotations

import asyncio
import itertools
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, cast
from unittest.mock import MagicMock

import discord
import pytest
from daimon.adapters.discord.agent_setup.github_requests import update_requester_card
from daimon.adapters.slack.agent_setup import github_requests as slack_cards
from daimon.core.discord_card import component_text
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    cancel_request,
    lock_delivery_slot,
    ready_and_continue,
)
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.github_request_actions import (
    decline_admin_request,
    finish_confirmed_requests,
)
from daimon.testing.db import DatabasePreflight, build_test_engine
from daimon.testing.factories import make_tenant_github_repo
from daimon.testing.hang_limit import hang_limit
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.pool import AsyncAdaptedQueuePool
from structlog.testing import capture_logs

from .test_card_gates import ADMIN, MAYA, World
from .test_card_gates import world as world
from .test_github_review_offer import CARD, SAM, Button, Screen, both, press, review
from .test_github_review_offer import _buttons as buttons_of
from .test_github_review_offer import _cancel as cancel_button
from .test_github_review_offer import _saved as saved_request
from .test_github_review_offer import _second_admin as second_admin
from .test_github_review_offer import _slack_screen as slack_screen

discord_only = pytest.mark.parametrize("world", ["discord"], indirect=True)
WAITING = "Waiting for GitHub confirmation."
DECLINED = "An admin declined GitHub access for this request."
CANCELLED = "Request cancelled."
READY = "\u2713 Added. Researcher is continuing."
MISSING = MagicMock(status=404, reason="Not Found")
DENIED = MagicMock(status=403, reason="Forbidden")


def _cards(w: World, who: str = MAYA) -> list[Screen]:
    """What the asker's card said, in order, with its buttons. Slack can only post it anew."""
    if w.platform == "slack":
        return [
            Screen(_slack_words(post), buttons_of(post))
            for post in w.sent
            if post.get("user") == who
        ]
    shown = [json.loads(card)["components"] for card in w.shown]
    return [
        Screen(
            "\n".join(component_text(parts)).removeprefix("### ").splitlines(), buttons_of(parts)
        )
        for parts in shown
    ]


def _slack_words(post: dict[str, Any]) -> list[str]:
    blocks = post["attachments"][0]["blocks"] if "attachments" in post else post["blocks"]
    return [block["text"]["text"].strip("*") for block in blocks if block["type"] == "section"]


@both
@pytest.mark.parametrize("order", ["decline first", "waiting first"])
async def test_the_card_ends_on_declined_whichever_admins_write_comes_last(
    world: World, order: str
) -> None:
    """Ada connects, and Sam declines while she waits for her link. Both are saved by then."""
    request = await saved_request(world, repo="acme/new")
    await second_admin(world)
    adas, sams = await review(world, request), await review(world, request, by=SAM)
    declines: list[asyncio.Task[Screen]] = []
    sam_is_told = asyncio.Event()

    async def sam_declines(**_: object) -> None:
        declines.append(
            asyncio.create_task(
                press(world, request, sams.button("Decline"), by=SAM, while_answered=told)
            )
        )
        if order == "decline first":
            await declines[0]
        else:
            await sam_is_told.wait()

    async def told(**_: object) -> None:
        if order == "waiting first":
            sam_is_told.set()
            await ada

    ada = asyncio.create_task(
        press(world, request, adas.button("Connect and add"), while_sent=sam_declines)
    )
    async with hang_limit("both admins"):
        await ada
        assert await declines[0] == Screen(["Declined."])
    declined = Screen([DECLINED], [cancel_button(world, request)])
    assert _cards(world) == [declined, declined]
    assert await world.status(request) == "declined"


@both
async def test_a_waiting_that_lands_after_declined_is_corrected_by_its_own_writer(
    world: World,
) -> None:
    """Ada's card says it waits, and is on its way to the platform when Sam declines."""
    request = await saved_request(world, repo="acme/new")
    await second_admin(world)
    adas, sams = await review(world, request), await review(world, request, by=SAM)
    declines: list[asyncio.Task[Screen]] = []
    sam_is_told = asyncio.Event()
    posts = 0

    async def told(**_: object) -> None:
        sam_is_told.set()

    async def on_its_way(_card: str) -> None:
        nonlocal posts
        if not declines:
            declines.append(
                asyncio.create_task(
                    press(world, request, sams.button("Decline"), by=SAM, while_answered=told)
                )
            )
            # Slack gets one post of a card at a time, so Sam's waits for Ada's there.
            await (declines[0] if world.platform == "discord" else sam_is_told.wait())
        if world.platform == "slack":
            posts += 1
            world.bad = {"ok": True, "message_ts": f"9.{posts}"}

    world.while_written = on_its_way
    async with hang_limit("both admins"):
        await press(world, request, adas.button("Connect and add"))
        assert await declines[0] == Screen(["Declined."])
    cancel = [cancel_button(world, request)]
    waiting, declined = Screen([WAITING], cancel), Screen([DECLINED], cancel)
    assert _cards(world) == (
        [declined, waiting, declined]
        if world.platform == "discord"
        else [waiting, declined, declined]
    )
    assert await world.status(request) == "declined"
    if world.platform == "slack":
        async with world.sessions() as session:
            bound = await session.scalar(
                text("SELECT message_id FROM github_access_request_deliveries")
            )
        assert bound == "9.3", "the Cancel button of the last card works"


@both
@pytest.mark.parametrize("moment", ["before the card", "while it is written"])
@pytest.mark.parametrize(("meanwhile", "said"), [("cancel", CANCELLED), ("confirm", READY)])
async def test_the_card_ends_on_what_happened_meanwhile(
    world: World, meanwhile: str, said: str, moment: str
) -> None:
    """Maya cancels, or GitHub confirms and the request is finished."""
    request = await saved_request(world, repo="acme/new")
    adas = await review(world, request)

    async def happens(*_: object, **__: object) -> None:
        world.while_written = None
        if meanwhile == "cancel":
            async with world.sessions.begin() as session:
                assert await cancel_request(
                    session, tenant_id=world.tenant_id, request_id=request.id,
                    account_id=world.accounts[MAYA],
                )  # fmt: skip
            return
        async with world.sessions.begin() as session:
            await upsert(
                session, installation_id=702, account_login="acme", repo_full_names=["acme/new"]
            )
            await make_tenant_github_repo(
                session, tenant_id=world.tenant_id, repo_id=702, full_name="acme/new",
                installation_id=702,
            )  # fmt: skip
        async with world.sessions.begin() as session:
            finished = await finish_confirmed_requests(
                session, tenant_id=world.tenant_id, approved_by_account_id=world.accounts[ADMIN]
            )
            assert finished == 1

    connect = adas.button("Connect and add")
    if moment == "before the card":
        await press(world, request, connect, while_sent=happens)
        assert _cards(world) == [Screen([said])]
    else:
        world.while_written = happens
        await press(world, request, connect)
        waiting = Screen([WAITING], [cancel_button(world, request)])
        assert _cards(world) == [waiting, Screen([said])]


async def _write_card(w: World, request: AccessRequest) -> None:
    """One more writer of Maya's card, after a decision of somebody."""
    if w.platform == "slack":
        client = AsyncWebClient("xoxb-test")
        await slack_cards.show_requester_card(
            w.adapter, client, tenant_id=w.tenant_id, request_id=request.id
        )  # fmt: skip
        return
    http = discord.Client(intents=discord.Intents.none())
    await update_requester_card(http, w.adapter, request.id)


@both
async def test_the_card_ends_on_the_last_of_two_changes_that_come_while_it_is_written(
    world: World,
) -> None:
    """Sam declines. Maya cancels."""
    request = await saved_request(world, repo="acme/new")
    await second_admin(world)
    adas = await review(world, request)
    changes = iter(["declines", "cancels"])

    async def happens(_card: str) -> None:
        change = next(changes, None)
        async with world.sessions.begin() as session:
            asked = {"tenant_id": world.tenant_id, "request_id": request.id}
            if change == "declines":
                assert await decline_admin_request(session, **asked)
            elif change == "cancels":
                assert await cancel_request(session, **asked, account_id=world.accounts[MAYA])

    world.while_written = happens
    await press(world, request, adas.button("Connect and add"))
    cancel = [cancel_button(world, request)]
    assert _cards(world) == [
        Screen([WAITING], cancel),
        Screen([DECLINED], cancel),
        Screen([CANCELLED]),
    ]
    assert await world.status(request) == "cancelled"


@both
@pytest.mark.parametrize("asker", ["admins told", "admins not told", "an admin"])
async def test_a_request_that_opens_again_while_its_card_is_written_is_left_alone(
    world: World, asker: str
) -> None:
    """GitHub confirms another repo than the one asked for. Who was told of the request, and
    whether its asker is an admin, only the first card knew."""
    told = "now()" if asker == "admins told" else "NULL"

    async def reopens(*_: object, **__: object) -> None:
        world.while_written = None
        async with world.sessions.begin() as session:
            finished = await finish_confirmed_requests(
                session, tenant_id=world.tenant_id, approved_by_account_id=world.accounts[ADMIN]
            )
            assert finished == 0

    if asker == "an admin":
        request, connect = await _own_request(world, "connect", "acme/new")
        if world.platform == "slack":
            world.while_written = reopens
        await press(world, request, connect, own=True, while_answered=reopens)
        if world.platform == "slack":
            [link] = world.sent[1:]
        else:
            [sent] = world.pressed.followup.send.await_args_list
            link = sent.kwargs["view"].to_components()
        assert "/oauth/github/connect/" in str(link)
        cards = _cards(world, ADMIN)[:1] if world.platform == "slack" else _edits(world)
        cancel = [] if world.platform == "slack" else [cancel_button(world, request)]
    else:
        request = await saved_request(world, repo="acme/new")
        async with world.sessions.begin() as session:
            await session.execute(
                text(f"UPDATE github_access_requests SET admin_notified_at = {told}")
            )
        adas = await review(world, request)
        world.while_written = reopens
        await press(world, request, adas.button("Connect and add"))
        cards, cancel = _cards(world), [cancel_button(world, request)]
    assert cards == [Screen([WAITING], cancel)]
    assert await world.status(request) == "open"


@both
async def test_a_request_that_changes_on_every_look_gets_ten_writes_and_one_log_line(
    world: World,
) -> None:
    request = await saved_request(world)
    await _set_status(world, "waiting_github")
    statuses = itertools.cycle(["declined", "waiting_github"])

    async def changes(_card: str) -> None:
        await _set_status(world, next(statuses))

    world.while_written = changes
    world.sent.clear()
    with capture_logs() as logs:
        await _write_card(world, request)
    cancel = [cancel_button(world, request)]
    waiting, declined = Screen([WAITING], cancel), Screen([DECLINED], cancel)
    assert _cards(world) == [waiting, declined] * 5
    assert [(line["event"], line["status"]) for line in logs if "github" in line["event"]] == [
        ("github_request.card_keeps_changing", "waiting_github")
    ]


async def _set_status(w: World, status: str) -> None:
    async with w.sessions.begin() as session:
        await session.execute(
            text("UPDATE github_access_requests SET status = :status"), {"status": status}
        )


@both
async def test_more_writers_than_database_connections_all_finish(
    world: World, db_preflight: DatabasePreflight, db_schema: str
) -> None:
    """Four connections are the fewest Daimon starts with. On Discord every writer is at the
    platform at once, so none of them holds one; on Slack each holds no more than one."""
    request = await saved_request(world)
    await _set_status(world, "declined")
    writers, at_discord, all_there = 9, 0, asyncio.Event()

    async def together(_card: str) -> None:
        nonlocal at_discord
        at_discord += 1
        if at_discord == writers:
            all_there.set()
        await all_there.wait()

    world.sent.clear()
    if world.platform == "discord":
        world.while_written = together
    small = build_test_engine(db_preflight.url, db_schema, pool_size=4, max_overflow=0)
    try:
        world.sessions = async_sessionmaker(small, expire_on_commit=False)
        async with hang_limit("every writer"):
            await asyncio.gather(*(_write_card(world, request) for _ in range(writers)))
    finally:
        await small.dispose()
    assert _cards(world) == [Screen([DECLINED], [cancel_button(world, request)])] * writers


@discord_only
@pytest.mark.parametrize("gone", ["card deleted", "channel lost", "no access", "no card id"])
async def test_a_card_that_cannot_be_changed_is_tried_once_and_the_decision_stands(
    world: World, gone: str
) -> None:
    request = await saved_request(world)
    adas = await review(world, request)
    if gone == "card deleted":
        world.bad = discord.NotFound(MISSING, {"code": 10008, "message": "Unknown Message"})
    elif gone == "channel lost":
        world.lost = discord.NotFound(MISSING, {"code": 10003, "message": "Unknown Channel"})
    elif gone == "no access":
        world.lost = discord.Forbidden(DENIED, {"code": 50001, "message": "Missing Access"})
    else:
        async with world.sessions.begin() as session:
            await session.execute(
                text("UPDATE github_access_request_deliveries SET message_id = 'none'")
            )
    world.tried.clear()
    with capture_logs() as logs:
        done = await press(world, request, adas.button("Decline"))
    assert done == Screen(["Declined."])
    assert len(world.tried) == (gone != "no card id") and world.shown == []
    assert [line["event"] for line in logs if line["log_level"] != "debug"] == [
        "discord.github_request.card_not_changed"
    ]
    assert await world.status(request) == "declined"


@pytest.mark.parametrize("world", ["slack"], indirect=True)
async def test_a_card_that_slack_refuses_is_tried_once_and_the_decision_stands(
    world: World,
) -> None:
    request = await saved_request(world)
    adas = await review(world, request)

    async def maya_left(**_: object) -> None:
        world.bad = {"ok": False, "error": "user_not_in_channel"}

    done = await press(world, request, adas.button("Decline"), while_answered=maya_left)
    assert done == Screen(["Declined."])
    assert world.tried == ["views.update", "chat.postEphemeral"]
    assert await world.status(request) == "declined"


@both
@pytest.mark.parametrize("known", [True, False])
async def test_an_admins_own_card_says_how_the_request_stands(world: World, known: bool) -> None:
    """Ada asked for the repo herself."""
    world.members_known = known
    request, approve = await _own_request(world, "approve", "acme/site")
    assert await press(world, request, approve, own=True) == Screen([READY])
    assert await world.status(request) == "ready"


class _Meanwhile:
    """Database sessions between whose steps `happens` comes, once: before the first transaction,
    or with `after_read` right after that transaction has read the request."""

    def __init__(
        self, real: async_sessionmaker[AsyncSession], happens: str, *, after_read: bool = False
    ) -> None:
        self.real, self.happens, self.after_read = real, happens, after_read

    def __call__(self) -> AsyncSession:
        return self.real()

    async def change(self) -> None:
        statement, self.happens = self.happens, ""
        if statement:
            async with self.real.begin() as session:
                await session.execute(text(statement))

    @asynccontextmanager
    async def begin(self) -> AsyncIterator[AsyncSession]:
        if not self.after_read:
            await self.change()
        async with self.real.begin() as session:
            read = session.get

            async def get(*args: Any, **options: Any) -> Any:
                row = await read(*args, **options)
                await self.change()
                return row

            session.get = get  # type: ignore[method-assign]
            yield session


class _AfterCommit(_Meanwhile):
    """`happens` comes right after the first transaction is saved."""

    @asynccontextmanager
    async def begin(self) -> AsyncIterator[AsyncSession]:
        async with self.real.begin() as session:
            yield session
        await self.change()


def _edits(w: World) -> list[Screen]:
    """What the pressed card of a Discord thread was changed into."""
    calls = [
        *w.pressed.edit_original_response.await_args_list,
        *w.pressed.response.edit_message.await_args_list,
    ]
    cards = [call.kwargs["view"].to_components() for call in calls]
    return [
        Screen(
            "\n".join(component_text(parts)).removeprefix("### ").splitlines(), buttons_of(parts)
        )
        for parts in cards
    ]


@discord_only
@pytest.mark.parametrize(
    ("decision", "meanwhile"),
    [
        ("cancel", "DELETE FROM github_access_requests"),
        ("approve", "DELETE FROM github_access_requests"),
        ("approve", "UPDATE github_access_requests SET ma_agent_id = 'agent_y'"),
    ],
    ids=["cancel, erased", "approve, erased", "approve, agent moved"],
)
@pytest.mark.parametrize("known", [True, False])
async def test_an_own_press_without_an_outcome_gets_one_answer_and_the_card_stays(
    world: World, decision: str, meanwhile: str, known: bool
) -> None:
    world.members_known = known
    request, button = await _own_request(world, decision, "acme/site")
    real = world.sessions
    sessions: Any = _Meanwhile(real, meanwhile, after_read="agent_y" in meanwhile)
    world.sessions = sessions
    said = await press(world, request, button, own=True)
    world.sessions = real
    assert sessions.happens == "" and said == Screen(["This request is unavailable."])
    answers = [world.pressed.response.send_message, world.pressed.followup.send]
    assert sum(answer.await_count for answer in answers) == 1
    assert _edits(world) == [], "the card keeps its words and buttons"


@pytest.mark.parametrize("world", ["slack"], indirect=True)
@pytest.mark.parametrize("decision", ["cancel", "approve", "decline", "connect"])
async def test_an_own_press_on_slack_whose_request_is_erased_once_it_is_saved_gets_one_answer(
    world: World, decision: str
) -> None:
    repo = "acme/new" if decision == "connect" else "acme/site"
    request, button = await _own_request(world, decision, repo)
    real = world.sessions
    sessions: Any = _AfterCommit(real, "DELETE FROM github_access_requests")
    world.sessions = sessions
    said = await press(world, request, button, own=True)
    world.sessions = real
    assert sessions.happens == "" and said == Screen(["This request is unavailable."])
    assert len(world.sent) == 1


@discord_only
async def test_a_cancel_that_comes_after_the_sign_in_says_that_the_agent_goes_on(
    world: World,
) -> None:
    request, cancel = await _own_request(world, "cancel", "acme/site")
    async with world.sessions.begin() as session:
        await session.execute(text("UPDATE github_access_requests SET waits_for = 'person'"))
        assert await ready_and_continue(session, tenant_id=world.tenant_id, request_id=request.id)
    assert await press(world, request, cancel, own=True) == Screen(
        ["\u2713 Researcher is continuing."]
    )


@discord_only
async def test_a_second_press_leaves_added_on_the_card(world: World) -> None:
    request, approve = await _own_request(world, "approve", "acme/site")
    for _ in range(2):
        assert await press(world, request, approve, own=True) == Screen([READY])
        assert _edits(world) == [Screen([READY])]


@both
async def test_an_admins_own_waiting_card_can_be_cancelled(world: World) -> None:
    """Slack gets a notice without a button; the card that Ada pressed stays there with its own."""
    request, connect = await _own_request(world, "connect", "acme/new")
    await press(world, request, connect, own=True)
    cancel = cancel_button(world, request)
    if world.platform == "slack":
        assert _cards(world, ADMIN)[0] == Screen([WAITING])
    else:
        [edit] = world.pressed.edit_original_response.await_args_list
        parts = edit.kwargs["view"].to_components()
        words = "\n".join(component_text(parts)).removeprefix("### ")
        assert Screen(words.splitlines(), buttons_of(parts)) == Screen([WAITING], [cancel])
    assert await world.status(request) == "waiting_github"
    assert await press(world, request, cancel, own=True) == Screen([CANCELLED])
    assert await world.status(request) == "cancelled"


@pytest.mark.parametrize("world", ["slack"], indirect=True)
async def test_an_own_request_declined_in_the_window_gets_its_answer_only_there(
    world: World,
) -> None:
    """Ada's card in the conversation stays as it was, and its Cancel button goes on working."""
    request, cancel = await _own_request(world, "cancel", "acme/site")
    async with world.sessions.begin() as session:
        await session.execute(
            text("UPDATE github_access_requests SET admin_card_message_id = :card"), {"card": CARD}
        )
    window = await review(world, request)
    assert await press(world, request, window.button("Decline")) == Screen(["Declined."])
    assert world.tried == ["views.update"]
    assert await world.status(request) == "declined"
    assert await press(world, request, cancel, own=True) == Screen([CANCELLED])
    assert await world.status(request) == "cancelled"


@pytest.mark.parametrize("world", ["slack"], indirect=True)
async def test_an_own_press_on_slack_holds_no_connection_and_waits_for_no_other_post(
    world: World, db_preflight: DatabasePreflight, db_schema: str
) -> None:
    request, connect = await _own_request(world, "connect", "acme/new")
    others, held = world.sessions, list[int]()
    small = build_test_engine(db_preflight.url, db_schema, pool_size=4, max_overflow=0)

    async def counts(_card: str) -> None:
        held.append(cast("AsyncAdaptedQueuePool", small.pool).checkedout())

    world.while_written = counts
    try:
        async with others.begin() as other_post:
            await lock_delivery_slot(
                other_post, request_id=request.id, recipient_account_id=world.accounts[ADMIN]
            )
            world.sessions = async_sessionmaker(small, expire_on_commit=False)
            async with hang_limit("the press"):
                await press(world, request, connect, own=True)
    finally:
        world.sessions = others
        await small.dispose()
    card, link = world.sent
    assert _slack_words(card) == [WAITING]
    assert "/oauth/github/connect/" in json.dumps(link)
    assert held == [0, 0], "the card, and the link after it"


@pytest.mark.parametrize("world", ["slack"], indirect=True)
async def test_a_request_cancelled_before_the_link_is_sent_gets_no_link(world: World) -> None:
    request, connect = await _own_request(world, "connect", "acme/new")
    posts: list[str] = []

    async def cancelled(card: str) -> None:
        posts.append(card)
        async with world.sessions.begin() as session:
            await session.execute(text("UPDATE github_access_requests SET status = 'cancelled'"))

    world.while_written = cancelled
    await press(world, request, connect, own=True)
    assert [_slack_words(card) for card in world.sent] == [[WAITING], [CANCELLED]]
    assert len(posts) == 2 and "/oauth/github/connect/" not in "".join(posts)


@pytest.mark.parametrize("world", ["slack"], indirect=True)
async def test_a_cancel_while_the_new_card_is_posted_has_the_last_word(world: World) -> None:
    """Ada's Add repo needs a connection first. She cancels before the card with that button shows."""
    request, add = await _own_request(world, "approve", "acme/new")

    async def cancelled(card: str) -> None:
        if "Connect and add" in card:
            async with world.sessions.begin() as session:
                await session.execute(
                    text("UPDATE github_access_requests SET status = 'cancelled'")
                )

    world.while_written = cancelled
    await press(world, request, add, own=True)
    shown = [post.get("blocks") or post["attachments"][0]["blocks"] for post in world.sent]
    assert [slack_screen(blocks).lines[0] for blocks in shown] == [
        "Connect the repo first.",
        "Let Researcher use a repo that isn't connected yet?",
        CANCELLED,
    ]


async def _own_request(w: World, decision: str, repo: str) -> tuple[AccessRequest, Button]:
    request = await w.ask(room=True, by=ADMIN, repo=repo)
    if w.platform == "discord":
        return request, Button(decision, f"github_request:{request.id}:{decision}")
    w.bad = {"ok": True, "message_ts": "9.1", "view": {"id": "V1"}}
    return request, Button(decision, "github_request__decision", f"{request.id}:{decision}")
