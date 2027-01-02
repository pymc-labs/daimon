"""Workflow asks on Discord: posted with buttons, answered by a press or a reply, closed by an
edit."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import discord
import pytest
from daimon.adapters.discord import workflow_delivery
from daimon.adapters.discord.workflow_asks import AskButton, claim_message
from daimon.core.delivery import DeliveryOutcome, JobPoster, poll_once
from daimon.core.discord_card import component_text
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.stores import accounts, tenants, workflow_waits
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import RoutineRow
from daimon.core.workflows import answers, asks, runs
from daimon.testing.discord_surface import DiscordSurfaceHarness
from daimon.testing.factories import make_account, make_platform_principal
from daimon.testing.workflows import NOW, World, make_world
from sqlalchemy.ext.asyncio import AsyncSession

OWNER, TEAMMATE, STRANGER = 103, 105, 106
_IN_THREAD = {"deliver": "thread"}


async def _world(
    db_session: AsyncSession, harness: DiscordSurfaceHarness, ask: dict[str, Any]
) -> tuple[World, Any]:
    thread = harness.thread
    nodes = {
        "ok": {"kind": "approval", "next": "f", **ask},
        "f": {"kind": "finish", "output": "${{ steps.ok.output }}"},
    }
    world = await make_world(
        db_session, nodes, "ok", home=str(thread.id), workspace_id=str(thread.guild.id)
    )
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    teammate = await make_account(db_session, tenant=tenant)
    for user, account in ((OWNER, owner), (TEAMMATE, teammate)):
        await make_platform_principal(
            db_session, platform="discord", external_id=str(user), tenant=tenant, account=account
        )
    await set_dm_enabled(db_session, tenant_id=world.tenant_id, enabled=True)
    await db_session.commit()
    return world, teammate.id


async def _deliver(world: World, harness: DiscordSurfaceHarness, monkeypatch: Any) -> None:
    thread = harness.thread

    async def fetch(channel_id: int) -> object:
        return thread

    async def open_dm(guild_id: int, user_id: int) -> discord.abc.Messageable:
        assert user_id == TEAMMATE, "the DM goes to the person asked"
        return thread

    async def may_post(channel: object, source: object, user_id: int) -> bool:
        return user_id == OWNER

    async def membership(tenant_id: object, guild_id: object, user_id: object) -> Membership:
        return Membership(is_member=True)

    async def no_routine(row: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    async def no_links(*_: object) -> None:
        return None

    monkeypatch.setattr(workflow_delivery, "creator_may_post", may_post)
    poster = workflow_delivery.make_discord_workflow_poster(
        world.sm,
        settings=world.settings,
        links=no_links,
        fetch_channel=fetch,
        open_dm=open_dm,
        membership_resolver=CachedMembershipResolver(membership),
        client=harness.client,
    )
    while await poll_once(
        world.sm, platform="discord", post=JobPoster(no_routine, poster), now=NOW
    ):
        pass


def _message(
    harness: DiscordSurfaceHarness,
    author: int,
    text: str,
    reply_to: str | None,
    more: dict[str, Any] | None = None,
) -> discord.Message:
    state = harness.client._connection  # pyright: ignore[reportPrivateUsage]
    data: dict[str, Any] = {
        "id": str(900 + author),
        "channel_id": str(harness.thread.id),
        "type": 19 if reply_to else 0,
        "content": text,
        "author": {"id": str(author), "username": "p", "discriminator": "0", "avatar": None},
        "timestamp": "2026-10-10T00:00:00+00:00",
        "edited_timestamp": None,
        "tts": False,
        "mention_everyone": False,
        "mentions": [],
        "mention_roles": [],
        "attachments": [],
        "embeds": [],
        "pinned": False,
    }
    if reply_to:
        data["message_reference"] = {"message_id": reply_to, "channel_id": str(harness.thread.id)}
    data |= more or {}
    return discord.Message(state=state, channel=harness.thread, data=cast("Any", data))


def _runtime(world: World, member: bool | None = True, broken: bool = False) -> Any:
    """The bot's runtime, as Discord answers whether the person is in the server."""

    async def membership(tenant_id: object, guild_id: object, user_id: object) -> Membership:
        return Membership(is_member=member)

    def no_database() -> None:
        raise ConnectionError("the database is away")

    return SimpleNamespace(
        sessionmaker=no_database if broken else world.sm,
        settings=world.settings,
        turn_deps=SimpleNamespace(membership_resolver=CachedMembershipResolver(membership)),
    )


async def _claims(
    world: World,
    harness: DiscordSurfaceHarness,
    author: int,
    text: str,
    reply_to: str | None,
    *,
    member: bool | None = True,
    broken: bool = False,
    more: dict[str, Any] | None = None,
) -> bool:
    # The ask went to a DM, so the bot's client is given, as the DM handler does.
    return await claim_message(
        _runtime(world, member, broken),
        _message(harness, author, text, reply_to, more),
        (),
        client=harness.client,
    )


def _press(
    world: World,
    harness: DiscordSurfaceHarness,
    user: int,
    *,
    dm: bool = True,
    broken: bool = False,
    member: bool | None = True,
) -> tuple[Any, list[Any]]:
    """An interaction on the one message posted, whose edits land on it, and what the presser
    alone was sent."""
    [asked] = harness.gateway.surviving_messages()
    said: list[Any] = []

    async def defer() -> None:
        it.response.done = True

    async def send_modal(modal: Any) -> None:
        it.modal = modal

    async def edit(**kw: Any) -> None:
        await harness.thread.get_partial_message(int(asked.message_id)).edit(**kw)

    async def followup(**kw: Any) -> None:
        said.append(kw)

    def shown() -> Any:
        [now] = harness.gateway.surviving_messages()
        return SimpleNamespace(
            id=int(now.message_id),
            channel=harness.thread,
            content=now.content,
            flags=SimpleNamespace(components_v2=False),
        )

    it = SimpleNamespace(
        client=SimpleNamespace(
            runtime=_runtime(world, member, broken), get_guild=harness.client.get_guild
        ),
        guild=None if dm else harness.thread.guild,
        guild_id=None if dm else harness.thread.guild.id,
        channel=harness.thread,
        channel_id=harness.thread.id,
        user=SimpleNamespace(id=user),
        message=shown(),
        response=SimpleNamespace(
            done=False,
            defer=defer,
            send_modal=send_modal,
            edit_message=edit,
            send_message=followup,
        ),
        followup=SimpleNamespace(send=followup),
        original_response=AsyncMock(side_effect=shown),
        edit_original_response=edit,
        modal=None,
    )
    it.response.is_done = lambda: it.response.done
    return it, said


def _button(wait_id: Any, route: str) -> AskButton:
    return AskButton(custom_id=f"{answers.ASK_ACTION}:{wait_id}:{route}")


async def test_ask_a_teammate_by_dm_resolves_by_reply_and_closes_the_ask(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = DiscordSurfaceHarness(evidence_id="wf", session_id="s", root_turn_id="r")
    world, teammate = await _world(db_session, harness, {"approvers": ["${{ inputs.who }}"]})
    run = await world.run(inputs={"who": str(teammate)})
    wait_id = await world.park(run.id, "ok")
    await _deliver(world, harness, monkeypatch)
    [ask] = harness.gateway.surviving_messages()
    assert ask.component_labels == ("Reject", "Approve"), ask
    async with world.sm() as s:
        [post] = await workflow_waits.posts_of_wait(s, wait_id)
    assert (post.message_id, post.thread_id, post.addressee_account_id) == (
        ask.message_id,
        None,
        teammate,
    ), post

    assert ask.content.split("\n")[1] == "-# T in offline QA", "a DM names workflow and server"
    assert not await _claims(world, harness, TEAMMATE, "approve", None), "no reply, no answer"
    assert await _claims(world, harness, TEAMMATE, "Approve, looks good", ask.message_id)
    done = await world.get(run.id)
    assert done.status == "succeeded", done
    [closed] = harness.gateway.surviving_messages()
    assert closed.message_id == ask.message_id, "the question changes at once, nothing is added"
    assert closed.content.endswith("\n\nApproved.") and closed.component_labels == (), closed
    assert closed.content.split("\n")[:2] == ask.content.split("\n")[:2], "the heading stays"
    await _deliver(world, harness, monkeypatch)
    [queued] = harness.gateway.surviving_messages()
    assert queued.content == closed.content, "the queued update writes the same words"


@pytest.mark.parametrize(
    ("ask", "route", "typed", "words"),
    [
        ({}, "approve", None, "Approved"),
        ({}, "reject", "Too dear", "Rejected"),
        ({"answer": "text"}, "answer", "Ship it", "Answered"),
    ],
)
@pytest.mark.parametrize("dm", [True, False], ids=["dm", "server"])
async def test_a_press_shows_its_answer_on_the_question_at_once(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    ask: dict[str, Any],
    route: str,
    typed: str | None,
    words: str,
    dm: bool,
) -> None:
    harness = DiscordSurfaceHarness(evidence_id="wf", session_id="s", root_turn_id="r")
    to = {"approvers": ["${{ inputs.who }}"]} if dm else {"approvers": ["thread"]} | _IN_THREAD
    world, teammate = await _world(db_session, harness, to | ask)
    run = await world.run(inputs={"who": str(teammate)})
    wait_id = await world.park(run.id, "ok")
    await _deliver(world, harness, monkeypatch)
    it, said = _press(world, harness, TEAMMATE, dm=dm)
    await _button(wait_id, route).callback(it)
    if typed is not None:
        [box] = it.modal._inputs.values()
        box._refresh_state(cast("Any", None), cast("Any", {"value": typed}))
        await it.modal.on_submit(it)
    [closed] = harness.gateway.surviving_messages()
    assert closed.component_labels == (), "the buttons are gone"
    status = closed.content.split("\n\n")[-1].split("\n")[0]
    assert status.startswith(f"{words}." if dm else f"{words} by "), closed
    assert said == [], "nothing beside the question"

    it, said = _press(world, harness, TEAMMATE, dm=dm)
    await _button(wait_id, route).callback(it)
    [again] = harness.gateway.surviving_messages()
    assert (again.content, said) == (closed.content, []), "a late press reads the same words"


async def test_a_press_that_failed_or_is_not_theirs_says_so_and_keeps_the_buttons(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = DiscordSurfaceHarness(evidence_id="wf", session_id="s", root_turn_id="r")
    world, teammate = await _world(db_session, harness, {"approvers": ["${{ inputs.who }}"]})
    run = await world.run(inputs={"who": str(teammate)})
    wait_id = await world.park(run.id, "ok")
    await _deliver(world, harness, monkeypatch)
    for user, broken, words in (
        (TEAMMATE, True, answers.NOT_SAVED),
        (STRANGER, False, "Only people with a Daimon account here"),
    ):
        it, said = _press(world, harness, user, broken=broken)
        await _button(wait_id, "approve").callback(it)
        [asked] = harness.gateway.surviving_messages()
        assert words in asked.content and said == [], "a DM says it under the question"
        assert asked.component_labels == ("Reject", "Approve"), "it can still be answered"
        it, said = _press(world, harness, user, dm=False, broken=broken)
        await _button(wait_id, "approve").callback(it)
        [notice] = said
        assert notice["ephemeral"], "a server tells the presser alone"
        assert words in component_text(notice["view"].to_components())[0], notice


async def test_a_reminder_goes_away_when_the_question_is_settled(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = DiscordSurfaceHarness(evidence_id="wf", session_id="s", root_turn_id="r")
    world, teammate = await _world(db_session, harness, {"approvers": ["${{ inputs.who }}"]})
    run = await world.run(inputs={"who": str(teammate)})
    wait_id = await world.park(run.id, "ok")
    await _deliver(world, harness, monkeypatch)
    async with world.sm.begin() as s:
        wait = await workflow_waits.get_wait(s, wait_id)
        assert wait is not None
        await asks.queue_reminders(s, wait)
    await _deliver(world, harness, monkeypatch)
    [ask, reminder] = harness.gateway.surviving_messages()
    assert "still waiting" in reminder.content and ask.message_id in reminder.payload_json, (
        "the reminder replies to the question"
    )
    assert await _claims(world, harness, TEAMMATE, "approve", ask.message_id)
    await _deliver(world, harness, monkeypatch)
    [left] = harness.gateway.surviving_messages()
    assert left.message_id == ask.message_id, "only the settled question is left"


async def _asked(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, ask: dict[str, Any] | None = None
) -> tuple[World, DiscordSurfaceHarness, Any, Any, Any]:
    """A teammate was asked in his DM: the world, the surface, the run, its wait and the question."""
    harness = DiscordSurfaceHarness(evidence_id="wf", session_id="s", root_turn_id="r")
    to = {"approvers": ["${{ inputs.who }}"]}
    world, teammate = await _world(db_session, harness, to | (ask or {}))
    run = await world.run(inputs={"who": str(teammate)})
    wait_id = await world.park(run.id, "ok")
    await _deliver(world, harness, monkeypatch)
    [question] = harness.gateway.surviving_messages()
    return world, harness, run, wait_id, question


@pytest.mark.parametrize(
    ("member", "words"),
    [(False, "You are no longer in offline QA"), (None, "could not check that you are in offline")],
    ids=["left", "unknown"],
)
async def test_only_a_member_of_the_server_answers_from_a_dm(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, member: bool | None, words: str
) -> None:
    world, harness, run, wait_id, asked = await _asked(db_session, monkeypatch)
    it, said = _press(world, harness, TEAMMATE, member=member)
    await _button(wait_id, "approve").callback(it)
    [pressed] = harness.gateway.surviving_messages()
    assert words in pressed.content and said == [], pressed
    assert await _claims(world, harness, TEAMMATE, "approve", asked.message_id, member=member)
    [_, reply] = harness.gateway.surviving_messages()
    assert words in reply.payload_json, "a typed answer hears the same"
    assert (await world.get(run.id)).status == "waiting", "nothing was decided"


async def test_a_reply_to_the_reminder_answers_its_question(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world, harness, run, _, asked = await _asked(db_session, monkeypatch)
    at = {"message_id": asked.message_id, "channel_id": str(harness.thread.id)}
    reminder = {
        "id": "777",
        "channel_id": str(harness.thread.id),
        "type": 19,
        "content": "Reminder",
        "author": {"id": "1", "username": "d", "discriminator": "0", "avatar": None, "bot": True},
        "timestamp": "2026-10-10T00:00:00+00:00",
        "edited_timestamp": None,
        "tts": False,
        "mention_everyone": False,
        "mentions": [],
        "mention_roles": [],
        "attachments": [],
        "embeds": [],
        "pinned": False,
        "message_reference": at,
    }
    more = {"referenced_message": reminder}
    assert await _claims(world, harness, TEAMMATE, "approve", "777", more=more)
    assert (await world.get(run.id)).status == "succeeded", "the question is answered"


async def test_a_reply_daimon_failed_on_or_a_file_it_left_out_is_said(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world, harness, run, _, asked = await _asked(db_session, monkeypatch, {"answer": "text"})
    assert await _claims(world, harness, TEAMMATE, "Ship it", asked.message_id, broken=True)
    [_, failed] = harness.gateway.surviving_messages()
    assert "Your message was not read" in failed.payload_json, failed
    big = {"id": "5", "filename": "a.zip", "size": 25_000_000, "url": "u", "proxy_url": "u"}
    more = {"attachments": [big]}
    assert await _claims(world, harness, TEAMMATE, "Ship it", asked.message_id, more=more)
    assert (await world.get(run.id)).status == "succeeded", "the words are the answer"
    [_, _, told] = harness.gateway.surviving_messages()
    assert "1 of 1 files did not go with your answer." in told.payload_json, told
    assert await _claims(world, harness, TEAMMATE, "Ship it", asked.message_id, more=more)
    assert len(harness.gateway.surviving_messages()) == 3, "delivered again, nothing is said"


async def test_ask_reviewer_in_a_thread_refuses_strangers_and_leaves_chat_alone(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = DiscordSurfaceHarness(evidence_id="wf", session_id="s", root_turn_id="r")
    world, _ = await _world(
        db_session, harness, {"approvers": ["thread"], "deliver": "thread", "answer": "text"}
    )
    run = await world.run()
    wait_id = await world.park(run.id, "ok")
    await _deliver(world, harness, monkeypatch)
    [ask] = harness.gateway.surviving_messages()
    assert ask.component_labels == ("Answer",), ask
    async with world.sm() as s:
        [post] = await workflow_waits.posts_of_wait(s, wait_id)
    assert post.thread_id is None, "a thread the run did not open is not the ask's"

    assert not await _claims(world, harness, TEAMMATE, "lunch?", None), "other chat is a turn"
    assert await _claims(world, harness, STRANGER, "ship it", ask.message_id)
    refusal = harness.gateway.surviving_messages()[-1]
    assert "Ask " in component_text(json.loads(refusal.payload_json)["components"])[-1], refusal
    assert (await world.get(run.id)).status != "succeeded", "a stranger cannot answer"
    assert await _claims(world, harness, TEAMMATE, "Ship it", ask.message_id)
    output = (await world.steps(run.id))["f"].output
    assert isinstance(output, dict) and output["text"] == "Ship it", output

    said = len(harness.gateway.surviving_messages())
    for edited, claimed in ((None, True), ("2026-10-10T00:01:00+00:00", False)):
        again = _message(
            harness, TEAMMATE, "<@999> ship it", ask.message_id, {"edited_timestamp": edited}
        )
        took = await claim_message(_runtime(world), again, (world.tenant_id,))
        assert took is claimed, "the same answer again is done with; edited, it is a new message"
    assert len(harness.gateway.surviving_messages()) == said


async def test_cancelling_the_run_closes_its_posted_ask(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = DiscordSurfaceHarness(evidence_id="wf", session_id="s", root_turn_id="r")
    world, teammate = await _world(db_session, harness, {"approvers": ["${{ inputs.who }}"]})
    run = await world.run(inputs={"who": str(teammate)})
    await world.park(run.id, "ok")
    await _deliver(world, harness, monkeypatch)
    [ask] = harness.gateway.surviving_messages()
    assert await runs.cancel_run(
        world.sm, world.settings, run_id=run.id, account_id=world.owner, now=NOW
    ), "the run stops"
    await _deliver(world, harness, monkeypatch)
    [closed] = harness.gateway.surviving_messages()
    assert closed.message_id == ask.message_id, "no new post, the ask is edited"
    assert "Cancelled" in closed.content and closed.component_labels == (), closed
    assert not await _claims(world, harness, TEAMMATE, "approve", ask.message_id), (
        "a reply to a closed ask is ordinary chat"
    )
