"""Who answers a Discord DM: the card that says so, and the switch from it."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.commands import direct_messages as module
from daimon.adapters.discord.commands.cold_dm_views import ChangeButton, identity_card
from daimon.core.membership import Membership
from daimon.core.stores.direct_messages import mark_card_shown, set_dm_enabled
from daimon.core.stores.dm_access import add_rule
from daimon.core.stores.domain import FeatureTarget, TaskContinuationRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.hang_limit import hang_limit
from discord.ui.view import ViewStore

from .test_cold_direct_messages import (
    answering,
    dropdown,
    interaction,
    is_card,
    labels,
    message,
    pick,
    press_change,
    press_new,
    selector,
    sent_text,
    shown,
)
from .test_cold_direct_messages import (
    offered as until_offered,
)
from .test_cold_dm_real_path import _typed, active, answers, model_prompts
from .test_cold_dm_real_path import real_dm as real_dm

FIRST, SECOND = "Server 700000101", "Server 700000102"


async def _route_everyone(real_dm, agent, *, locked=False):
    async with real_dm.factory.begin() as session:
        await add_rule(
            session,
            tenant_id=real_dm.tenants[0].id,
            subject="everyone",
            subject_id=None,
            agent_name=agent,
            locked=locked,
            set_by=None,
            now=datetime.now(UTC),
        )


async def _second_server(real_dm):
    async with real_dm.factory.begin() as session:
        await set_dm_enabled(session, tenant_id=real_dm.tenants[1].id, enabled=True)


async def _wait_for_more(real_dm, seconds):
    """Set how long a server waits for the rest of a burst; "0" answers at once."""
    async with real_dm.factory.begin() as session:
        for tenant in real_dm.tenants:
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="dm_debounce_seconds",
                value=seconds,
                set_by=None,
                surface="chat",
            )


async def _talking(real_dm):
    """A conversation with the first server's default; what its DM was sent."""
    await _wait_for_more(real_dm, "0")
    msg = message(100)
    await real_dm.cog.on_message(msg)
    return msg


def _cards(msg):
    return [
        sent_text(call)
        for call in msg.channel.send.await_args_list
        if (sent_text(call) or "").startswith("You're talking to")
    ]


def _agents_used(real_dm):
    """The agents of the model sessions, in the order they were first used."""
    sessions = real_dm.provider.state.sessions
    return list(dict.fromkeys(sessions[sid].agent.id for sid in real_dm.provider.streams))


async def test_dm_settings_names_the_agent_that_answers_not_the_default(real_dm):
    await _route_everyone(real_dm, "maya")
    msg = await _talking(real_dm)
    asked = interaction(channel=msg.channel)
    await real_dm.cog.dm_settings.callback(real_dm.cog, asked)
    assert sent_text(asked.edit_original_response.await_args) == (
        f"You're talking to **maya** in **{FIRST}**"
    )


@pytest.mark.parametrize("servers", [1, 2])
async def test_the_reminder_comes_above_the_reply_for_someone_with_several_servers(
    real_dm, servers
):
    await _route_everyone(real_dm, None)  # the first server offers both of its agents
    msg = await _talking(real_dm)
    assert not _cards(msg), "one server: the first answer comes alone"
    if servers == 2:
        await _second_server(real_dm)
    back = datetime.now(UTC) + timedelta(hours=25)
    returning = _typed("back again", discord.utils.time_snowflake(back))
    await real_dm.cog.on_message(returning)
    texts = [sent_text(call) for call in returning.channel.send.await_args_list]
    card = f"You're talking to **daimon** in **{FIRST}**"
    assert [text == card for text in texts] == (
        [True, False, False] if servers == 2 else [False, False]
    ), "the reminder, the turn's own card, the answer"
    assert answers(returning) == ["private answer"]
    row = await active(real_dm)
    assert row.card_shown_at == discord.utils.snowflake_time(returning.id), (
        "the check is recorded either way, so the servers are asked once a window"
    )


async def test_a_reminder_that_cannot_be_posted_leaves_the_reply(real_dm):
    await _talking(real_dm)
    await _second_server(real_dm)
    back = datetime.now(UTC) + timedelta(hours=25)
    msg = _typed("back again", discord.utils.time_snowflake(back))

    async def send(*_args, view=None, **_kwargs):
        if view is not None:
            raise discord.HTTPException(MagicMock(status=503, reason="Unavailable"), "no")
        return SimpleNamespace(id=888, edit=AsyncMock())

    msg.channel.send.side_effect = send
    await real_dm.cog.on_message(msg)
    assert len(_cards(msg)) == 1 and answers(msg) == ["private answer"]


@pytest.mark.parametrize(
    ("access", "offered"),
    [
        ("unrouted", [f"daimon in {FIRST}", f"maya in {FIRST}", f"daimon in {SECOND}"]),
        ("routed", [f"daimon in {FIRST}", f"maya in {FIRST}", f"daimon in {SECOND}"]),
        ("locked", [f"maya in {FIRST}", f"daimon in {SECOND}"]),
        ("refused", ["daimon", "maya"]),
        ("unchecked", ["daimon", "maya"]),
    ],
)
async def test_change_offers_every_agent_the_person_may_dm(real_dm, access, offered):
    msg = await _talking(real_dm)
    msg.channel.send.reset_mock()
    await _second_server(real_dm)
    if access in ("routed", "locked"):
        await _route_everyone(real_dm, "maya", locked=access == "locked")
    if access in ("refused", "unchecked"):
        second = real_dm.tenants[1].external_id
        real_dm.fetch.side_effect = lambda _tenant, workspace, _user: Membership(
            is_member=(False if access == "refused" else None) if workspace == second else True,
            role_ids=("123",),
        )
    press = await press_change(real_dm.cog, msg.channel)
    press.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)
    panel = shown(press)
    assert labels(panel) == offered
    options = dropdown(panel).options
    assert [o.description for o in options] == [
        "Default agent" if o.label.startswith("daimon") else None for o in options
    ]
    assert [o.label for o in options if o.default] == [
        label for label in offered if label.startswith("daimon") and SECOND not in label
    ], "the agent now answering is chosen"
    msg.channel.send.assert_not_awaited()  # looking tells nobody


async def test_change_works_after_a_restart(real_dm):
    """Only the button's class is registered, and the card names no conversation."""
    msg = await _talking(real_dm)
    restarted = module.DirectMessageCog(real_dm.cog.bot)
    real_dm.cog.bot.get_cog = lambda _name: restarted
    store = ViewStore(MagicMock())
    store.add_dynamic_items(ChangeButton)
    press = interaction(channel=msg.channel, client=real_dm.cog.bot)
    press.message = discord.Message(
        state=MagicMock(),
        channel=msg.channel,
        data={
            "id": "888", "type": 0, "content": "", "embeds": [], "attachments": [],
            "mentions": [], "mention_roles": [], "mention_everyone": False, "pinned": False,
            "tts": False, "edited_timestamp": None, "author": {"id": "1"}, "timestamp": None,
            "flags": 1 << 15, "components": identity_card("daimon", FIRST).to_components(),
        },
    )  # fmt: skip
    press.data = {"component_type": 2, "custom_id": "dmc:change"}
    done = asyncio.Event()
    press.edit_original_response.side_effect = lambda **_: done.set()
    store.dispatch_view(2, "dmc:change", press)
    async with hang_limit("the DM turn"):
        await done.wait()
    assert labels(shown(press)) == ["daimon", "maya"]
    await restarted.cog_unload()


async def test_a_pick_while_idle_starts_the_agent_and_new_keeps_it(real_dm):
    msg = await _talking(real_dm)
    before = await active(real_dm)
    panel = shown(await press_change(real_dm.cog, msg.channel))
    click = await pick(panel, "maya", msg.channel)
    click.delete_original_response.assert_awaited_once()
    assert is_card(msg.channel.send.await_args, "maya"), "one server, and still the card"
    picked = await active(real_dm)
    assert picked.scope_id != before.scope_id and picked.history == []
    assert len(real_dm.provider.submissions) == 1, "nothing is asked again"

    command = interaction(channel=msg.channel)
    await real_dm.cog.new.callback(real_dm.cog, command)
    assert (await active(real_dm)).scope_id != picked.scope_id
    assert await answering(real_dm.factory) == "maya"
    real_dm.cog._buckets.clear()  # a while later
    panel = shown(await press_change(real_dm.cog, msg.channel))
    await press_new(panel, msg.channel)
    assert await answering(real_dm.factory) == "maya"

    await real_dm.cog.on_message(_typed("hello maya", 102))
    assert _agents_used(real_dm) == ["ag_private_0", "ag_maya"]


class _Running:
    """A reply under way, stopped at the model until `finish`."""

    def __init__(self, real_dm):
        self.started, self.finish = asyncio.Event(), asyncio.Event()
        self._real_dm = real_dm
        real_dm.provider.on_stream = self._pause

    async def _pause(self):
        self._real_dm.provider.on_stream = None  # only the first reply waits
        self.started.set()
        await self.finish.wait()


@pytest.mark.parametrize("steered", [False, True])
async def test_a_pick_during_a_reply_stops_it_and_asks_the_new_agent_once(real_dm, steered):
    cog = real_dm.cog
    await _talking(real_dm)
    await _wait_for_more(real_dm, "1")
    before = await active(real_dm)
    running = _Running(real_dm)
    one, two = _typed("a question", 101), _typed("and a detail", 102)
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        tasks.create_task(cog.on_message(one))
        await running.started.wait()
        if steered:
            # What a self-hosted backend answers for a message it took into the reply.
            reply = cog._bursts._open[(999, 555)].reply
            reply.open(reply.session, AsyncMock(return_value="processed"), AsyncMock())
        await cog.on_message(two)
        panel = shown(await press_change(cog, one.channel))
        click = await pick(panel, "maya", one.channel)
    after = await active(real_dm)
    assert after.scope_id != before.scope_id
    click.delete_original_response.assert_awaited_once()
    assert len(_cards(one)) == 1 and is_card_named(one, "maya")
    prompts = [prompt for prompt in model_prompts(real_dm.provider) if "a question" in prompt]
    assert len(prompts) == 2, "asked of each agent once"
    asked = [entry["text"] for entry in after.history if entry["role"] == "user"]
    assert asked == (["a question\n\nand a detail"] if steered else ["a question", "and a detail"])
    assert not after.context and "original private question" not in prompts[-1]
    assert _agents_used(real_dm) == ["ag_private_0", "ag_maya"]
    assert not any("wasn't sent" in (sent_text(c) or "") for c in one.channel.send.await_args_list)


async def test_messages_held_for_a_first_pick_follow_a_later_change(real_dm):
    """The server was just picked, its first reply runs, and Change moves it once more."""
    cog = real_dm.cog
    await _second_server(real_dm)
    one, two = _typed("a question", 101), _typed("yes", 102)  # "yes" is its own turn
    running = _Running(real_dm)
    async with hang_limit("the DM turn"):
        task = await until_offered(cog, one)
        await cog.on_message(two)
        await selector(one).choose(interaction(), str(real_dm.tenants[1].id))
        await running.started.wait()
        panel = shown(await press_change(cog, one.channel))
        await pick(panel, f"maya in {FIRST}", one.channel)
        await task
    after = await active(real_dm)
    assert after.tenant_id == real_dm.tenants[0].id
    assert [e["text"] for e in after.history if e["role"] == "user"] == ["a question", "yes"]
    assert _agents_used(real_dm) == ["ag_private_1", "ag_maya"]


async def test_a_refused_pick_leaves_the_reply_running(real_dm):
    cog = real_dm.cog
    await _talking(real_dm)
    before = await active(real_dm)
    running, msg = _Running(real_dm), _typed("a question", 101)
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        tasks.create_task(cog.on_message(msg))
        await running.started.wait()
        panel = shown(await press_change(cog, msg.channel))
        await _route_everyone(real_dm, "daimon", locked=True)
        click = await pick(panel, "maya", msg.channel)
        assert "maya can't answer your DMs right now." in sent_text(
            click.edit_original_response.await_args
        )
        running.finish.set()
    assert answers(msg) == ["private answer"]
    assert (await active(real_dm)).scope_id == before.scope_id
    assert len(model_prompts(real_dm.provider)) == 2


async def test_a_pick_while_the_reply_waits_for_a_slot_asks_only_the_new_agent(real_dm):
    cog, queue = real_dm.cog, real_dm.cog.bot.turn_queue
    await _talking(real_dm)
    others = [queue.admit(uuid.uuid4(), cap=1) for _ in range(2)]  # every slot is taken
    msg = _typed("a question", 101)
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        panel = shown(await press_change(cog, msg.channel))
        tasks.create_task(cog.on_message(msg))
        while (999, 555) not in cog._stops:
            await asyncio.sleep(0)
        picking = tasks.create_task(pick(panel, "maya", msg.channel))
        while not is_card_named(msg, "maya"):
            await asyncio.sleep(0)
        for ticket in others:
            ticket.release()
        await picking
    assert answers(msg) == ["private answer"]
    assert len(msg.channel.send.await_args_list) == 3, "the card, the turn's own and the answer"
    assert len([p for p in model_prompts(real_dm.provider) if "a question" in p]) == 1
    assert _agents_used(real_dm) == ["ag_private_0", "ag_maya"]


async def test_a_pick_stops_queued_work_and_never_asks_it_again(real_dm):
    """Work that goes on by itself belongs to the agent that queued it."""
    cog = real_dm.cog
    msg = await _talking(real_dm)
    before, running = await active(real_dm), _Running(real_dm)
    person = SimpleNamespace(id=999, create_dm=AsyncMock(return_value=msg.channel))
    cog.bot.get_user = lambda _id: person
    row = TaskContinuationRow(
        id=uuid.uuid4(),
        tenant_id=before.tenant_id,
        platform="discord",
        thread_id=before.scope_id,
        parent_channel_id=before.channel_id,
        requester_account_id=before.account_id,
        requester_external_user_id="999",
        target_ma_agent_id="ag_private_0",
        target_name="daimon",
        requested_work="the report",
        reason="github_access_ready",
        status="claimed",
        skip_reason=None,
        idempotency_key=uuid.uuid4(),
        created_at=datetime.now(UTC),
        claimed_at=datetime.now(UTC),
        delivered_at=None,
    )
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        tasks.create_task(cog.go_on(row, before, "go on with the report"))
        await running.started.wait()
        panel = shown(await press_change(cog, msg.channel))
        await pick(panel, "maya", msg.channel)
    after = await active(real_dm)
    assert await answering(real_dm.factory) == "maya" and after.history == []
    assert _agents_used(real_dm) == ["ag_private_0"], "the new agent is asked nothing"


async def test_a_pick_does_not_ask_again_what_the_person_stopped(real_dm):
    cog = real_dm.cog
    await _talking(real_dm)
    msg, running = _typed("a question", 101), _Running(real_dm)
    posted, release = _pause_after_the_answer(msg.channel)
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        tasks.create_task(cog.on_message(msg))
        await running.started.wait()
        cog._stops[(999, 555)].set()  # what the Stop button does
        await posted.wait()
        panel = shown(await press_change(cog, msg.channel))
        picking = tasks.create_task(pick(panel, "maya", msg.channel))
        while (999, 555) not in cog._moves:
            await asyncio.sleep(0)
        release.set()
        await picking
    assert await answering(real_dm.factory) == "maya"
    assert _agents_used(real_dm) == ["ag_private_0"]


def _pause_after_the_answer(channel):
    """Hold the turn open once its answer is posted: (it is posted, let it go on)."""
    posted, release = asyncio.Event(), asyncio.Event()

    class Typing:
        async def __aenter__(self):
            pass

        async def __aexit__(self, *_):
            posted.set()
            await release.wait()

    channel.typing = Typing
    return posted, release


async def test_a_finished_reply_is_not_asked_again(real_dm):
    cog = real_dm.cog
    await _talking(real_dm)
    before, msg = await active(real_dm), _typed("a question", 101)
    posted, release = _pause_after_the_answer(msg.channel)
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        tasks.create_task(cog.on_message(msg))
        await posted.wait()
        panel = shown(await press_change(cog, msg.channel))
        picking = tasks.create_task(pick(panel, "maya", msg.channel))
        while (999, 555) not in cog._moves:
            await asyncio.sleep(0)
        release.set()
        await picking
    assert (await active(real_dm)).scope_id != before.scope_id
    assert await answering(real_dm.factory) == "maya"
    assert len(model_prompts(real_dm.provider)) == 2 and answers(msg) == ["private answer"]


async def test_a_switch_that_fails_after_the_stop_says_the_message_was_not_sent(real_dm):
    cog = real_dm.cog
    await _talking(real_dm)
    before, msg = await active(real_dm), _typed("a question", 101)
    running = _Running(real_dm)
    posted, release = _pause_after_the_answer(msg.channel)
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        tasks.create_task(cog.on_message(msg))
        await running.started.wait()
        panel = shown(await press_change(cog, msg.channel))
        picking = tasks.create_task(pick(panel, "maya", msg.channel))
        await posted.wait()
        # Access changes between the check and the switch: `start_cold_dm` still decides.
        await _route_everyone(real_dm, "daimon", locked=True)
        release.set()
        click = await picking
    assert (await active(real_dm)).scope_id == before.scope_id
    assert sent_text(click.edit_original_response.await_args)
    assert sent_text(msg.channel.send.await_args) == module._DROPPED_NOTICE
    assert not answers(msg)


async def test_changing_twice_is_never_refused_and_a_flood_is_answered(real_dm):
    msg = await _talking(real_dm)  # the first message takes one of the three
    for label in ("maya", "daimon"):
        panel = shown(await press_change(real_dm.cog, msg.channel))
        await pick(panel, label, msg.channel)
        assert is_card(msg.channel.send.await_args, label)
    refused = await press_change(real_dm.cog, msg.channel)
    assert sent_text(refused.edit_original_response.await_args) == module._TOO_FAST_NOTICE


async def test_an_expired_panel_does_not_look_alive(real_dm):
    msg = await _talking(real_dm)
    press = await press_change(real_dm.cog, msg.channel)
    await shown(press).on_timeout()
    assert "expired" in sent_text(press.edit_original_response.await_args)
    assert not any(isinstance(i, discord.ui.Select) for i in shown(press).walk_children())


@pytest.mark.parametrize("servers", [1, 2])
async def test_dm_me_names_who_answers_only_to_someone_with_several_servers(real_dm, servers):
    if servers == 2:
        await _second_server(real_dm)
    tenant = real_dm.tenants[0]
    dm = message().channel
    member = MagicMock(spec=discord.Member)
    member.id = 999
    member.guild_permissions = discord.Permissions.none()
    member.create_dm = AsyncMock(return_value=dm)
    guild = MagicMock(spec=discord.Guild)
    guild.id, guild.owner_id = int(tenant.external_id), 1
    guild.fetch_member = AsyncMock(return_value=member)
    room = MagicMock(spec=discord.TextChannel)
    room.id = 123

    async def history(**_kwargs):
        for nothing in ():
            yield nothing

    room.history = history
    run = MagicMock()
    run.client, run.guild, run.guild_id = real_dm.cog.bot, guild, guild.id
    run.channel, run.channel_id, run.user = room, room.id, member
    run.response.defer, run.followup.send = AsyncMock(), AsyncMock()
    await real_dm.cog.dm.callback(real_dm.cog, run, "move")
    source = f"https://discord.com/channels/{guild.id}/123"
    notice = sent_text(dm.send.await_args)
    if servers == 2:
        assert notice == (
            f"You're talking to **daimon** in **{FIRST}**\n-# Continuing from {source}"
        )
    else:
        assert notice.startswith(f"Continuing from {source}.") and "daimon" not in notice
    assert sent_text(run.followup.send.await_args) == "Ready in your DMs."


def is_card_named(msg, agent):
    return any(is_card(call, agent) for call in msg.channel.send.await_args_list)


async def test_marking_the_card_touches_only_its_conversation(real_dm):
    await _talking(real_dm)
    row, at = await active(real_dm), datetime(2026, 1, 2, tzinfo=UTC)
    async with real_dm.factory.begin() as session:
        await mark_card_shown(
            session, conversation=row.model_copy(update={"scope_id": "dm:replaced"}), at=at
        )
    assert (await active(real_dm)).card_shown_at == row.card_shown_at
