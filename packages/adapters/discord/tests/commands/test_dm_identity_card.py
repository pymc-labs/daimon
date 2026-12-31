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
from daimon.adapters.discord.commands.cold_dm_views import (
    AgentPicker,
    ChangeButton,
    LeftPicker,
    identity_card,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import AgentRef
from daimon.core.dm_access import DmAgent
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.membership import Membership
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.direct_messages import mark_card_shown, set_dm_agent_name, set_dm_enabled
from daimon.core.stores.dm_access import add_rule
from daimon.core.stores.domain import FeatureTarget, TaskContinuationRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.db import statements
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent
from discord.ui.view import ViewStore
from sqlalchemy import text as sql_text

from .test_cold_direct_messages import (
    COMMAND,
    _AnsweredCard,  # pyright: ignore[reportPrivateUsage]
    answer_question,
    answering,
    card_message,
    command,
    conversation,
    dropdown,
    interaction,
    is_card,
    labels,
    message,
    pick,
    press_button,
    press_change,
    press_new,
    private_reply,
    selector,
    sent_text,
    setup,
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


async def _no_default(real_dm, index):
    """Leave a server with no default agent, so nothing there starts a DM by itself."""
    async with real_dm.factory.begin() as session:
        await set_dm_agent_name(session, tenant_id=real_dm.tenants[index].id, agent_name=None)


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
    asked = command(msg.channel)
    await real_dm.cog.dm_settings.callback(real_dm.cog, asked)
    assert msg.channel.screen.said(COMMAND) == [
        f"You're talking to **maya** in **{FIRST}**\n-# Switching starts a new conversation."
    ]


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
        ("unrouted", [f"daimon in {FIRST}", f"daimon in {SECOND}", f"maya in {FIRST}"]),
        ("routed", [f"daimon in {FIRST}", f"daimon in {SECOND}", f"maya in {FIRST}"]),
        ("locked", [f"daimon in {SECOND}", f"maya in {FIRST}"]),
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
    panel = shown(press)
    assert labels(panel) == offered
    several = access in ("unrouted", "routed", "locked")
    assert [o.description for o in dropdown(panel).options] == [
        {
            f"daimon in {FIRST}": f"Talking now, in {FIRST}",
            f"daimon in {SECOND}": f"Default agent in {SECOND}",
            f"maya in {FIRST}": f"In {FIRST}",
            "daimon": "Talking now",
            "maya": None,
        }[label]
        for label in offered
    ]
    servers = [i for i in panel.walk_children() if getattr(i, "custom_id", "") == "dmp:server"]
    assert bool(servers) is several, "one server has nothing to choose between"
    if several:
        assert [(o.label, o.description, o.default) for o in servers[0].options] == [
            ("All servers", None, True),
            (FIRST, "Default agent: daimon" if access != "locked" else "No default agent", False),
            (SECOND, "Default agent: daimon", False),
        ]
    msg.channel.send.assert_not_awaited()  # looking tells nobody
    press.followup.send.assert_not_awaited()


async def test_change_reads_the_same_however_many_agents_there_are(real_dm, db_engine):
    """One listing for every server, and no read for each agent."""
    msg = await _talking(real_dm)
    costs = []
    for step in ("one server", "two servers", "forty more agents"):
        if step == "two servers":
            await _second_server(real_dm)
        elif step == "forty more agents":
            for n in range(40):
                real_dm.provider.add(
                    ma_agent(id=f"ag_{n}", name=f"extra-{n}", tenant_id=real_dm.tenants[0].id)
                )
        real_dm.cog._buckets.clear()  # not what this counts
        listed = real_dm.provider.listings
        with statements(db_engine) as sent:
            form = shown(await press_change(real_dm.cog, msg.channel))
        assert real_dm.provider.listings - listed == 1, step
        costs.append(len(sent))
        await press_button(form, "dmp:cancel", msg.channel)
    assert len(form.rows) == 43
    assert costs[2] == costs[1], "forty more agents cost no further read"
    assert costs[1] <= 2 * costs[0], "each server costs a fixed few"


async def test_change_works_after_a_restart(real_dm):
    """Only the button's class is registered, and the card names no conversation."""
    msg = await _talking(real_dm)
    restarted = module.DirectMessageCog(real_dm.cog.bot)
    real_dm.cog.bot.get_cog = lambda _name: restarted
    store = ViewStore(MagicMock())
    store.add_dynamic_items(ChangeButton)
    press = interaction(channel=msg.channel, client=real_dm.cog.bot)
    press.message = card_message(888, identity_card("daimon", FIRST))
    press.data = {"component_type": 2, "custom_id": "dmc:change"}
    store.dispatch_view(2, "dmc:change", press)
    async with hang_limit("the form"):
        while not isinstance(press.channel.screen.edits[-1:] and shown(press), AgentPicker):
            await asyncio.sleep(0)
    assert labels(shown(press)) == ["daimon", "maya"]
    await restarted.cog_unload()


async def test_change_turns_its_own_message_into_the_form(real_dm):
    """The message shows at once that it is opening, and nothing is posted."""
    msg = await _talking(real_dm)
    sent = msg.channel.send.await_count
    await press_change(real_dm.cog, msg.channel)
    opening, form = (view for _, view in msg.channel.screen.edits)
    (button,) = (i for i in opening.walk_children() if isinstance(i, discord.ui.Button))
    assert (button.label, button.disabled) == ("Opening…", True)
    assert isinstance(form, AgentPicker)
    assert msg.channel.send.await_count == sent


async def test_the_agents_talked_to_last_come_before_the_rest(real_dm):
    for name in ("anna", "zoe"):
        real_dm.provider.add(ma_agent(id=f"ag_{name}", name=name, tenant_id=real_dm.tenants[0].id))
    msg = await _talking(real_dm)
    await pick(shown(await press_change(real_dm.cog, msg.channel)), "zoe", msg.channel)
    await real_dm.cog.on_message(_typed("hello there", 102))
    await pick(shown(await press_change(real_dm.cog, msg.channel)), "maya", msg.channel)
    real_dm.cog._buckets.clear()  # as after a minute
    form = shown(await press_change(real_dm.cog, msg.channel))
    assert labels(form) == ["maya", "daimon", "zoe", "anna"]


async def test_opening_a_second_form_turns_the_first_back_into_the_card(real_dm):
    msg = await _talking(real_dm)
    older = shown(await press_change(real_dm.cog, msg.channel, 700))
    newer = shown(await press_change(real_dm.cog, msg.channel, 701))
    assert older.is_finished() and is_card(msg.channel.screen.view(700), "daimon")
    await pick(newer, "maya", msg.channel)
    assert is_card(msg.channel.screen.view(701), "maya")
    # The first card still says "daimon": pressed, it acts on who answers now.
    real_dm.cog._buckets.clear()  # as after a minute
    form = shown(await press_change(real_dm.cog, msg.channel, 700))
    assert msg.channel.screen.said(700)[-1].startswith("You're talking to **maya**")
    await press_button(form, "dmp:cancel", msg.channel)
    assert is_card(msg.channel.screen.view(700), "maya")


async def test_a_form_left_by_a_crash_opens_afresh(real_dm):
    msg = await _talking(real_dm)
    left = shown(await press_change(real_dm.cog, msg.channel))
    real_dm.cog._forms.clear()  # that process is gone
    store = ViewStore(MagicMock())
    store.add_view(LeftPicker())
    assert {
        item.custom_id for item in left.walk_children() if getattr(item, "custom_id", None)
    } <= {custom_id for _, custom_id in store._views[None]}
    press = interaction(channel=msg.channel, client=real_dm.cog.bot)
    press.message = card_message(888, left)
    press.data = {"component_type": 3, "custom_id": "dmp:agent", "values": ["0"]}
    store.dispatch_view(3, "dmp:agent", press)
    async with hang_limit("the form"):
        while shown(press) is left or not isinstance(shown(press), AgentPicker):
            await asyncio.sleep(0)
    await pick(shown(press), "maya", msg.channel)
    assert is_card(msg.channel.screen.view(), "maya")


async def test_a_pick_while_idle_starts_the_agent_and_new_keeps_it(real_dm):
    msg = await _talking(real_dm)
    before = await active(real_dm)
    panel = shown(await press_change(real_dm.cog, msg.channel))
    sent = msg.channel.send.await_count
    await pick(panel, "maya", msg.channel)
    assert msg.channel.screen.said()[-2:] == [
        f"Switching to **maya** in **{FIRST}**…",
        f"You're talking to **maya** in **{FIRST}**",
    ]
    assert is_card(msg.channel.screen.view(), "maya"), "one server, and still the card"
    assert msg.channel.send.await_count == sent, "no second message"
    picked = await active(real_dm)
    assert picked.scope_id != before.scope_id and picked.history == []
    assert len(real_dm.provider.submissions) == 1, "nothing is asked again"

    await real_dm.cog.new.callback(real_dm.cog, command(msg.channel))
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


@pytest.mark.parametrize("next_name", ["DAIMON", "changed"], ids=["same-case", "renamed"])
async def test_real_private_ingress_compares_the_admitted_answer_name(real_dm, next_name):
    """The real DM turn records its name before a steer-capable reply takes another message."""
    await _talking(real_dm)
    await _wait_for_more(real_dm, "0.01")
    running = _Running(real_dm)
    one, two = _typed("first question", 101), _typed("second detail", 102)
    marked = asyncio.Event()
    two.add_reaction.side_effect = lambda _mark: marked.set()
    async with hang_limit("the running DM reply"), asyncio.TaskGroup() as tasks:
        tasks.create_task(real_dm.cog.on_message(one))
        await running.started.wait()
        burst = real_dm.cog._bursts._open[(999, 555)]
        assert burst.answer_identity is not None
        assert burst.answer_identity.agent_name == "daimon", "real admission recorded its name"
        reply = burst.reply
        assert reply is not None
        reply.open(reply.session, AsyncMock(return_value="processed"), AsyncMock())

        async def name_binding(name: str) -> None:
            identity = burst.answer_identity
            assert identity is not None
            async with real_dm.factory.begin() as session:
                result = await session.execute(
                    sql_text(
                        "UPDATE thread_agent_bindings SET responder_name = :name "
                        "WHERE tenant_id = :tenant AND platform = 'discord' "
                        "AND parent_channel_id = :channel AND thread_id = :scope"
                    ),
                    {
                        "name": name,
                        "tenant": identity.tenant_id,
                        "channel": identity.channel_id,
                        "scope": identity.scope_id,
                    },
                )
                assert result.rowcount == 1

        await name_binding(next_name)
        try:
            tasks.create_task(real_dm.cog.on_message(two))
            await marked.wait()
            assert (str(two.id) in reply._offers) is (next_name == "DAIMON")
        finally:
            await name_binding("daimon")
            running.finish.set()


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
        await pick(panel, "maya", one.channel)
    after = await active(real_dm)
    assert after.scope_id != before.scope_id
    assert is_card_named(one, "maya") and not _cards(one), "in the form's place"
    prompts = [prompt for prompt in model_prompts(real_dm.provider) if "a question" in prompt]
    assert len(prompts) == 2, "asked of each agent once"
    asked = [entry["text"] for entry in after.history if entry["role"] == "user"]
    assert asked == (["a question\n\nand a detail"] if steered else ["a question", "and a detail"])
    assert not after.context and "original private question" not in prompts[-1]
    assert _agents_used(real_dm) == ["ag_private_0", "ag_maya"]
    assert not any(
        "wasn't answered" in (sent_text(c) or "") for c in one.channel.send.await_args_list
    )


async def test_messages_held_for_a_first_pick_follow_a_later_change(real_dm):
    """The server was just picked, its first reply runs, and Change moves it once more."""
    cog = real_dm.cog
    await _second_server(real_dm)
    one, two = _typed("a question", 101), _typed("yes", 102)  # "yes" is its own turn
    running = _Running(real_dm)
    async with hang_limit("the DM turn"):
        task = await until_offered(cog, one)
        await cog.on_message(two)
        await answer_question(selector(one), real_dm.tenants[1])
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
        await pick(panel, "maya", msg.channel)
        assert msg.channel.screen.said()[-1] == (
            f"**maya** in **{FIRST}** can't answer your DMs right now.\n\n{module._CHANGE_AGAIN}"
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
        tasks.create_task(cog.on_message(msg))
        while (999, 555) not in cog._stops:
            await asyncio.sleep(0)
        panel = shown(await press_change(cog, msg.channel))
        picking = tasks.create_task(pick(panel, "maya", msg.channel))
        while not is_card_named(msg, "maya"):
            await asyncio.sleep(0)
        for ticket in others:
            ticket.release()
        await picking
    assert answers(msg) == ["private answer"]
    assert len(msg.channel.send.await_args_list) == 2, "the turn's own card and the answer"
    assert len([p for p in model_prompts(real_dm.provider) if "a question" in p]) == 1
    assert _agents_used(real_dm) == ["ag_private_0", "ag_maya"]


def _queued_work(conversation):
    """Work that goes on by itself in this DM."""
    return TaskContinuationRow(
        id=uuid.uuid4(),
        tenant_id=conversation.tenant_id,
        platform="discord",
        thread_id=conversation.scope_id,
        parent_channel_id=conversation.channel_id,
        requester_account_id=conversation.account_id,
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


async def test_a_pick_stops_queued_work_and_never_asks_it_again(real_dm):
    """Work that goes on by itself belongs to the agent that queued it."""
    cog = real_dm.cog
    msg = await _talking(real_dm)
    before, running = await active(real_dm), _Running(real_dm)
    person = SimpleNamespace(id=999, create_dm=AsyncMock(return_value=msg.channel))
    cog.bot.get_user = lambda _id: person
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        tasks.create_task(cog.go_on(_queued_work(before), before, "go on with the report"))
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


@pytest.mark.parametrize("shown_on_card", [True, False])
async def test_a_switch_that_fails_after_the_stop_says_the_message_was_not_sent(
    real_dm, shown_on_card
):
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
        if not shown_on_card:
            msg.channel.screen.refuse = discord.HTTPException(MagicMock(status=503), "no")
        release.set()
        await picking
    assert (await active(real_dm)).scope_id == before.scope_id
    assert not is_card_named(msg, "maya")
    if shown_on_card:  # the card that was pressed says both; nothing else is posted
        assert any(isinstance(i, ChangeButton) for i in msg.channel.screen.view().walk_children())
        assert msg.channel.screen.said()[-1].endswith(module._DROPPED_NOTICE)
    posted_too = [sent_text(c) == module._DROPPED_NOTICE for c in msg.channel.send.await_args_list]
    assert any(posted_too) != shown_on_card
    assert not answers(msg)


async def test_changing_twice_is_never_refused_and_a_flood_is_answered(real_dm):
    msg = await _talking(real_dm)  # the first message takes one of the three
    for label in ("maya", "daimon"):
        panel = shown(await press_change(real_dm.cog, msg.channel))
        await pick(panel, label, msg.channel)
        assert is_card(msg.channel.screen.view(), label)
    refused = await press_change(real_dm.cog, msg.channel)
    card, told = msg.channel.screen.said()[-2:]
    assert told == f"{card}\n{module._TOO_FAST_NOTICE}"
    refused.response.send_message.assert_not_awaited()


@pytest.mark.parametrize("how", ["cancel", "quiet", "message", "current", "shutdown"])
async def test_a_form_that_is_left_turns_back_into_the_card(real_dm, how):
    msg = await _talking(real_dm)
    before = await active(real_dm)
    form = shown(await press_change(real_dm.cog, msg.channel))
    assert form.timeout == 300
    if how == "cancel":
        await press_button(form, "dmp:cancel", msg.channel)
    elif how == "quiet":
        await form.on_timeout()
    elif how == "current":
        await pick(form, "daimon", msg.channel)
    elif how == "shutdown":
        await real_dm.cog.on_drain()
    else:
        await real_dm.cog.on_message(_typed("one more thing", 102))
        await asyncio.gather(*real_dm.cog._closing)
        assert len(model_prompts(real_dm.provider)) == 2, "answered by the agent they talk to"
    assert is_card(msg.channel.screen.view(), "daimon")
    assert form.is_finished() and not real_dm.cog._forms
    assert (await active(real_dm)).scope_id == before.scope_id


async def run_dm_me(real_dm, dm):
    """Run /dm-me in the first server's channel 123, moving the chat to `dm`."""
    tenant = real_dm.tenants[0]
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
    return run


@pytest.mark.parametrize("servers", [1, 2])
async def test_dm_me_names_who_answers_only_to_someone_with_several_servers(real_dm, servers):
    if servers == 2:
        await _second_server(real_dm)
    dm = message().channel
    run = await run_dm_me(real_dm, dm)
    source = f"https://discord.com/channels/{run.guild_id}/123"
    notice = sent_text(dm.send.await_args)
    if servers == 2:
        assert notice == (
            f"You're talking to **daimon** in **{FIRST}**\n-# Continuing from {source}"
        )
    else:
        assert notice.startswith(f"Continuing from {source}\n") and "daimon" not in notice
    assert sent_text(run.followup.send.await_args) == "Ready in your DMs."


def is_card_named(msg, agent):
    return any(is_card(view, agent) for _, view in msg.channel.screen.edits)


async def test_marking_the_card_touches_only_its_conversation(real_dm):
    await _talking(real_dm)
    row, at = await active(real_dm), datetime(2026, 1, 2, tzinfo=UTC)
    async with real_dm.factory.begin() as session:
        await mark_card_shown(
            session, conversation=row.model_copy(update={"scope_id": "dm:replaced"}), at=at
        )
    assert (await active(real_dm)).card_shown_at == row.card_shown_at


KEY = (999, 555)


async def _answer_the_held_pick(real_dm, first, task):
    await answer_question(selector(first), real_dm.tenants[1])
    await task
    assert answers(first) == ["private answer"], "the held message is answered"


async def test_a_switch_made_while_the_first_question_is_open_is_refused(real_dm):
    """Messages wait for that answer: a conversation started past it never answers them."""
    cog, first = real_dm.cog, _typed("a question", 101)
    await _second_server(real_dm)
    async with hang_limit("the DM turn"):
        form = shown(await press_change(cog, first.channel, 700))
        task = await until_offered(cog, first)
        late = interaction(700, channel=first.channel)
        assert not await form.interaction_check(late), "the message closed that form"
        late.response.defer.assert_awaited_once_with()
        press = await press_change(cog, first.channel, 700)
        assert module._PICK_FIRST_NOTICE in first.channel.screen.said(700)[-1]
        press.response.send_message.assert_not_awaited()
        assert await active(real_dm) is None
        await _answer_the_held_pick(real_dm, first, task)


async def test_a_pick_waiting_for_the_lock_while_the_first_question_opens_is_refused(real_dm):
    cog, first = real_dm.cog, _typed("a question", 101)
    await _second_server(real_dm)
    form = shown(await press_change(cog, first.channel, 700))
    pressed, answered, looking, release = (asyncio.Event() for _ in range(4))

    async def membership(_tenant, workspace, _user):
        if workspace == real_dm.tenants[1].external_id:
            looking.set()  # the first message holds the lock while it asks
            await release.wait()
        return Membership(is_member=True, role_ids=("123",))

    async def slowly(**_kwargs):
        pressed.set()
        await answered.wait()

    click = interaction(700, channel=first.channel)
    click.response.edit_message.side_effect = slowly
    maya = next(row for row in form.rows if (row.agent, row.server) == ("maya", FIRST))
    real_dm.fetch.side_effect = membership
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        picking = tasks.create_task(form._pick(click, maya))
        await pressed.wait()
        task = tasks.create_task(cog.on_message(first))
        await looking.wait()
        answered.set()
        while KEY not in cog._moves:  # the pick is admitted and waits for the lock
            await asyncio.sleep(0)
        release.set()
        await picking
        assert first.channel.screen.said(700)[-1] == module._PICK_FIRST_NOTICE
        assert await active(real_dm) is None
        await _answer_the_held_pick(real_dm, first, task)


async def test_a_server_that_holds_the_person_out_is_neither_offered_nor_counted(real_dm):
    """With `audience_hold` on, someone with no internal role gets no DM answer there."""
    await _second_server(real_dm)
    async with real_dm.factory.begin() as session:
        policy = TenantAccessPolicy(internal_role_ids=("999000",))
        await set_access_policy(session, tenant_id=real_dm.tenants[1].id, policy=policy)
        await set_feature_value(
            session,
            tenant_id=real_dm.tenants[1].id,
            target=FeatureTarget("workspace"),
            key="audience_hold",
            value="on",
            set_by=None,
            surface="chat",
        )
    msg = await _talking(real_dm)
    assert labels(shown(await press_change(real_dm.cog, msg.channel))) == ["daimon", "maya"]
    assert not await real_dm.cog._has_another_server(999, real_dm.tenants[0].id)


@pytest.mark.parametrize("membership", [Membership(is_member=False), Membership(is_member=None)])
async def test_dm_settings_names_nobody_once_the_server_cannot_be_asked(real_dm, membership):
    msg = await _talking(real_dm)
    before = (await active(real_dm)).card_shown_at
    real_dm.fetch.side_effect = lambda *_args: membership
    asked = command(msg.channel)
    await real_dm.cog.dm_settings.callback(real_dm.cog, asked)
    notice = msg.channel.screen.said(COMMAND)[-1]
    assert "daimon" not in notice and FIRST not in notice
    assert "Press Change" in notice, "it ends with a next step"
    assert any(isinstance(i, ChangeButton) for i in shown(asked).walk_children())
    assert (await active(real_dm)).card_shown_at == before


async def test_dm_settings_names_who_answers_where_no_new_chat_could_start(real_dm):
    """As in a chat moved by /dm-me in a server with no default agent."""
    msg = await _talking(real_dm)
    await _no_default(real_dm, 0)
    asked = command(msg.channel)
    await real_dm.cog.dm_settings.callback(real_dm.cog, asked)
    assert msg.channel.screen.said(COMMAND)[-1].startswith("You're talking to **daimon**")


async def test_someone_who_left_the_server_that_answers_them_can_change_to_another(real_dm):
    msg = await _talking(real_dm)
    await _second_server(real_dm)
    left = real_dm.tenants[0].external_id
    real_dm.fetch.side_effect = lambda _tenant, workspace, _user: Membership(
        is_member=workspace != left, role_ids=("123",)
    )
    panel = shown(await press_change(real_dm.cog, msg.channel))
    offered = f"daimon in {SECOND}"
    assert labels(panel) == [offered], "the one server offered is not the one they are in"
    await pick(panel, offered, msg.channel)
    assert (await active(real_dm)).tenant_id == real_dm.tenants[1].id


@pytest.mark.parametrize("without_default", [0, 1])
async def test_change_offers_a_server_with_no_default_agent(real_dm, without_default):
    """Whether the person is in that server now or wants to go there."""
    msg = await _talking(real_dm)
    await _second_server(real_dm)
    await _no_default(real_dm, without_default)
    panel = shown(await press_change(real_dm.cog, msg.channel))
    assert labels(panel) == [f"daimon in {FIRST}", f"daimon in {SECOND}", f"maya in {FIRST}"]
    about = [option.description for option in dropdown(panel, "dmp:server").options[1:]]
    assert about == [
        "No default agent" if at == without_default else "Default agent: daimon" for at in (0, 1)
    ]
    await pick(panel, f"daimon in {SECOND}", msg.channel)
    assert (await active(real_dm)).tenant_id == real_dm.tenants[1].id
    await real_dm.cog.on_message(_typed("hello there", 102))
    assert _agents_used(real_dm) == ["ag_private_0", "ag_private_1"]


async def test_new_keeps_the_agent_in_a_server_with_no_default(real_dm):
    msg = await _talking(real_dm)
    await _no_default(real_dm, 0)
    before = await active(real_dm)
    await real_dm.cog.new.callback(real_dm.cog, command(msg.channel))
    after = await active(real_dm)
    assert after.scope_id != before.scope_id and after.tenant_id == before.tenant_id
    assert await answering(real_dm.factory) == "daimon"


@pytest.mark.parametrize("default", ["none", "refuses"])
async def test_a_first_dm_names_who_answers_when_another_server_starts_none(real_dm, default):
    """The first server starts nothing by itself, but Change offers its agent maya."""
    await _second_server(real_dm)
    if default == "none":
        await _no_default(real_dm, 0)
    else:
        async with real_dm.factory.begin() as session:
            await set_feature_value(
                session,
                tenant_id=real_dm.tenants[0].id,
                target=FeatureTarget("agent", agent_id="ag_private_0"),
                key="direct_messages",
                value="off",
                set_by=None,
                surface="chat",
            )
    msg = await _talking(real_dm)
    assert _cards(msg) == [f"You're talking to **daimon** in **{SECOND}**"]
    assert answers(msg) == ["private answer"], "and it is answered without being asked where"


@pytest.mark.parametrize("listing", ["fails", "slow"])
async def test_a_first_dm_is_answered_whatever_the_other_server_does(real_dm, monkeypatch, listing):
    monkeypatch.setattr(module, "_REMIND_SECONDS", 0.05)
    await _second_server(real_dm)
    await _no_default(real_dm, 1)
    answer_late, list_agents = asyncio.Event(), module.list_dm_agents

    async def listed(session, **kwargs):
        if listing == "fails":
            raise MAResolverMissError("agents unavailable")
        await answer_late.wait()
        return await list_agents(session, **kwargs)

    monkeypatch.setattr(module, "list_dm_agents", listed)
    async with hang_limit("the first answer"):
        msg = await _talking(real_dm)
    assert answers(msg) == ["private answer"] and not _cards(msg)
    if listing == "slow":
        (card,) = real_dm.cog._cards_due.values()
        answer_late.set()
        async with hang_limit("the card"):
            await card
        assert _cards(msg) == [f"You're talking to **daimon** in **{FIRST}**"]


@pytest.mark.parametrize("servers", [1, 2])
async def test_the_first_question_becomes_the_card(real_dm, servers):
    await _route_everyone(real_dm, None)
    async with (
        real_dm.factory.begin() as session
    ):  # no default: the first server offers both agents
        await set_dm_agent_name(session, tenant_id=real_dm.tenants[0].id, agent_name=None)
    if servers == 2:
        await _second_server(real_dm)
    first = _typed("a question", 101)
    task = await until_offered(real_dm.cog, first)
    await answer_question(selector(first), real_dm.tenants[0], "maya")
    await task
    assert is_card(first.channel.screen.view(), "maya") and not _cards(first)
    assert answers(first) == ["private answer"]


async def _back_with_a_slow_second_server(real_dm, monkeypatch):
    """A reply after a long quiet spell, sent while the second server is still being asked."""
    monkeypatch.setattr(module, "_REMIND_SECONDS", 0.05)
    await _talking(real_dm)
    await _second_server(real_dm)
    answer_late = asyncio.Event()

    async def membership(_tenant, workspace, _user):
        if workspace == real_dm.tenants[1].external_id:
            await answer_late.wait()
        return Membership(is_member=True, role_ids=("123",))

    real_dm.fetch.side_effect = membership
    back = datetime.now(UTC) + timedelta(hours=25)
    returning = _typed("back again", discord.utils.time_snowflake(back))
    async with hang_limit("the reply"):
        await real_dm.cog.on_message(returning)
    assert not _cards(returning) and answers(returning) == ["private answer"]
    return returning, answer_late


async def test_a_slow_server_delays_the_reminder_and_not_the_reply(real_dm, monkeypatch):
    returning, answer_late = await _back_with_a_slow_second_server(real_dm, monkeypatch)
    (reminder,) = real_dm.cog._cards_due.values()
    before = (await active(real_dm)).model_copy(update={"recent_message_ids": []})
    await real_dm.cog._remind(returning, before)  # sent again, after a refused turn
    waiting = {reminder, *real_dm.cog._cards_due.values()}
    answer_late.set()
    async with hang_limit("the reminder"):
        await asyncio.wait(waiting)
    assert _cards(returning) == [f"You're talking to **daimon** in **{FIRST}**"], "once"
    assert (await active(real_dm)).card_shown_at == discord.utils.snowflake_time(returning.id)


@pytest.mark.parametrize("meanwhile", ["new", "unload"])
async def test_a_late_reminder_is_not_posted_once_it_is_out_of_date(
    real_dm, monkeypatch, meanwhile
):
    returning, answer_late = await _back_with_a_slow_second_server(real_dm, monkeypatch)
    (reminder,) = real_dm.cog._cards_due.values()
    if meanwhile == "new":
        await real_dm.cog.new.callback(real_dm.cog, command(returning.channel))
    else:
        await real_dm.cog.cog_unload()
    answer_late.set()
    async with hang_limit("the reminder"):
        await asyncio.wait({reminder})
    assert not _cards(returning)


async def test_a_card_that_fails_does_not_fail_the_switch(real_dm):
    msg = await _talking(real_dm)
    before = await active(real_dm)
    panel = shown(await press_change(real_dm.cog, msg.channel))
    gone = discord.HTTPException(MagicMock(status=503, reason="Unavailable"), "no")
    click = interaction(channel=msg.channel)
    click.response.edit_message = AsyncMock()
    msg.channel.screen.refuse = gone
    await panel._pick(click, next(row for row in panel.rows if row.agent == "maya"))
    assert (await active(real_dm)).scope_id != before.scope_id
    assert await answering(real_dm.factory) == "maya"


async def test_a_failed_first_pick_reports_the_drop_outside_the_route_lock(real_dm):
    cog, first, held = real_dm.cog, _typed("a question", 101), []
    async with hang_limit("the DM turn"):
        await _second_server(real_dm)
        task = await until_offered(cog, first)
        question = selector(first)
        edit = question.message.edit

        async def note_the_lock(**kwargs):
            held.append(cog._lock(KEY).locked())
            await edit(**kwargs)

        question.message.edit = note_the_lock
        real_dm.fetch.return_value = Membership(is_member=False)  # the pick is refused
        await answer_question(question, real_dm.tenants[1])
        await task
    assert held == [False], "the notice does not own the route lock"
    first.remove_reaction.assert_awaited_once()
    assert not answers(first) and first.channel.screen.said() == [module._DROPPED_NOTICE]


async def test_a_followup_joins_a_burst_that_a_finished_pick_left_open(real_dm, monkeypatch):
    """A message that read the selector as open reaches its burst after the pick is done.

    Another message has opened the conversation's burst by then: it stays, and follow-ups join it."""
    cog, claim = real_dm.cog, module.claim_message
    await _second_server(real_dm)
    await _wait_for_more(real_dm, "1")
    one, late = _typed("a question", 101), _typed("a late one", 102)
    third, detail = _typed("a third", 103), _typed("a detail", 104)
    looking, release = asyncio.Event(), asyncio.Event()

    async def lookup(runtime, msg, tenants, client):
        if msg is late:
            looking.set()
            await release.wait()
        return await claim(runtime, msg, tenants, client)

    monkeypatch.setattr(module, "claim_message", lookup)
    posted, finish = _pause_after_the_answer(one.channel)
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        asked = await until_offered(cog, one)
        tasks.create_task(cog.on_message(late))
        await looking.wait()
        await answer_question(selector(one), real_dm.tenants[1])
        await posted.wait()
        release.set()
        while cog._bursts._open.get(KEY) is None:  # the first reply is under way
            await asyncio.sleep(0)
        first = cog._bursts._open[KEY]
        tasks.create_task(cog.on_message(third))
        while cog._bursts._open.get(KEY) is first:  # the first burst took no more: a new one
            await asyncio.sleep(0)
        finish.set()
        await asked
        while not any(  # the late message, which waited first, now holds for more
            b.unanswered == [late] and b.seconds for b in cog._bursts._open.values()
        ):
            await asyncio.sleep(0)
        await cog.on_message(detail)
    prompts = model_prompts(real_dm.provider)
    for text in ("a late one", "a third", "a detail"):
        assert sum(text in prompt for prompt in prompts) == 1, f"{text!r} is asked once"
    assert any("a third" in p and "a detail" in p for p in prompts), (
        "the follow-up joined the burst that was open, not the late message's"
    )


async def test_a_pick_after_a_recovered_reply_does_not_ask_again(db_session_factory, monkeypatch):
    """A recovery replaced the card, so the answer went out as plain text: that was the answer."""
    cog, tenants, _fetch, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(message())
    cog.agents[tenants[0].id].append(DmAgent("other", "ag_other", AgentRef.of("other")))
    started, release = asyncio.Event(), asyncio.Event()

    async def answer(deps, **kwargs):
        row = await conversation(db_session_factory)
        await kwargs["card_for"](row)(
            SimpleNamespace(
                grant=None,
                backend_revision=None,
                agent=SimpleNamespace(name="private-0", model=SimpleNamespace(id="m")),
                shown=lambda *_args, **_kwargs: False,
                display_name=lambda fallback: fallback,
                answer_message_cap=5,
                is_admin=False,
                budget_channel_id=None,
            ),
            asyncio.Event(),
        )
        started.set()
        await release.wait()
        return private_reply(row, text="the answer")

    reply.side_effect = answer
    monkeypatch.setattr(
        module, "DiscordTurnLifecycle", lambda **_: _AnsweredCard(answered=False, ended=False)
    )
    msg = message(102)
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        tasks.create_task(cog.on_message(msg))
        await started.wait()
        panel = shown(await press_change(cog, msg.channel))
        picking = tasks.create_task(pick(panel, "other", msg.channel))
        while KEY not in cog._moves:
            await asyncio.sleep(0)
        release.set()
        await picking
    assert reply.await_count == 2, "the first message and this one; nothing is asked again"
    assert "the answer" in [call.args[0] for call in msg.channel.send.await_args_list if call.args]
    assert await answering(db_session_factory) == "other"


@pytest.mark.parametrize("how", ["switch", "stop"])
async def test_a_reply_stopped_to_switch_says_so_and_a_stop_keeps_its_words(real_dm, how):
    cog = real_dm.cog
    await _talking(real_dm)
    msg, running = _typed("a question", 101), _Running(real_dm)
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        tasks.create_task(cog.on_message(msg))
        await running.started.wait()
        if how == "stop":
            cog._stops[KEY].set()  # what the Stop button does
        else:
            await pick(shown(await press_change(cog, msg.channel)), "maya", msg.channel)
    writes = [
        *msg.channel.send.await_args_list,
        *msg.channel.send.return_value.edit.await_args_list,
    ]
    shown_text = "\n".join(text for call in writes if (text := sent_text(call)))
    if how == "switch":
        assert "Stopped to switch agents." in shown_text
        assert "Send a message to start again." not in shown_text
    else:
        assert "Stopped." in shown_text and "Send a message to start again." in shown_text
