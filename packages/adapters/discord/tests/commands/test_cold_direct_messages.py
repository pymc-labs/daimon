"""Cold DM discovery and selection use fake Discord I/O and the real routing store."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.discord.commands import direct_messages as module
from daimon.adapters.discord.commands.cold_dm_views import AgentPicker, ChangeButton, change_card
from daimon.adapters.discord.commands.direct_messages import DirectMessageCog
from daimon.adapters.discord.document_versions import SweepOwner
from daimon.core import dm_access
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.authz import AgentRef, Place, Surface, build_subject
from daimon.core.config import AllowedWorkspacesSettings, DirectMessagePolicy
from daimon.core.direct_messages import DirectMessageReply
from daimon.core.discord_card import component_text
from daimon.core.dm_access import DmAgent
from daimon.core.errors import DaimonError
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.output_runtime import AnthropicOutputRuntime
from daimon.core.scope import ResolvedConfig
from daimon.core.stores import dm_access as dm_access_store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.direct_messages import get_conversation, set_dm_agent_name, set_dm_enabled
from daimon.core.stores.dm_carry_overs import put_carry_over
from daimon.core.stores.tenants import set_provision_status
from daimon.core.stores.thread_agent_bindings import get_binding
from daimon.core.turn.admission import Admission, AdmissionGrant
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn_queue import TurnQueue
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.turn_fakes import deps_for
from mux.contracts.ids import Scope
from mux.errors import ProviderError


def sent_text(call):
    """The words of one send: a card's text, or plain content."""
    if isinstance(call.kwargs.get("view"), discord.ui.LayoutView):
        return "\n".join(component_text(call.kwargs["view"].to_components()))
    return call.args[0] if call.args else None


class Screen:
    """What the messages of one DM were edited to show, by message id, latest last."""

    def __init__(self):
        self.edits = []
        self.refuse = None

    async def put(self, message_id, view):
        if self.refuse is not None:
            raise self.refuse
        self.edits.append((message_id, view))
        return SimpleNamespace(id=message_id)

    def view(self, message_id=888, before=None):
        return [before, *(view for at, view in self.edits if at == message_id)][-1]

    def said(self, message_id=888):
        """Every text the message showed, in order."""
        return [
            "\n".join(component_text(view.to_components()))
            for at, view in self.edits
            if at == message_id
        ]


def dm_channel(route=555):
    channel = MagicMock(spec=discord.DMChannel)
    channel.id = route
    channel.screen = screen = Screen()
    channel.get_partial_message = lambda at: SimpleNamespace(
        id=at, channel=channel, edit=lambda *, view, **_: screen.put(at, view)
    )
    return channel


def assert_generic_guidance(msg, tenants):
    msg.channel.send.assert_awaited_once()
    notice = sent_text(msg.channel.send.await_args)
    assert notice == module.cold_dm_text("discord", dms_on=None)
    for tenant in tenants:
        assert str(tenant.id) not in notice
        assert tenant.external_id not in notice
    assert "private-0" not in notice


_FILES = AnthropicOutputRuntime(
    AsyncAnthropic(api_key="test-key"),
    "sesn_files",
    scope=Scope.legacy_host_authorized(call_site="test_cold_dm"),
)


def private_reply(row, text="private answer"):
    return DirectMessageReply(
        text=text,
        conversation=row,
        grant=AdmissionGrant(
            tenant_id=row.tenant_id,
            subject=build_subject(
                is_admin=False, platform_user_id=row.external_user_id, verified_membership=True
            ),
            surface=Surface.DM,
            turn_place=Place(),
            agent=AgentRef.of("private"),
            run_place=Place(),
            channel_id=row.channel_id,
            thread_id=row.scope_id,
            is_dm=True,
            cold_dm=row.is_cold,
            human_invocation=True,
        ),
    )


def message(message_id=101):
    msg = MagicMock(spec=discord.Message)
    msg.id = message_id
    msg.author = SimpleNamespace(id=999, bot=False, mutual_guilds=[])
    msg.channel = dm_channel()
    msg.reference = None
    sent = SimpleNamespace(id=888, edit=AsyncMock(), delete=AsyncMock())
    msg.channel.send = AsyncMock(return_value=sent)
    msg.content = "original private question"
    return msg


async def setup(db_session_factory, monkeypatch, count=1):
    tenants = []
    admissions = {}
    async with db_session_factory.begin() as session:
        for index in range(count):
            tenant = await make_tenant(session, workspace_id=str(700000101 + index))
            account = await make_account(session, tenant=tenant)
            await make_platform_principal(
                session, platform="discord", external_id="999", tenant=tenant, account=account
            )
            await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
            await set_dm_agent_name(session, tenant_id=tenant.id, agent_name=f"private-{index}")
            tenants.append(tenant)
            admissions[tenant.id] = Admission(
                account_id=account.id,
                agent=ma_agent(id=f"ag_{index}", name=f"private-{index}", tenant_id=tenant.id),
                environment=ma_environment(id="env_1", name="default", tenant_id=tenant.id),
                config=ResolvedConfig(agent_name=f"private-{index}", environment_name="default"),
            )
    fetch = AsyncMock(return_value=Membership(is_member=True, role_ids=("123",)))
    resolver = CachedMembershipResolver(fetch)
    bot = MagicMock()
    bot.working_mark = AsyncMock(return_value="👀")
    bot.turn_model_marks = AsyncMock(return_value=())
    bot.draining = False
    bot.runtime.sessionmaker = db_session_factory
    bot.runtime.settings = SimpleNamespace(
        direct_message_policies={},
        features={},
        ops=SimpleNamespace(alert_webhook_url=None),
        discord=None,
        table_rendering={},
        allowed_workspaces=AllowedWorkspacesSettings(),
    )
    bot.runtime.turn_deps = replace(
        deps_for(None, db_session_factory), membership_resolver=resolver
    )
    bot.get_guild.side_effect = lambda guild_id: SimpleNamespace(name=f"Server {guild_id}")
    bot.turn_queue = TurnQueue(
        platform="discord", global_cap=2, max_queued_per_tenant=2, max_queued=10, max_wait_s=1
    )

    async def admit(deps, **kwargs):
        base = admissions[kwargs["tenant_id"]]
        name = kwargs.get("agent_name")
        if name is None:
            return base
        return replace(
            base,
            agent=ma_agent(id=f"ag_{name}", name=name, tenant_id=kwargs["tenant_id"]),
            config=ResolvedConfig(agent_name=name, environment_name="default"),
        )

    monkeypatch.setattr(module, "admit_cold_dm", admit)
    # Each server's own agents; a test edits `cog.agents` to offer more.
    offered = {
        tenant.id: [DmAgent(f"private-{i}", f"ag_{i}", AgentRef.of(f"private-{i}"))]
        for i, tenant in enumerate(tenants)
    }

    async def list_agents(session, *, tenant_id, **_):
        return offered[tenant_id]

    for listing in ("list_dm_agents", "list_routable_dm_agents"):
        monkeypatch.setattr(module, listing, list_agents)

    async def answer(deps, **kwargs):
        row = await conversation(db_session_factory)
        return private_reply(row)

    reply = AsyncMock(side_effect=answer)
    monkeypatch.setattr(module, "reply_to_dm_result", reply)
    cog = DirectMessageCog(bot)
    cog.agents = offered  # pyright: ignore[reportAttributeAccessIssue]
    return cog, tenants, fetch, reply


async def conversation(factory):
    async with factory() as session:
        return await get_conversation(
            session, platform="discord", route_key="555", external_user_id="999"
        )


async def answering(factory):
    """The agent bound to the conversation."""
    row = await conversation(factory)
    async with factory() as session:
        bound = await get_binding(
            session,
            tenant_id=row.tenant_id,
            platform="discord",
            parent_channel_id=row.channel_id,
            thread_id=row.scope_id,
        )
    return bound.responder_name


def selector(msg):
    """The question `msg` was held for."""
    return next(
        view
        for call in msg.channel.send.await_args_list
        if isinstance(view := call.kwargs.get("view"), AgentPicker)
    )


async def answer_question(view, tenant, agent=None, click=None):
    """Pick an agent of `tenant` in the question `view`, as a press does."""
    row = next(r for r in view.rows if r.tenant_id == tenant.id and agent in (None, r.agent))
    click = click or interaction()
    if await view.interaction_check(click):
        await view._pick(click, row)
    return click


async def offered(cog, msg):
    """Send `msg`, which waits for the pick, and return its task once the question is up."""
    task = asyncio.create_task(cog.on_message(msg))
    for _ in range(200):
        if any(
            isinstance(c.kwargs.get("view"), AgentPicker) for c in msg.channel.send.await_args_list
        ):
            return task
        if task.done():
            await task
            break
        await asyncio.sleep(0.01)
    raise AssertionError("no question was asked")


def card_message(message_id, view):
    """A card of Daimon's as a press brings it back from Discord."""
    return discord.Message(
        state=MagicMock(),
        channel=dm_channel(),
        data={
            "id": str(message_id), "type": 0, "content": "", "embeds": [], "attachments": [],
            "mentions": [], "mention_roles": [], "mention_everyone": False, "pinned": False,
            "tts": False, "edited_timestamp": None, "author": {"id": "1"}, "timestamp": None,
            "flags": 1 << 15, "components": view.to_components(),
        },
    )  # fmt: skip


COMMAND = 889
"""The message a slash command's own answer becomes."""


def interaction(message_id=888, user=999, route=555, channel=None, guild_id=None, client=None):
    """A press on a card; `command` for a slash command, which has no message."""
    it = MagicMock(spec=discord.Interaction)
    it.guild_id = guild_id  # None: a direct message
    it.client = client
    it.id = 7777
    it.user = SimpleNamespace(id=user)
    it.channel = channel if channel is not None else dm_channel(route)
    it.channel.id = route
    it.channel_id = route
    posted = change_card("A card")
    it.message = None if message_id is None else card_message(message_id, posted)
    answered = []
    it.response.is_done = lambda: bool(answered)
    screen = getattr(it.channel, "screen", None)

    async def respond(*_args, view=None, **_kwargs):
        assert not answered, "Discord takes one answer to a press"
        answered.append(True)
        if view is not None and screen is not None:
            await screen.put(message_id, view)

    async def quietly(*_args, **_kwargs):
        await respond()

    async def edit(*, view, **_):
        return await screen.put(COMMAND if message_id is None else message_id, view)

    async def now():
        return card_message(message_id, screen.view(message_id, posted))

    it.response.defer = AsyncMock(side_effect=quietly)
    it.response.send_message = AsyncMock(side_effect=quietly)
    it.response.send_modal = AsyncMock(side_effect=quietly)
    it.response.edit_message = AsyncMock(side_effect=respond)
    it.edit_original_response = AsyncMock(side_effect=edit)
    it.original_response = AsyncMock(side_effect=now)
    it.followup = MagicMock()
    it.followup.send = AsyncMock()
    return it


def command(channel=None, **kwargs):
    return interaction(None, channel=channel, **kwargs)


async def press_change(cog, channel, message_id=888):
    """Press Change on a card; the form it turned into is `shown(press)`."""
    cog.bot.get_cog = lambda _name: cog
    press = interaction(message_id, channel=channel, client=cog.bot)
    await ChangeButton().callback(press)
    return press


def shown(press):
    """What the pressed message, or a command's answer, shows."""
    return press.channel.screen.view(COMMAND if press.message is None else press.message.id)


def dropdown(form, custom_id="dmp:agent"):
    return next(i for i in form.walk_children() if getattr(i, "custom_id", None) == custom_id)


def labels(form):
    """The agents the form lists, each with its server when the form names it."""
    return [_label(option) for option in dropdown(form).options]


def _label(option):
    server = (option.description or "").partition("Server ")[2]
    return f"{option.label} in Server {server}" if server else option.label


async def pick(form, label, channel):
    select, click = dropdown(form), interaction(form.message.id, channel=channel)
    select._values = [select.options[labels(form).index(label)].value]
    assert await form.interaction_check(click)
    await select.callback(click)
    return click


async def press_button(form, custom_id, channel):
    click = interaction(form.message.id, channel=channel)
    assert await form.interaction_check(click)
    await dropdown(form, custom_id).callback(click)
    return click


async def press_new(form, channel):
    return await press_button(form, "dmp:new", channel)


def is_card(view, agent, lead="You're talking to"):
    """Whether `view` is the card naming who answers, with Change on it."""
    if not isinstance(view, discord.ui.LayoutView) or isinstance(view, AgentPicker):
        return False
    text = "\n".join(component_text(view.to_components()))
    if not text.startswith(f"{lead} **{agent}** in **"):
        return False
    assert any(isinstance(i, ChangeButton) for i in view.walk_children())
    return True


async def test_one_tenant_answers_original_without_public_history(db_session_factory, monkeypatch):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    msg = message()
    await cog.on_message(msg)
    row = await conversation(db_session_factory)
    assert row.tenant_id == tenants[0].id
    assert row.context == "" and row.history == []
    assert row.source_channel_id is None and row.source_thread_id is None
    assert reply.await_args.kwargs["text"] == msg.content
    assert reply.await_args.kwargs["verified_membership"] is True
    assert fetch.await_count >= 2
    assert [sent_text(c) for c in msg.channel.send.await_args_list] == ["private answer"], (
        "with one server the answer comes alone"
    )
    assert "view" not in msg.channel.send.await_args.kwargs, "a reply carries no controls"


async def test_first_start_continues_an_imported_earlier_conversation(
    db_session_factory, monkeypatch
):
    cog, tenants, _fetch, _reply = await setup(db_session_factory, monkeypatch)
    async with db_session_factory.begin() as session:
        await put_carry_over(
            session,
            tenant_id=tenants[0].id,
            platform="discord",
            external_user_id="999",
            agent_name="private-0",
            source_name="Old Bot",
            exported_at=datetime(2026, 3, 1, tzinfo=UTC),
            history=[{"role": "user", "text": "earlier question"}],
            context="Earlier conversation with Old Bot, exported 2026-03-01.",
        )
    msg = message()
    await cog.on_message(msg)
    # An import is silent.
    assert [sent_text(c) for c in msg.channel.send.await_args_list] == ["private answer"]
    assert (await conversation(db_session_factory)).history == [
        {"role": "user", "text": "earlier question"}
    ]

    # A later start has nothing left to continue and says the same.
    again = message(102)
    await cog.on_message(again)
    assert all("Continuing" not in sent_text(call) for call in again.channel.send.await_args_list)


async def test_multiple_tenants_hold_every_message_for_the_pick_and_answer_once(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    msg = message()
    task = await offered(cog, msg)
    view = selector(msg)
    assert await conversation(db_session_factory) is None
    later = message(102)
    await asyncio.wait_for(cog.on_message(later), 1)
    later.channel.send.assert_not_awaited()
    later.add_reaction.assert_awaited_once_with(module._SEEN_REACTION)
    reply.assert_not_awaited()
    assert not await view.interaction_check(interaction(user=111))
    assert not await view.interaction_check(interaction(route=666))
    assert await conversation(db_session_factory) is None
    click = await answer_question(view, tenants[1], click=interaction(channel=msg.channel))
    await asyncio.wait_for(task, 5)
    row = await conversation(db_session_factory)
    assert row.tenant_id == tenants[1].id
    assert reply.await_count == 1, "the held messages are one turn"
    assert reply.await_args.kwargs["message_id"] == "101"
    assert reply.await_args.kwargs["merged_message_ids"] == ("102",)
    await answer_question(view, tenants[1])
    assert reply.await_count == 1
    assert msg.channel.screen.said() == [
        "You're talking to **private-1** in **Server 700000102**",
    ], "the question becomes the card"
    click.response.defer.assert_awaited_once()
    click.response.edit_message.assert_not_awaited()
    assert is_card(shown(click), "private-1")
    assert not any(is_card(c.kwargs.get("view"), "private-1") for c in msg.channel.send.mock_calls)
    assert view.is_finished()


@pytest.mark.parametrize("facts", [Membership(is_member=False), Membership(is_member=True)])
async def test_non_member_gets_generic_guidance_and_member_without_role_is_told(
    db_session_factory, monkeypatch, facts
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    fetch.return_value = facts
    async with db_session_factory.begin() as session:
        await set_access_policy(
            session, tenant_id=tenants[0].id, policy=TenantAccessPolicy(invoker_role_ids=("123",))
        )
    msg = message()
    await cog.on_message(msg)
    if facts.is_member:
        msg.channel.send.assert_awaited_once()
        assert sent_text(msg.channel.send.await_args) == module.dm_permission_text("discord"), (
            "a verified member without the role is told they lack permission"
        )
    else:
        assert_generic_guidance(msg, tenants)
    reply.assert_not_awaited()
    assert await conversation(db_session_factory) is None


async def test_generic_notice_does_not_skip_later_eligible_discovery(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    async with db_session_factory.begin() as session:
        await set_dm_enabled(session, tenant_id=tenants[0].id, enabled=False)
    initial = message()
    await cog.on_message(initial)
    assert_generic_guidance(initial, tenants)
    reply.assert_not_awaited()
    cog.bot.get_guild.assert_not_called()
    async with db_session_factory.begin() as session:
        await set_dm_enabled(session, tenant_id=tenants[0].id, enabled=True)
    accepted = message(102)
    await cog.on_message(accepted)
    assert (await conversation(db_session_factory)).tenant_id == tenants[0].id
    reply.assert_awaited_once()
    assert fetch.await_count >= 2
    assert all(
        sent_text(call) != module.cold_dm_text("discord", dms_on=None)
        for call in accepted.channel.send.await_args_list
    )


def _unchecked(tenant):
    """What a person is told when their conversation's server can't be asked about them."""
    server = f"**Server {tenant.external_id}**"
    return (
        f"I couldn't check that you're still in {server}.\n\nSend your message again in a minute."
    )


@pytest.mark.parametrize("checkpoint", ["discovery", "admission"])
async def test_unknown_prevents_assuming_only_verified_candidate(
    db_session_factory, monkeypatch, checkpoint
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    if checkpoint == "discovery":
        fetch.side_effect = [Membership(is_member=True), Membership(is_member=None)]
    else:
        admit = module.admit_cold_dm

        async def unverified(deps, **kwargs):
            if kwargs["tenant_id"] == tenants[1].id:
                raise AdmissionDenied(reason="membership_unavailable")
            return await admit(deps, **kwargs)

        monkeypatch.setattr(module, "admit_cold_dm", unverified)
    msg = message()
    await cog.on_message(msg)
    assert sent_text(msg.channel.send.await_args) == module._SERVERS_UNCHECKED_NOTICE
    assert not any(msg.channel.send.await_args.kwargs["allowed_mentions"].to_dict().values())
    reply.assert_not_awaited()
    assert await conversation(db_session_factory) is None


@pytest.mark.parametrize(
    "change", ["disabled", "archived", "not_ready", "no_agents", "recipient", "agent"]
)
async def test_ineligible_tenant_gets_only_generic_guidance(
    db_session_factory, monkeypatch, change
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    tenant = tenants[0]
    async with db_session_factory.begin() as session:
        if change == "disabled":
            await set_dm_enabled(session, tenant_id=tenant.id, enabled=False)
    if change == "no_agents":
        cog.agents[tenant.id] = []
    if change in {"archived", "not_ready"}:
        await set_provision_status(
            db_session_factory,
            tenant_id=tenant.id,
            archive=change == "archived",
            status="failed" if change == "not_ready" else None,
        )
    if change == "recipient":
        cog.bot.runtime.settings = SimpleNamespace(
            direct_message_policies={tenant.id: DirectMessagePolicy(mode="disabled")}
        )
    if change == "agent":
        monkeypatch.setattr(
            module, "admit_cold_dm", AsyncMock(side_effect=AdmissionDenied(reason="runs_elsewhere"))
        )
    msg = message()
    await cog.on_message(msg)
    assert_generic_guidance(msg, tenants)
    reply.assert_not_awaited()


async def test_selection_rechecks_membership_and_expiry(db_session_factory, monkeypatch):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    msg = message()
    task = await offered(cog, msg)
    view = selector(msg)
    fetch.return_value = Membership(is_member=False)
    await answer_question(view, tenants[0])
    await asyncio.wait_for(task, 5)
    assert msg.channel.screen.said()[-1] == module._DROPPED_NOTICE
    msg.channel.send.assert_awaited_once()  # the question says it, not a second message
    assert await conversation(db_session_factory) is None
    reply.assert_not_awaited()
    fetch.return_value = Membership(is_member=True)
    expired = message(103)
    task = await offered(cog, expired)
    pending = cog._pending[(999, 555)]
    pending.expires_at = 0
    cog._bursts.wake(pending)
    await asyncio.wait_for(task, 5)
    reply.assert_not_awaited()  # an expired pick answers nothing
    assert expired.channel.screen.said() == [module._UNANSWERED_NOTICE]
    last = message(104)
    task = await offered(cog, last)
    assert cog._pending[(999, 555)] is not pending
    await answer_question(selector(last), tenants[0])
    await asyncio.wait_for(task, 5)
    assert reply.await_args.kwargs["message_id"] == "104"
    assert all(q.is_finished() for q in (view, selector(expired), selector(last)))


@pytest.mark.parametrize("membership", [False, None], ids=["revoked", "unavailable"])
async def test_unavailable_or_revoked_active_conversation_never_discovers_other_tenant(
    db_session_factory, monkeypatch, membership
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    monkeypatch.setattr(module, "debounce_seconds", AsyncMock(return_value=0.0))
    # Start directly in the first tenant, then remove its membership.
    original = module.list_tenants_by_platform
    monkeypatch.setattr(module, "list_tenants_by_platform", AsyncMock(return_value=[tenants[0]]))
    await cog.on_message(message())
    first = await conversation(db_session_factory)
    monkeypatch.setattr(module, "list_tenants_by_platform", original)
    fetch.return_value = Membership(is_member=membership)
    msg = message(102)
    await cog.on_message(msg)
    msg.channel.send.assert_awaited_once()
    said = sent_text(msg.channel.send.await_args)
    if membership is None:
        assert said == _unchecked(tenants[0])
    else:
        assert said == module._REFUSED_NOTICE  # which names no server
        view = msg.channel.send.await_args.kwargs["view"]
        assert any(isinstance(i, ChangeButton) for i in view.walk_children())
    assert reply.await_count == 1
    assert (await conversation(db_session_factory)).scope_id == first.scope_id


async def test_membership_refusal_ends_the_posted_dm_card_without_a_second_message(
    db_session_factory, monkeypatch
):
    cog, tenants, _, reply = await setup(db_session_factory, monkeypatch)
    monkeypatch.setattr(module, "debounce_seconds", AsyncMock(return_value=0.0))
    await cog.on_message(message())
    row = await conversation(db_session_factory)
    admission = SimpleNamespace(
        grant=private_reply(row).grant,
        backend_revision=None,
        agent=SimpleNamespace(name="private-0", model=SimpleNamespace(id="claude-test")),
        shown=lambda *_args, **_kwargs: False,
        display_name=lambda fallback: fallback,
        answer_message_cap=5,
        is_admin=False,
        budget_channel_id=None,
    )
    cards = []

    async def refuse(*_args, card_for, **_kwargs):
        card = await card_for(row)(admission, asyncio.Event())
        cards.append(card)
        await card.post_initial()
        raise AdmissionDenied(reason="membership_unavailable")

    reply.side_effect = refuse
    asked = message(102)
    await cog.on_message(asked)

    asked.channel.send.assert_awaited_once()
    assert cards[0].ended
    edited = asked.channel.send.return_value.edit
    edited.assert_awaited_once()
    assert sent_text(edited.await_args) == _unchecked(tenants[0])


async def test_switch_creates_empty_scope_without_replaying_text(db_session_factory, monkeypatch):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    monkeypatch.setattr(module, "list_tenants_by_platform", AsyncMock(return_value=[tenants[0]]))
    msg = message()
    await cog.on_message(msg)
    old = await conversation(db_session_factory)
    monkeypatch.setattr(module, "list_tenants_by_platform", AsyncMock(return_value=tenants))
    press = await press_change(cog, msg.channel)
    await pick(shown(press), "private-1 in Server 700000102", msg.channel)
    new = await conversation(db_session_factory)
    assert new.scope_id != old.scope_id and new.tenant_id == tenants[1].id
    assert new.context == "" and new.history == []
    assert reply.await_count == 1
    assert is_card(shown(press), "private-1"), "the form becomes the card"
    assert not any(is_card(c.kwargs.get("view"), "private-1") for c in msg.channel.send.mock_calls)


async def test_new_conversation_button_replaces_scope_in_same_server(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    monkeypatch.setattr(module, "list_tenants_by_platform", AsyncMock(return_value=[tenants[1]]))
    msg = message()
    await cog.on_message(msg)
    old = await conversation(db_session_factory)
    panel = shown(await press_change(cog, msg.channel))
    # No picker: the restart never looks at the person's other servers.
    monkeypatch.setattr(module, "list_tenants_by_platform", AsyncMock(side_effect=AssertionError))
    click = await press_new(panel, msg.channel)
    new = await conversation(db_session_factory)
    assert new.scope_id != old.scope_id and new.tenant_id == tenants[1].id
    assert new.context == "" and new.history == []
    assert is_card(shown(click), "private-1", "New conversation with")
    assert msg.channel.send.await_count == 1, "the reply, and nothing since"
    assert reply.await_count == 1
    await cog.cog_unload()


@pytest.mark.parametrize("change", ["membership", "disabled", "agent", "recipient"])
async def test_new_conversation_rechecks_access(db_session_factory, monkeypatch, change):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    msg = message()
    await cog.on_message(msg)
    old = await conversation(db_session_factory)
    if change == "membership":
        fetch.return_value = Membership(is_member=False)
    elif change == "recipient":
        cog.bot.runtime.settings = SimpleNamespace(
            direct_message_policies={tenants[0].id: DirectMessagePolicy(mode="disabled")}
        )
    else:
        async with db_session_factory.begin() as session:
            if change == "disabled":
                await set_dm_enabled(session, tenant_id=tenants[0].id, enabled=False)
            else:
                cog.agents[tenants[0].id] = []
    asked = command(msg.channel)
    await cog.new.callback(cog, asked)
    assert msg.channel.screen.said(COMMAND) == [
        f"I couldn't start a new conversation.\n\n{module._CHANGE_AGAIN}"
    ]
    assert any(isinstance(i, ChangeButton) for i in shown(asked).walk_children())
    assert (await conversation(db_session_factory)).scope_id == old.scope_id
    await cog.cog_unload()


@pytest.mark.parametrize("control", ["new-button", "new-command"])
async def test_controls_answer_at_once_while_a_reply_is_running(
    db_session_factory, monkeypatch, control
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    msg = message()
    await cog.on_message(msg)
    old = await conversation(db_session_factory)
    async with cog._lock((999, 555)):
        if control == "new-command":
            click = command(msg.channel)
            await asyncio.wait_for(cog.new.callback(cog, click), timeout=1)
            busy = click.response.send_message.await_args.kwargs["view"]
            assert isinstance(busy, discord.ui.LayoutView), "a busy notice is a card"
            assert click.response.send_message.await_args.kwargs["ephemeral"] is True
        else:
            # Change itself opens while a reply runs.
            press = await asyncio.wait_for(press_change(cog, msg.channel), timeout=1)
            form = shown(press)
            click = await asyncio.wait_for(press_new(form, msg.channel), timeout=1)
            assert msg.channel.screen.said()[-1].endswith(module._BUSY_NOTICE)
            click.response.send_message.assert_not_awaited()
            assert not form.settled, "the form stays open"
    assert (await conversation(db_session_factory)).scope_id == old.scope_id
    await cog.cog_unload()


async def test_new_command_replaces_current_conversation(db_session_factory, monkeypatch):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    msg = message()
    await cog.on_message(msg)
    old = await conversation(db_session_factory)
    asked = command(msg.channel)
    await cog.new.callback(cog, asked)
    new = await conversation(db_session_factory)
    assert new.scope_id != old.scope_id and new.tenant_id == old.tenant_id
    assert msg.channel.screen.said(COMMAND) == [
        "New conversation with **private-0** in **Server 700000101**"
    ]
    assert is_card(shown(asked), "private-0", "New conversation with")
    asked.response.defer.assert_awaited_once_with()
    assert msg.channel.send.await_count == 1, "the reply, and nothing since"
    await cog.cog_unload()


async def test_new_command_outside_dms_or_without_conversation_changes_nothing(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    in_guild = interaction(
        channel=MagicMock(spec=discord.TextChannel),
        guild_id=int(tenants[0].external_id),
        client=cog.bot,
    )
    await cog.new.callback(cog, in_guild)
    assert "DMs" in in_guild.response.send_message.await_args.args[0]
    first = command()
    await cog.new.callback(cog, first)
    assert "Send a message" in first.channel.screen.said(COMMAND)[-1]
    assert await conversation(db_session_factory) is None
    fetch.assert_not_awaited()


def test_rate_bucket_shared_and_refills(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    cog = DirectMessageCog(MagicMock())
    assert [cog._claim_discovery(999) for _ in range(4)] == [True, True, True, False]
    clock[0] += 20
    assert cog._claim_discovery(999)
    assert not cog._claim_discovery(999)
    assert cog._claim_discovery(111)


async def test_expired_selector_requests_new_message_and_cleans_pending(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    msg = message()
    task = await offered(cog, msg)
    view = selector(msg)
    cog._pending[(999, 555)].expires_at = 0
    click = await answer_question(view, tenants[0])
    click.response.defer.assert_awaited_once_with()  # the question says how it ended
    cog._bursts.wake(cog._pending[(999, 555)])
    await asyncio.wait_for(task, 5)
    reply.assert_not_awaited()
    msg.channel.send.assert_awaited_once()  # the unanswered question speaks for the burst
    assert (999, 555) not in cog._pending
    assert msg.channel.screen.said() == [
        "No agent chosen, so your message wasn't answered. Send it again to choose."
    ]
    assert not any(
        isinstance(i, (discord.ui.Button, discord.ui.Select))
        for i in msg.channel.screen.view().walk_children()
    )


@pytest.mark.parametrize("failure", ["late press", "both edits refused", "after its answer"])
async def test_a_failed_press_on_the_question_leaves_it_open(
    db_session_factory, monkeypatch, failure
):
    """A message waits for the answer, so the question must go on taking one."""
    cog, tenants, _fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    msg = message()
    task = await offered(cog, msg)
    form, screen = selector(msg), msg.channel.screen
    servers = dropdown(form, "dmp:server")
    servers._values = [str(tenants[1].id)]
    click = interaction(form.message.id, channel=msg.channel)
    refused = discord.HTTPException(SimpleNamespace(status=404, reason="Not Found"), "too late")
    click.response.edit_message.side_effect = refused
    if failure != "late press":
        if failure == "after its answer":
            click.response.edit_message.side_effect = discord.InteractionResponded(click)
        else:
            screen.refuse = refused
            with pytest.raises(discord.HTTPException):
                await servers.callback(click)
            screen.refuse = None
        await form.on_error(click, refused, servers)
        assert "Something went wrong. Try that again." in screen.said()[-1]
        assert len(labels(screen.view())) == 2, "as it was first asked"
    chosen = "private-1 in Server 700000102"
    if failure == "late press":
        await servers.callback(click)
        chosen = "private-1"
        assert labels(screen.view()) == [chosen], "the server they chose is not repeated"
    await pick(screen.view(), chosen, msg.channel)
    await asyncio.wait_for(task, 5)
    assert reply.await_args.kwargs["text"] == msg.content
    assert is_card(screen.view(), "private-1")


async def test_rate_limit_does_not_limit_active_replies(db_session_factory, monkeypatch):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(message())
    assert cog._claim_discovery(999)
    assert cog._claim_discovery(999)
    assert not cog._claim_discovery(999)
    await cog.on_message(message(102))
    assert reply.await_count == 2


async def test_discovery_rate_limit_is_silent(db_session_factory, monkeypatch):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    fetch.return_value = Membership(is_member=False)
    for index in range(3):
        await cog.on_message(message(101 + index))
    fetch.reset_mock()
    msg = message(104)
    await cog.on_message(msg)
    fetch.assert_not_awaited()
    msg.channel.send.assert_not_awaited()
    reply.assert_not_awaited()


async def test_failed_selector_send_does_not_leave_an_unanswerable_pending_choice(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    msg = message()
    msg.channel.send.side_effect = discord.HTTPException(
        MagicMock(status=503, reason="Unavailable"), "retry"
    )
    await cog.on_message(msg)
    assert (999, 555) not in cog._pending
    reply.assert_not_awaited()


@pytest.mark.parametrize(
    "reason",
    [
        "backend_unsupported",
        "balance_depleted",
        "allowance_exhausted",
        "cap_exceeded",
        "channel_budget_exceeded",
        "invoker_not_allowed",
        "writers_none",
        "runs_elsewhere",
        "own_agents_only",
    ],
)
@pytest.mark.parametrize("active_route", [False, True])
async def test_admission_denials_preserve_notices_and_give_no_reason_for_access(
    db_session_factory, monkeypatch, reason, active_route
):
    from structlog.testing import capture_logs

    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    try:
        if active_route:
            await cog.on_message(message())
            reply.side_effect = AdmissionDenied(reason=reason)
        else:
            monkeypatch.setattr(
                module, "admit_cold_dm", AsyncMock(side_effect=AdmissionDenied(reason=reason))
            )
        msg = message(102)
        with capture_logs() as logs:
            await cog.on_message(msg)
        if reason in {
            "invoker_not_allowed",
            "writers_none",
            "runs_elsewhere",
            "own_agents_only",
        }:
            if active_route:
                msg.channel.send.assert_awaited_once()
                assert sent_text(msg.channel.send.await_args) == module._REFUSED_NOTICE
            elif reason == "invoker_not_allowed":
                msg.channel.send.assert_awaited_once()
                assert sent_text(msg.channel.send.await_args) == module.dm_permission_text(
                    "discord"
                )
            else:
                assert_generic_guidance(msg, tenants)
            assert any(entry.get("reason") == reason for entry in logs)
        else:
            msg.channel.send.assert_awaited_once()
            why = module.admission_refusal_message(reason, cog.bot.runtime.settings, in_dm=True)
            assert sent_text(msg.channel.send.await_args) == (
                f"{why}\n\nServer: Server {tenants[0].external_id}"
            ), "a first message is told as much as a later one"
            card = msg.channel.send.await_args.kwargs["view"]
            assert any(isinstance(i, ChangeButton) for i in card.walk_children()), (
                "someone else may still answer"
            )
        if not active_route:
            reply.assert_not_awaited()
            assert await conversation(db_session_factory) is None
    finally:
        await cog.cog_unload()


async def test_discovery_operational_failure_stops_before_exposing_other_candidates(
    db_session_factory, monkeypatch
):
    from daimon.core.errors import UserFacingError

    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    admit = AsyncMock(side_effect=UserFacingError("secret candidate or backend details"))
    monkeypatch.setattr(module, "admit_cold_dm", admit)
    try:
        msg = message()
        await cog.on_message(msg)
        msg.channel.send.assert_awaited_once()
        assert sent_text(msg.channel.send.await_args) == module._DISCOVERY_FAILURE_NOTICE
        assert not any(msg.channel.send.await_args.kwargs["allowed_mentions"].to_dict().values())
        assert admit.await_count == 1
        reply.assert_not_awaited()
    finally:
        await cog.cog_unload()


@pytest.mark.parametrize("failure", ["resource", "policy"])
async def test_discovery_resource_and_unreadable_policy_get_only_generic_guidance(
    db_session_factory, monkeypatch, failure
):
    from daimon.core.ma_resolver import MAResolverMissError
    from sqlalchemy import text
    from structlog.testing import capture_logs

    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    if failure == "resource":
        monkeypatch.setattr(
            module,
            "admit_cold_dm",
            AsyncMock(
                side_effect=MAResolverMissError(
                    kind="agent", tenant_id=tenants[0].id, daimon_tag="private-0"
                )
            ),
        )
    else:
        async with db_session_factory.begin() as session:
            await session.execute(
                text(
                    "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:id, CAST(:policy AS jsonb))"
                ),
                {"id": tenants[0].id, "policy": '{"unrecognized": true}'},
            )
    try:
        msg = message()
        with capture_logs() as logs:
            await cog.on_message(msg)
        assert_generic_guidance(msg, tenants)
        reply.assert_not_awaited()
        assert any(entry.get("event") == "discord.dm.suppressed" for entry in logs)
    finally:
        await cog.cog_unload()


@pytest.mark.parametrize("refused", [True, False], ids=["refused", "our-own-error"])
async def test_a_pick_that_cannot_start_says_so_once_and_consumes_the_selection(
    db_session_factory, monkeypatch, refused
):
    from daimon.core.errors import UserFacingError

    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    try:
        msg = message()
        task = await offered(cog, msg)
        view = selector(msg)
        msg.channel.send.reset_mock()
        monkeypatch.setattr(
            module,
            "admit_cold_dm",
            AsyncMock(
                side_effect=AdmissionDenied(reason="balance_depleted")
                if refused
                else UserFacingError("secret candidate or backend details")
            ),
        )
        await answer_question(view, tenants[0])
        await asyncio.wait_for(task, 5)
        msg.channel.send.assert_not_awaited()
        why = module._NOT_STARTED
        if refused:
            why = module.admission_refusal_message(
                "balance_depleted", cog.bot.runtime.settings, in_dm=True
            )
            why += f"\n\nServer: Server {tenants[0].external_id}"
        assert msg.channel.screen.said()[-1] == f"{why}\n\n{module._DROPPED_NOTICE}"
        assert (999, 555) not in cog._pending
        assert await conversation(db_session_factory) is None
        reply.assert_not_awaited()
    finally:
        await cog.cog_unload()


async def test_dm_turn_posts_approval_cards_in_the_dm(db_session_factory, monkeypatch):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    hooks = []

    def hook(channel, **kwargs):
        hooks.append((channel, kwargs))
        return AsyncMock()

    monkeypatch.setattr(module, "discord_confirmation_hook", hook)
    msg = message()
    await cog.on_message(msg)
    confirmation_for = reply.await_args.kwargs["confirmation_for"]
    admitted = SimpleNamespace(account_id="acct-1")
    confirmation_for(admitted)
    ((channel, kwargs),) = hooks
    assert channel is msg.channel, "the card is posted in the person's DM"
    assert kwargs["tenant_id"] == tenants[0].id
    assert kwargs["account_id"] == "acct-1"
    assert kwargs["admission"] is admitted


async def test_dm_settings_opens_the_form_and_change_acts_on_the_current_conversation(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    msg = message()
    await cog.on_message(msg)
    row = await conversation(db_session_factory)
    asked = command(msg.channel)
    await cog.dm_settings.callback(cog, asked)
    asked.response.defer.assert_awaited_once_with()
    assert msg.channel.screen.said(COMMAND)[-1].startswith("You're talking to **private-0**")
    await press_button(shown(asked), "dmp:cancel", msg.channel)
    assert is_card(shown(asked), "private-0"), "closed, it is the card"
    panel = shown(await press_change(cog, msg.channel))
    await press_new(panel, msg.channel)
    assert (await conversation(db_session_factory)).scope_id != row.scope_id
    await cog.cog_unload()


async def test_dm_settings_outside_dms_shows_no_controls(db_session_factory, monkeypatch):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    in_guild = command(MagicMock(spec=discord.TextChannel))
    await cog.dm_settings.callback(cog, in_guild)
    assert "in your DMs" in in_guild.response.send_message.await_args.args[0]
    assert "view" not in in_guild.response.send_message.await_args.kwargs
    await cog.cog_unload()


async def test_dm_settings_before_any_message_asks_who_should_answer(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    asked = command()
    await cog.dm_settings.callback(cog, asked)
    form, screen = shown(asked), asked.channel.screen
    assert screen.said(COMMAND) == [module._WHO], "nothing to switch from yet"
    await press_button(form, "dmp:cancel", asked.channel)
    assert "Send a message to start one" in screen.said(COMMAND)[-1]
    await pick(
        shown(await press_change(cog, asked.channel, COMMAND)),
        "private-1 in Server 700000102",
        asked.channel,
    )
    assert is_card(screen.view(COMMAND), "private-1")
    assert (await conversation(db_session_factory)).tenant_id == tenants[1].id
    await cog.cog_unload()


async def test_a_server_that_refuses_a_first_message_leaves_the_others_one_press_away(
    db_session_factory, monkeypatch
):
    """One server out of credit must not keep the person from the agents of another."""
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch, count=2)
    admit = module.admit_cold_dm

    async def out_of_credit(*args, **kwargs):
        if kwargs["tenant_id"] == tenants[0].id:
            raise AdmissionDenied(reason="balance_depleted")
        return await admit(*args, **kwargs)

    monkeypatch.setattr(module, "admit_cold_dm", out_of_credit)
    msg = message()
    await cog.on_message(msg)
    msg.channel.send.assert_awaited_once()
    assert sent_text(msg.channel.send.await_args).endswith("Server: Server 700000101")
    panel = shown(await press_change(cog, msg.channel))
    await pick(panel, "private-1 in Server 700000102", msg.channel)
    assert is_card(msg.channel.screen.view(), "private-1"), "the refusal became the card"
    assert (await conversation(db_session_factory)).tenant_id == tenants[1].id
    await cog.cog_unload()


async def _card_from_turn(cog, msg, reply, admission):
    await cog.on_message(msg)
    card_for = reply.await_args.kwargs["card_for"]
    claimed = await conversation(cog.bot.runtime.sessionmaker)
    return await card_for(claimed)(admission, asyncio.Event())


async def test_dm_turn_card_rechecks_delivery_access_before_every_write(
    db_session_factory, monkeypatch
):
    from daimon.adapters.discord.lifecycle import DiscordTurnLifecycle
    from daimon.core.direct_messages import DirectMessageAccessRevoked

    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    delivery = AsyncMock()
    monkeypatch.setattr(module, "require_dm_delivery", delivery)
    await cog.on_message(message())
    row_reply = private_reply(await conversation(db_session_factory))
    admission = SimpleNamespace(
        grant=row_reply.grant,
        backend_revision=None,
        agent=SimpleNamespace(name="private-0", model=SimpleNamespace(id="claude-test")),
        shown=lambda *_args, **_kwargs: False,
        display_name=lambda fallback: fallback,
        answer_message_cap=5,
        is_admin=False,
        budget_channel_id=None,
    )
    card = await _card_from_turn(cog, message(102), reply, admission)
    assert isinstance(card, DiscordTurnLifecycle), "a DM turn gets the thread's progress card"
    delivery.reset_mock()
    await card.check_output()
    delivery.assert_awaited_once()
    delivery.side_effect = DirectMessageAccessRevoked("delivery_access_revoked", message="gone")
    with pytest.raises(AdmissionDenied):
        await card.check_output()
    delivery.side_effect = None
    with pytest.raises(AdmissionDenied):
        await card.check_output()
    assert delivery.await_count == 2, "a proved refusal closes the card for the rest of the turn"


@pytest.mark.parametrize(
    ("dm_pings", "pings"),
    [(False, True), (True, False), (True, True)],
    ids=["dm-off", "pings-off", "both-on"],
)
async def test_a_dm_answer_is_a_new_message_that_never_mentions_the_asker(
    db_session_factory, monkeypatch, dm_pings, pings
):
    """Whatever the completion pings, the answer is a new plain message under the card,
    which is then deleted: a card can never become the answer. A DM answer never
    mentions the asker, since a new DM notifies by itself."""
    from daimon.core.turn.state import TextBlock, TurnState

    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    posted: list[SimpleNamespace] = []

    async def send(*_args, **kwargs):
        sent = SimpleNamespace(
            id=900 + len(posted), kwargs=kwargs, edit=AsyncMock(), delete=AsyncMock()
        )
        posted.append(sent)
        return sent

    await cog.on_message(message())
    asked = message(102)
    asked.channel.send = send
    shown = {"dm_completion_pings": dm_pings, "completion_pings": pings}
    admission = SimpleNamespace(
        grant=private_reply(await conversation(db_session_factory)).grant,
        backend_revision=None,
        agent=SimpleNamespace(name="private-0", model=SimpleNamespace(id="claude-test")),
        shown=lambda key, *_args: shown.get(key, False),
        display_name=lambda fallback: fallback,
        answer_message_cap=5,
        is_admin=False,
        budget_channel_id=None,
    )
    card = await _card_from_turn(cog, asked, reply, admission)
    await card.post_initial()
    card_message = posted[-1]
    await card.on_terminal_success(TurnState(content=[TextBlock(kind="text", text="The answer")]))
    fresh = posted[posted.index(card_message) + 1 :]
    assert [m.kwargs["content"].split("\n")[0] for m in fresh] == ["The answer"]
    assert not any("<@999>" in str(m.kwargs.get("content", "")) for m in posted)
    assert card_message.delete.await_count == 1, "the card goes once the answer is up"


async def _new_in_thread(db_session_factory, monkeypatch, *, enabled: bool, owner_id: int):
    """Run /new in a thread of the first server, with the caller's live session there."""
    from daimon.core.features.service import set_workspace_feature
    from daimon.core.stores.identity import find_platform_principal
    from daimon.core.stores.thread_sessions import get_thread_session_by_id
    from daimon.testing.factories import make_thread_session

    cog, tenants, *_ = await setup(db_session_factory, monkeypatch)
    async with db_session_factory.begin() as session:
        principal = await find_platform_principal(
            session, tenant_id=tenants[0].id, platform="discord", external_id="999"
        )
        assert principal is not None, "setup made them"
        row = await make_thread_session(
            session,
            tenant=tenants[0],
            account=SimpleNamespace(id=principal.account_id),
            thread_id="4242",
        )
        await set_workspace_feature(
            session,
            None,
            tenant_id=tenants[0].id,
            platform="discord",
            key="thread_new",
            value="on" if enabled else "off",
            account_id=None,
            surface="cli",
        )
    cog.bot.user = SimpleNamespace(id=1)
    thread = MagicMock(spec=discord.Thread)
    thread.owner_id, thread.parent_id = owner_id, 77
    thread.guild = SimpleNamespace(id=int(tenants[0].external_id))
    asked = interaction(
        route=4242, channel=thread, guild_id=int(tenants[0].external_id), client=cog.bot
    )
    await cog.new.callback(cog, asked)
    async with db_session_factory() as session:
        after = await get_thread_session_by_id(session, id=row.id)
    await cog.cog_unload()
    return asked.response.send_message.await_args, after


async def test_new_in_a_thread_daimon_started_starts_fresh_when_thread_new_is_on(
    db_session_factory, monkeypatch
):
    sent, row = await _new_in_thread(db_session_factory, monkeypatch, enabled=True, owner_id=1)
    assert row is not None and row.fresh_start_requested_at is not None, (
        "the caller's session in the thread is marked to start fresh"
    )
    assert "Starting fresh" in "\n".join(component_text(sent.kwargs["view"].to_components())), (
        "the fresh-start notice"
    )


@pytest.mark.parametrize(("enabled", "owner_id"), [(False, 1), (True, 2)], ids=["off", "not-own"])
async def test_new_in_a_thread_is_refused_when_off_or_not_daimons_thread(
    db_session_factory, monkeypatch, enabled, owner_id
):
    sent, row = await _new_in_thread(
        db_session_factory, monkeypatch, enabled=enabled, owner_id=owner_id
    )
    assert row is not None and row.fresh_start_requested_at is None, "nothing is reset"
    assert "in your DMs" in sent.args[0], "the DM-only refusal, as before"


async def test_unknown_membership_does_not_close_the_dm_turn_card(db_session_factory, monkeypatch):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(message())
    admission = SimpleNamespace(
        grant=private_reply(await conversation(db_session_factory)).grant,
        backend_revision=None,
        agent=SimpleNamespace(name="private-0", model=SimpleNamespace(id="claude-test")),
        shown=lambda *_args, **_kwargs: False,
        display_name=lambda fallback: fallback,
        answer_message_cap=5,
        is_admin=False,
        budget_channel_id=None,
    )
    card = await _card_from_turn(cog, message(102), reply, admission)
    member = fetch.return_value
    fetch.return_value = Membership()
    await card.check_output()
    with pytest.raises(DaimonError) as refused:
        await card.check_output()
    assert not isinstance(refused.value, AdmissionDenied), (
        "a second unknown lookup refuses that write without closing the card"
    )
    fetch.return_value = member
    await card.check_output()
    fetch.return_value = Membership()
    await card.check_output()
    fetch.return_value = Membership(is_member=False)
    with pytest.raises(AdmissionDenied):
        await card.check_output()
    fetch.return_value = member
    with pytest.raises(AdmissionDenied):
        await card.check_output()


@pytest.mark.parametrize(
    "policy",
    [
        TenantAccessPolicy(invoker_user_ids=("111",)),
        TenantAccessPolicy(agent_rules={"private": AgentRule(invoker_role_ids=("456",))}),
    ],
    ids=["invoker", "agent"],
)
async def test_unknown_membership_still_closes_the_card_on_a_proved_denial(
    db_session_factory, monkeypatch, policy
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(message())
    admission = SimpleNamespace(
        grant=private_reply(await conversation(db_session_factory)).grant,
        backend_revision=None,
        agent=SimpleNamespace(name="private-0", model=SimpleNamespace(id="claude-test")),
        shown=lambda *_args, **_kwargs: False,
        display_name=lambda fallback: fallback,
        answer_message_cap=5,
        is_admin=False,
        budget_channel_id=None,
    )
    card = await _card_from_turn(cog, message(102), reply, admission)
    async with db_session_factory.begin() as session:
        await set_access_policy(session, tenant_id=tenants[0].id, policy=policy)
    member = fetch.return_value
    fetch.return_value = Membership()
    with pytest.raises(AdmissionDenied):
        await card.check_output()
    fetch.return_value = member
    with pytest.raises(AdmissionDenied):
        await card.check_output()


async def test_unknown_membership_refuses_a_write_once_the_source_is_sealed(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(message())
    admission = SimpleNamespace(
        grant=private_reply(await conversation(db_session_factory)).grant,
        backend_revision=None,
        agent=SimpleNamespace(name="private-0", model=SimpleNamespace(id="claude-test")),
        shown=lambda *_args, **_kwargs: False,
        display_name=lambda fallback: fallback,
        answer_message_cap=5,
        is_admin=False,
        budget_channel_id=None,
    )
    card = await _card_from_turn(cog, message(102), reply, admission)
    monkeypatch.setattr(dm_access, "source_is_sealed", lambda policy, row: True)
    fetch.return_value = Membership()
    with pytest.raises(AdmissionDenied):
        await card.check_output()
    assert await conversation(db_session_factory) is None, "the sealed conversation is quarantined"


async def test_recipient_policy_closes_the_dm_turn_card(db_session_factory, monkeypatch):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    delivery = AsyncMock()
    monkeypatch.setattr(module, "require_dm_delivery", delivery)
    await cog.on_message(message())
    grant = private_reply(await conversation(db_session_factory)).grant
    admission = SimpleNamespace(
        grant=grant,
        backend_revision=None,
        agent=SimpleNamespace(name="private-0", model=SimpleNamespace(id="claude-test")),
        shown=lambda *_args, **_kwargs: False,
        display_name=lambda fallback: fallback,
        answer_message_cap=5,
        is_admin=False,
        budget_channel_id=None,
    )
    card = await _card_from_turn(cog, message(102), reply, admission)
    cog.bot.runtime.settings.direct_message_policies = {
        tenants[0].id: DirectMessagePolicy(mode="disabled")
    }
    delivery.reset_mock()
    with pytest.raises(AdmissionDenied):
        await card.check_output()
    delivery.assert_not_awaited()


class _AnsweredCard:
    output_authorization = None
    delivered_answer_chunk_ids = ()

    def __init__(self, *, answered: bool, ended: bool, **built: object) -> None:
        self.was_answered = answered
        self.ended = self.outcome_shown = ended
        self.model_marked = False
        self.turn_id = built.get("turn_id")
        self.card_message_id = None
        self.message_ref = None if ended else SimpleNamespace(id=777)
        self.first_post_attempted = False
        self.card_discard_failed = False
        self.discard_for_retry = AsyncMock(return_value="777")

    def set_output_authorization(self, authorization) -> None:
        self.authorization = authorization


@pytest.mark.parametrize(
    ("answered", "ended"),
    [(True, True), (False, True), (False, False)],
    ids=["card-answered", "card-stopped", "recovered"],
)
async def test_answer_is_sent_as_text_only_when_the_card_shows_no_outcome(
    db_session_factory, monkeypatch, answered, ended
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(message())
    card = _AnsweredCard(answered=answered, ended=ended)
    monkeypatch.setattr(module, "DiscordTurnLifecycle", lambda **_: card)

    async def answer(deps, **kwargs):
        await kwargs["card_for"](await conversation(db_session_factory))(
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
        return private_reply(await conversation(db_session_factory), text="the answer")

    reply.side_effect = answer
    msg = message(102)
    await cog.on_message(msg)
    sent = [call.args[0] for call in msg.channel.send.await_args_list if call.args]
    assert ("the answer" in sent) is not ended, (
        "a card that answered or shows the stop is the outcome; text goes out only without one"
    )
    assert card.discard_for_retry.await_count == (0 if ended else 1), (
        "a card the answer did not come from would stay on Working"
    )


async def test_failed_turn_adds_no_second_error_under_an_ended_card(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(message())
    monkeypatch.setattr(
        module,
        "DiscordTurnLifecycle",
        lambda **kwargs: _AnsweredCard(answered=False, ended=True, **kwargs),
    )

    async def fail(deps, **kwargs):
        await kwargs["card_for"](await conversation(db_session_factory))(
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
        raise DaimonError("boom")

    reply.side_effect = fail
    msg = message(102)
    await cog.on_message(msg)
    msg.channel.send.assert_not_awaited()


@pytest.mark.parametrize(
    ("error", "words"),
    [
        (
            ProviderError("overloaded", retryable=True),
            "Daimon's AI service is busy.\n\nTry again in a minute.",
        ),
        (
            ProviderError("rate_limited", retryable=True, native_error_code="insufficient_quota"),
            "Daimon's account with its AI provider is out of credit.\n\nAsk whoever runs Daimon to top it up.",
        ),
    ],
    ids=["busy", "no credit"],
)
async def test_a_dm_the_ai_service_refuses_is_told_why(
    db_session_factory, monkeypatch, error, words
):
    cog, _, _, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(message())
    reply.side_effect = error
    msg = message(102)
    await cog.on_message(msg)
    msg.channel.send.assert_awaited_once()
    assert sent_text(msg.channel.send.await_args) == words


async def test_dm_turn_files_are_swept_into_the_dm_and_gated_by_dm_access(
    db_session_factory, monkeypatch
):
    from daimon.core.direct_messages import DirectMessageAccessRevoked

    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(message())

    async def answer(deps, **kwargs):
        row = await conversation(db_session_factory)
        return replace(private_reply(row), outputs=_FILES)

    reply.side_effect = answer
    delivery = AsyncMock()
    monkeypatch.setattr(module, "require_dm_delivery", delivery)
    msg = message(102)
    await cog.on_message(msg)

    schedule = cog.bot.schedule_dm_output_sweep
    schedule.assert_called_once()
    assert schedule.call_args.args == (msg.channel, _FILES)
    assert schedule.call_args.kwargs["owner"] == SweepOwner(tenants[0].id, True), (
        "the DM's files are recorded under its workspace, as a person's turn"
    )
    may_post = schedule.call_args.kwargs["may_post"]
    assert await may_post() is True
    delivery.side_effect = DirectMessageAccessRevoked("delivery_access_revoked", message="gone")
    assert await may_post() is False, "a revoked grant stops the next file"
    delivery.side_effect = None
    cog.bot.runtime.settings.direct_message_policies = {
        tenants[0].id: DirectMessagePolicy(mode="disabled")
    }
    assert await may_post() is False, "a recipient policy change stops the next file"


async def test_dm_turn_without_a_managed_agents_session_sends_no_files(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(message())
    await cog.on_message(message(102))
    cog.bot.schedule_dm_output_sweep.assert_not_called()


async def test_dm_card_edit_drops_the_transport_only_replacement_flag(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(message())
    built: dict[str, object] = {}

    def lifecycle(**kwargs):
        built.update(kwargs)
        return _AnsweredCard(answered=True, ended=True, **kwargs)

    monkeypatch.setattr(module, "DiscordTurnLifecycle", lifecycle)

    async def answer(deps, **kwargs):
        await kwargs["card_for"](await conversation(db_session_factory))(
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
        return private_reply(await conversation(db_session_factory))

    reply.side_effect = answer
    await cog.on_message(message(102))
    sent = MagicMock()
    sent.edit = AsyncMock()
    await built["edit"](sent, content="x", _allow_replacement=False)
    sent.edit.assert_awaited_once_with(content="x")


def dm_message(message_id=101, content="hello", attachments=(), snapshots=()):
    msg = message(message_id)
    msg.content = content
    msg.attachments = list(attachments)
    msg.message_snapshots = list(snapshots)
    msg.reference = None
    msg.add_reaction = AsyncMock()
    msg.remove_reaction = AsyncMock()
    return msg


def attachment(filename="photo.png", *, voice=False):
    att = MagicMock(spec=discord.Attachment)
    att.filename = filename
    att.size = 3
    att.is_voice_message.return_value = voice
    return att


def snapshot(content="forwarded words"):
    snap = MagicMock(spec=discord.MessageSnapshot)
    snap.content = content
    snap.embeds = []
    snap.attachments = [
        SimpleNamespace(filename="doc.pdf", url="https://cdn/doc", size=3, content_type=None)
    ]
    snap.created_at = datetime(2026, 4, 28, tzinfo=UTC)
    return snap


async def test_a_recovery_reseed_withholds_an_oversized_forwarded_image(
    db_session_factory, monkeypatch
):
    cog, _, _, reply = await setup(db_session_factory, monkeypatch)
    snap = snapshot()
    snap.attachments = [
        SimpleNamespace(
            filename="huge.jpg",
            url="https://cdn/huge.jpg",
            size=3,
            content_type="image/jpeg",
            width=12000,
            height=4000,
        )
    ]
    msg = dm_message(content="", snapshots=[snap])
    await cog.on_message(msg)
    kwargs = reply.await_args.kwargs
    assert 'oversized="true"' in kwargs["prefix"] and "https://cdn/huge.jpg" in kwargs["prefix"]
    again = await kwargs["reseed_prefix"]()
    assert 'oversized="true"' in again, "the agent still learns the image exists"
    assert "https://cdn/huge.jpg" not in again, "a replayed turn never carries the huge image"
    await cog.cog_unload()


async def test_an_image_only_dm_is_answered_with_the_picture(db_session_factory, monkeypatch):
    cog, _, _, reply = await setup(db_session_factory, monkeypatch)
    prepare = AsyncMock(return_value=("[attachment] photo.png", ["BLOCK"]))
    monkeypatch.setattr(module, "prepare_attachments", prepare)
    msg = dm_message(content="", attachments=[attachment()])
    await cog.on_message(msg)
    kwargs = reply.await_args.kwargs
    assert kwargs["image_blocks"] == ["BLOCK"], "the picture reaches the turn"
    assert kwargs["prefix"] == "[attachment] photo.png"
    assert kwargs["history_notes"] == ["[attachment: photo.png]"], "history keeps the name only"
    assert not any(
        sent_text(call) == module._EMPTY_NOTICE for call in msg.channel.send.await_args_list
    ), "a picture is something to answer"
    await cog.cog_unload()


async def test_a_data_file_dm_carries_its_link_without_blocks(db_session_factory, monkeypatch):
    cog, _, _, reply = await setup(db_session_factory, monkeypatch)
    monkeypatch.setattr(
        module, "prepare_attachments", AsyncMock(return_value=("[attachment] sales.csv", None))
    )
    await cog.on_message(dm_message(content="chart this", attachments=[attachment("sales.csv")]))
    kwargs = reply.await_args.kwargs
    assert kwargs["text"] == "chart this" and kwargs["image_blocks"] is None
    assert "sales.csv" in kwargs["prefix"]
    await cog.cog_unload()


async def test_a_forwarded_dm_passes_the_forward_as_untrusted(db_session_factory, monkeypatch):
    cog, _, _, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(dm_message(content="", snapshots=[snapshot()]))
    kwargs = reply.await_args.kwargs
    assert 'trust="untrusted"' in kwargs["prefix"] and "forwarded words" in kwargs["prefix"]
    assert kwargs["history_notes"] == ["[attachment: doc.pdf]", "[forwarded message]"]
    assert "https://cdn/doc" not in "".join(kwargs["history_notes"]), "history keeps no URLs"
    await cog.cog_unload()


async def test_a_reply_to_an_earlier_message_carries_that_message(db_session_factory, monkeypatch):
    cog, _, _, reply = await setup(db_session_factory, monkeypatch)
    earlier = MagicMock(spec=discord.Message)
    earlier.id = 50
    earlier.content = "the earlier answer"
    earlier.author = SimpleNamespace(id=1, bot=True, display_name="daimon")
    earlier.created_at = datetime(2026, 4, 28, tzinfo=UTC)
    earlier.attachments = []
    earlier.embeds = []
    earlier.message_snapshots = []
    earlier.jump_url = "https://discord.com/channels/@me/555/50"
    msg = dm_message(content="and then?")
    msg.reference = discord.MessageReference(
        message_id=50, channel_id=555, type=discord.MessageReferenceType.reply
    )
    msg.reference.resolved = earlier
    await cog.on_message(msg)
    assert "the earlier answer" in reply.await_args.kwargs["prefix"]
    await cog.cog_unload()


async def test_a_dm_voice_message_reaches_the_turn_as_an_attachment(
    db_session_factory, monkeypatch
):
    cog, _, _, reply = await setup(db_session_factory, monkeypatch)
    monkeypatch.setattr(module, "prepare_attachments", AsyncMock(return_value=("voice", None)))
    await cog.on_message(dm_message(content="", attachments=[attachment("voice.ogg", voice=True)]))
    assert reply.await_args.kwargs["history_notes"] == ["[attachment: voice.ogg]"]
    await cog.cog_unload()


async def test_a_dm_with_nothing_to_answer_keeps_the_notice(db_session_factory, monkeypatch):
    cog, _, _, reply = await setup(db_session_factory, monkeypatch)
    msg = dm_message(content="", attachments=[])
    await cog.on_message(msg)
    assert [sent_text(call) for call in msg.channel.send.await_args_list][
        -1
    ] == module._EMPTY_NOTICE
    reply.assert_not_awaited()
    await cog.cog_unload()


async def hold_first_reply(db_session_factory, reply):
    """Make the first turn wait until released, recording every turn's inputs."""
    gate, started = asyncio.Event(), asyncio.Event()
    turns = []

    async def answer(deps, **kwargs):
        turns.append(kwargs)
        if len(turns) == 1:
            started.set()
            await gate.wait()
        return private_reply(await conversation(db_session_factory))

    reply.side_effect = answer
    return gate, started, turns


async def test_messages_sent_during_a_reply_are_answered_in_one_turn(
    db_session_factory, monkeypatch
):
    cog, reply = await known_burst(db_session_factory, monkeypatch, 0.05)
    gate, started, turns = await hold_first_reply(db_session_factory, reply)
    first = dm_message(101, "one")
    running = asyncio.create_task(cog.on_message(first))
    await asyncio.wait_for(started.wait(), 5)
    second, third = dm_message(102, "two"), dm_message(103, "three")
    await asyncio.wait_for(cog.on_message(second), 1)
    await asyncio.wait_for(cog.on_message(third), 1)
    second.add_reaction.assert_awaited_once_with(module._SEEN_REACTION)
    gate.set()
    await asyncio.wait_for(running, 5)
    assert [t["text"] for t in turns] == ["one", "two\n\nthree"], "the burst is one turn"
    assert turns[1]["message_id"] == "102" and turns[1]["merged_message_ids"] == ("103",)
    second.remove_reaction.assert_awaited_once()
    await cog.cog_unload()


async def test_a_held_message_is_dropped_when_dm_me_moved_the_conversation(
    db_session_factory, monkeypatch
):
    from daimon.core.stores.direct_messages import DirectMessageConversation
    from sqlalchemy import update

    cog, reply = await known_burst(db_session_factory, monkeypatch, 0.05)
    gate, started, turns = await hold_first_reply(db_session_factory, reply)
    running = asyncio.create_task(cog.on_message(dm_message(101, "one")))
    await asyncio.wait_for(started.wait(), 5)
    held = dm_message(102, "two")
    await cog.on_message(held)
    async with db_session_factory() as session, session.begin():
        await session.execute(
            update(DirectMessageConversation)
            .where(DirectMessageConversation.route_key == "555")
            .values(scope_id="private-moved")
        )
    gate.set()
    await asyncio.wait_for(running, 5)
    assert [t["text"] for t in turns] == ["one"], "nothing is answered in the new conversation"
    assert sent_text(held.channel.send.await_args_list[-1]) == module._DROPPED_NOTICE
    held.remove_reaction.assert_awaited_once()
    await cog.cog_unload()


async def test_an_approval_reply_in_a_burst_stands_alone(db_session_factory, monkeypatch):
    cog, reply = await known_burst(db_session_factory, monkeypatch, 0.05)
    gate, started, turns = await hold_first_reply(db_session_factory, reply)
    running = asyncio.create_task(cog.on_message(dm_message(101, "one")))
    await asyncio.wait_for(started.wait(), 5)
    for number, text in ((102, "two"), (103, "yes"), (104, "three")):
        await cog.on_message(dm_message(number, text))
    gate.set()
    await asyncio.wait_for(running, 5)
    assert [t["text"] for t in turns] == ["one", "two", "yes", "three"]
    await cog.cog_unload()


async def test_a_cancelled_burst_is_dropped_with_a_notice(db_session_factory, monkeypatch):
    """A turn cut off at the end of the shutdown grace window tells its burst."""
    cog, reply = await known_burst(db_session_factory, monkeypatch, 0.05)
    gate, started, turns = await hold_first_reply(db_session_factory, reply)
    first = dm_message(101, "one")
    running = asyncio.create_task(cog.on_message(first))
    await asyncio.wait_for(started.wait(), 5)
    held = dm_message(102, "two")
    await cog.on_message(held)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running
    assert sent_text(first.channel.send.await_args_list[-1]) == module._DROPPED_NOTICE
    held.remove_reaction.assert_awaited_once_with(module._SEEN_REACTION, cog.bot.user)
    assert [t["text"] for t in turns] == ["one"], "nothing runs after the cancel"
    await cog.cog_unload()


async def known_burst(db_session_factory, monkeypatch, seconds):
    """A cog whose person already has a conversation open, and a wait of `seconds`."""
    cog, _, _, reply = await setup(db_session_factory, monkeypatch)
    await cog.on_message(dm_message(100, "hi"))
    assert reply.await_count == 1, "the conversation opened with one answered turn"
    monkeypatch.setattr(module, "debounce_seconds", AsyncMock(return_value=seconds))
    return cog, reply


def assert_eyes_off(cog, *messages):
    for msg in messages:
        msg.add_reaction.assert_awaited_once_with(module._SEEN_REACTION)
        msg.remove_reaction.assert_awaited_once_with(module._SEEN_REACTION, cog.bot.user)
    assert not cog._bursts._open, "no burst is left open"


async def in_its_wait(msg):
    """Let the burst `msg` opened reach its wait, so a later message joins it there."""
    for _ in range(200):
        if msg.add_reaction.await_count:
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the first message never started waiting")


async def test_an_unhandled_error_tells_the_rest_of_the_burst_it_was_not_sent(
    db_session_factory, monkeypatch
):
    """An error no turn handles ends the burst; every message left is told, eyes off."""
    cog, reply = await known_burst(db_session_factory, monkeypatch, 0.3)
    reply.side_effect = RuntimeError("a bug in the turn")
    one, approval = dm_message(101, "one"), dm_message(102, "yes")
    running = asyncio.create_task(cog.on_message(one))
    await in_its_wait(one)
    await cog.on_message(approval)
    with pytest.raises(RuntimeError):
        await asyncio.wait_for(running, 5)
    assert reply.await_count == 2, "the approval's own turn never ran after the error"
    assert sent_text(one.channel.send.await_args_list[-1]) == module._DROPPED_NOTICE
    assert_eyes_off(cog, one, approval)
    await cog.cog_unload()


async def test_a_failed_lookup_tells_the_burst_it_was_not_sent(db_session_factory, monkeypatch):
    """The conversation read before the wait fails after a second message joined."""
    from sqlalchemy.exc import OperationalError

    cog, reply = await known_burst(db_session_factory, monkeypatch, 3)
    release = asyncio.Event()

    async def unreachable(session, **kwargs):
        await release.wait()
        raise OperationalError("select", {}, Exception("database unreachable"))

    monkeypatch.setattr(module, "get_conversation", unreachable)
    one, two = dm_message(101, "one"), dm_message(102, "two")
    running = asyncio.create_task(cog.on_message(one))
    await asyncio.sleep(0.05)
    await cog.on_message(two)
    release.set()
    with pytest.raises(OperationalError):
        await asyncio.wait_for(running, 5)
    assert reply.await_count == 1, "no turn ran"
    assert sent_text(one.channel.send.await_args_list[-1]) == module._DROPPED_NOTICE
    assert one.channel.send.await_count == 1, "one notice for both messages"
    await cog.cog_unload()


@pytest.mark.parametrize("stop", ["drain", "unload"])
async def test_a_shutdown_mid_wait_answers_the_burst_at_once(db_session_factory, monkeypatch, stop):
    """A deploy goes unnoticed: a drain or an unload ends the wait and answers the burst."""
    cog, reply = await known_burst(db_session_factory, monkeypatch, 5)
    one, two = dm_message(101, "one"), dm_message(102, "two")
    running = asyncio.create_task(cog.on_message(one))
    await in_its_wait(one)
    await cog.on_message(two)
    if stop == "drain":
        await cog.on_drain()
    else:
        await cog.cog_unload()
    await asyncio.wait_for(running, 2)
    assert reply.await_count == 2 and reply.await_args.kwargs["text"] == "one\n\ntwo"
    assert all(sent_text(c) != module._DROPPED_NOTICE for c in one.channel.send.await_args_list)
    assert_eyes_off(cog, one, two)
    await cog.cog_unload()


async def test_a_burst_sent_before_dm_me_moved_the_conversation_is_dropped(
    db_session_factory, monkeypatch
):
    """/dm-me during the wait: the burst is not answered in the new conversation."""
    from daimon.core.stores.direct_messages import DirectMessageConversation
    from sqlalchemy import update

    cog, reply = await known_burst(db_session_factory, monkeypatch, 0.3)
    one = dm_message(101, "one")
    running = asyncio.create_task(cog.on_message(one))
    await in_its_wait(one)
    async with db_session_factory() as session, session.begin():
        await session.execute(
            update(DirectMessageConversation)
            .where(DirectMessageConversation.route_key == "555")
            .values(scope_id="private-moved")
        )
    await asyncio.wait_for(running, 5)
    assert reply.await_count == 1, "nothing is answered in the new conversation"
    assert sent_text(one.channel.send.await_args_list[-1]) == module._DROPPED_NOTICE
    assert_eyes_off(cog, one)
    await cog.cog_unload()


async def test_a_failed_turn_takes_the_eyes_off_the_burst(db_session_factory, monkeypatch):
    """A turn that fails with its own error notice still clears the burst's reactions."""
    cog, reply = await known_burst(db_session_factory, monkeypatch, 0.2)
    reply.side_effect = DaimonError("the turn failed")
    one, two = dm_message(101, "one"), dm_message(102, "two")
    running = asyncio.create_task(cog.on_message(one))
    await in_its_wait(one)
    await cog.on_message(two)
    await asyncio.wait_for(running, 5)
    assert reply.await_count == 2, "the burst ran as one turn"
    assert sent_text(one.channel.send.await_args_list[-1]) != module._DROPPED_NOTICE, (
        "the turn's own error is the notice"
    )
    assert_eyes_off(cog, one, two)
    await cog.cog_unload()


async def test_with_the_wait_off_a_message_sent_during_the_lookup_gets_its_own_turn(
    db_session_factory, monkeypatch
):
    """Off answers each message in its own turn; one that arrived meanwhile is only briefly marked."""
    cog, reply = await known_burst(db_session_factory, monkeypatch, 0)
    looked_up = asyncio.Event()
    real_read = module.get_conversation

    async def slow_read(session, **kwargs):
        if not looked_up.is_set():
            await looked_up.wait()
        return await real_read(session, **kwargs)

    monkeypatch.setattr(module, "get_conversation", slow_read)
    one, two = dm_message(101, "one"), dm_message(102, "two")
    running = asyncio.create_task(cog.on_message(one))
    await asyncio.sleep(0.05)
    await cog.on_message(two)
    looked_up.set()
    await asyncio.wait_for(running, 5)
    assert [c.kwargs["text"] for c in reply.await_args_list[1:]] == ["one", "two"], "a turn each"
    one.add_reaction.assert_not_awaited()
    two.add_reaction.assert_awaited_once_with(module._SEEN_REACTION)
    two.remove_reaction.assert_awaited_once_with(module._SEEN_REACTION, cog.bot.user)
    await cog.cog_unload()


def two_agents(cog, tenant):
    cog.agents[tenant.id] = [
        DmAgent(name, f"ag_{name}", AgentRef.of(name)) for name in ("private-0", "private-1")
    ]


async def route_dms(factory, tenant):
    """A rule, so the server routes DMs; without one only the default answers."""
    async with factory.begin() as session:
        await dm_access_store.add_rule(
            session, tenant_id=tenant.id, subject="everyone", subject_id=None,
            agent_name=None, locked=False, set_by=None, now=datetime.now(UTC),
        )  # fmt: skip


@pytest.mark.parametrize("default", ["private-0", None])
async def test_cold_dm_when_unrouted_then_only_the_default_answers(
    db_session_factory, monkeypatch, default
):
    """No rule or narrower grant: the default answers, else the guidance; never a dropdown."""
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    two_agents(cog, tenants[0])
    async with db_session_factory.begin() as session:
        await set_dm_agent_name(session, tenant_id=tenants[0].id, agent_name=default)
    msg = message()
    await cog.on_message(msg)
    if default is None:
        assert_generic_guidance(msg, tenants)
        assert await conversation(db_session_factory) is None, "nothing starts"
    else:
        assert (await answering(db_session_factory)) == "private-0", "the default"
        assert reply.await_count == 1, "it answers at once"
    await cog.cog_unload()


async def test_several_agents_offer_a_dropdown_and_remember_the_pick(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    two_agents(cog, tenants[0])
    await route_dms(db_session_factory, tenants[0])
    async with db_session_factory.begin() as session:
        await set_dm_agent_name(session, tenant_id=tenants[0].id, agent_name=None)
    msg = message()
    task = await offered(cog, msg)
    assert await conversation(db_session_factory) is None, "nothing starts before a choice"
    view = selector(msg)
    assert labels(view) == ["private-0", "private-1"]
    assert sent_text(msg.channel.send.await_args_list[0]) == "Who should answer?"
    assert not any(isinstance(i, discord.ui.Button) for i in view.walk_children())
    await answer_question(view, tenants[0], "private-1")
    await asyncio.wait_for(task, 5)
    assert reply.await_count == 1, "the message waited for the pick is answered"
    row = await conversation(db_session_factory)
    assert row is not None and row.tenant_id == tenants[0].id, "the choice starts the DM"
    async with db_session_factory() as session:
        saved = await dm_access_store.get_pick(
            session, tenant_id=tenants[0].id, account_id=row.account_id
        )
    assert saved is not None and saved.agent_name == "private-1", "the pick is remembered"
    await cog.cog_unload()


async def test_new_command_offers_the_agents_when_the_person_must_choose(
    db_session_factory, monkeypatch
):
    """With the agent they had gone and no default, /new asks rather than failing."""
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    await route_dms(db_session_factory, tenants[0])
    msg = message()
    await cog.on_message(msg)
    old = await conversation(db_session_factory)
    cog.agents[tenants[0].id] = [
        DmAgent(name, f"ag_{name}", AgentRef.of(name)) for name in ("private-1", "private-2")
    ]
    async with db_session_factory.begin() as session:
        await set_dm_agent_name(session, tenant_id=tenants[0].id, agent_name=None)
    asked = command(msg.channel)
    await cog.new.callback(cog, asked)
    panel = shown(asked)
    assert isinstance(panel, AgentPicker)
    assert msg.channel.screen.said(COMMAND) == [
        "**private-0** in **Server 700000101** can't answer your DMs right now.\n"
        "-# Switching starts a new conversation."
    ]
    assert (await conversation(db_session_factory)).scope_id == old.scope_id, "nothing yet"
    assert labels(panel) == ["private-1", "private-2"]
    await pick(panel, "private-1", msg.channel)
    new = await conversation(db_session_factory)
    assert new.scope_id != old.scope_id and new.tenant_id == old.tenant_id
    assert new.history == [] and reply.await_count == 1, "the new conversation starts empty"
    await cog.cog_unload()


async def test_a_lock_names_the_agent_and_skips_the_dropdown(db_session_factory, monkeypatch):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    two_agents(cog, tenants[0])
    async with db_session_factory.begin() as session:
        await dm_access_store.add_rule(
            session, tenant_id=tenants[0].id, subject="everyone", subject_id=None,
            agent_name="private-1", locked=True, set_by=None, now=datetime.now(UTC),
        )  # fmt: skip
    msg = message()
    await cog.on_message(msg)
    assert await conversation(db_session_factory) is not None, "the locked agent starts at once"
    assert (await answering(db_session_factory)) == "private-1", "the lock picks private-1"
    await cog.cog_unload()


async def test_a_lock_on_an_unavailable_agent_tells_the_person_they_lack_access(
    db_session_factory, monkeypatch
):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    async with db_session_factory.begin() as session:
        await dm_access_store.add_rule(
            session, tenant_id=tenants[0].id, subject="everyone", subject_id=None,
            agent_name="ghost", locked=True, set_by=None, now=datetime.now(UTC),
        )  # fmt: skip
    msg = message()
    await cog.on_message(msg)
    assert sent_text(msg.channel.send.await_args) == module.dm_permission_text("discord")
    assert await conversation(db_session_factory) is None, (
        "a lock never falls back to another agent"
    )


async def test_a_grant_that_lists_others_hides_the_agent(db_session_factory, monkeypatch):
    cog, tenants, fetch, reply = await setup(db_session_factory, monkeypatch)
    async with db_session_factory.begin() as session:
        await dm_access_store.set_grant(
            session, tenant_id=tenants[0].id, agent_name="private-0", who="listed",
            user_ids=["1"], group_ids=[], set_by=None, now=datetime.now(UTC),
        )  # fmt: skip
    msg = message()
    await cog.on_message(msg)
    assert_generic_guidance(msg, tenants)
    assert await conversation(db_session_factory) is None, "an unlisted person gets no DM"


@pytest.mark.parametrize(
    ("reason", "stopping", "reported"),
    [
        ("conversation_moved", False, ["dropped"]),
        ("burst_interrupted", False, []),
        ("conversation_moved", True, []),
    ],
)
async def test_a_dropped_dm_is_an_issue_unless_a_deploy_or_an_interruption_dropped_it(
    db_session_factory, monkeypatch, reason, stopping, reported
):
    """Deploys make no DM issues; an interrupted burst's own error is reported where it was."""
    cog, *_ = await setup(db_session_factory, monkeypatch)
    issues = AsyncMock()
    monkeypatch.setattr(module, "report_dm_issue", issues)
    monkeypatch.setattr(module, "is_shutting_down", lambda: stopping)
    msg = dm_message(101, "one")
    await cog._tell_dropped(msg, reason=reason, tenant_id=uuid.uuid4())
    assert [call.args[2] for call in issues.await_args_list] == reported
    if reported:
        assert issues.await_args.kwargs["user_id"] == str(msg.author.id), "with its person"
    assert sent_text(msg.channel.send.await_args_list[-1]) == module._DROPPED_NOTICE
    await cog.cog_unload()


async def test_the_person_is_told_before_the_issue_is_recorded(db_session_factory, monkeypatch):
    """A failing database delays only the issue, never the person's notice."""
    cog, *_ = await setup(db_session_factory, monkeypatch)
    order: list[str] = []
    msg = dm_message(101, "one")
    msg.channel.send.side_effect = lambda *_a, **_k: order.append("notice")

    async def issue(*_args, **_kwargs):
        order.append("issue")

    monkeypatch.setattr(module, "report_dm_issue", issue)
    monkeypatch.setattr(module, "is_shutting_down", lambda: False)
    await cog._tell_dropped(msg, reason="conversation_moved", tenant_id=uuid.uuid4())
    assert order == ["notice", "issue"], "the notice goes first"
    await cog.cog_unload()
