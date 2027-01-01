"""Daimon's own cards in a person's direct message: who may press them, and what a press does.

Every row is real: the conversation, the card, the membership rule. Only Discord is a fake.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
import structlog
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.commands.direct_messages import DirectMessageCog
from daimon.adapters.discord.credential_modals import EnvCredentialModal
from daimon.adapters.discord.posted_controls.host_call import HostCallControl
from daimon.adapters.discord.posted_controls.view import build_card_view
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.workflow_cards import WorkflowCardControl
from daimon.core.audience_facts import RoomFacts
from daimon.core.config import LongJobsSettings, McpSettings
from daimon.core.connections.model import Person
from daimon.core.continuity.timers import list_timers, schedule_timer
from daimon.core.continuity.wakes import poll_wakes_once
from daimon.core.credential_requests import mint_request_token
from daimon.core.direct_messages import reply_to_dm_result
from daimon.core.discord_card import component_text
from daimon.core.host_calls import card_custom_id, requested_call_card
from daimon.core.long_job_models import LongJob, LongJobManifest
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.posted_controls import card_for_request
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import host_call_cards, long_jobs
from daimon.core.stores.accounts import set_role
from daimon.core.stores.agent_files import list_agent_files
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.channel_budgets import set_channel_budget
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.direct_messages import (
    DirectMessageRow,
    set_dm_enabled,
    start_conversation,
)
from daimon.core.stores.dm_access import set_grant
from daimon.core.stores.domain import (
    ContinuationReason,
    CredentialRequestRow,
    FeatureTarget,
    Role,
)
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.task_continuations import record_continuation
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import ToolCall
from daimon.core.workflows import chat_cards
from daimon.testing.connect_contract import (
    AGENT,
    ANSWER,
    SOURCE,
    PrivateRooms,
    Who,
    private_rooms,
)
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from daimon.testing.outsiders import INTERNAL_ROLE, hold_audience
from daimon.testing.workflows import make_settings, make_world
from mux.testing.drivers.anthropic.ma_models import DEFAULT_AGENT_NAME
from pydantic import HttpUrl, SecretStr
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.typing import EventDict

from .harness import make_bot
from .shared_fakes import posted, press

GUILD, CHANNEL, MESSAGE = 111, 909, 444
ADMIN, MAYA, OTHER = 7, 9, 10
KEY = "a-value-nobody-else-reads"

UNKNOWN = "Daimon could not check that you are in Acme, so nothing was done. Try again in a minute."
LEFT = "You are no longer in Acme, so you can't use this card."
OVER = "This private conversation is over, so nothing was done."


def snowflake(spec: type[object], id: int) -> MagicMock:
    """A Discord object with its id."""
    made = MagicMock(spec=spec)
    made.id = id
    return made


@dataclass
class Dm:
    """Maya's direct message with the bot of a server, whose agent she talks to there."""

    bot: DaimonBot
    rooms: PrivateRooms
    tenant_id: uuid.UUID
    #: What Discord says of each person's membership; someone it does not list has left.
    members: dict[str, Membership]
    #: The edits of pressed messages, as the text they show.
    edits: list[str]
    #: Maya's direct message as Discord hands it to the bot, and what a notice there says.
    channel: MagicMock
    notices: list[str]

    @property
    def chat(self) -> DirectMessageRow:
        return self.rooms.chats["member"]

    @property
    def sessions(self) -> async_sessionmaker[AsyncSession]:
        return self.bot.runtime.sessionmaker

    async def poll(self) -> list[str]:
        """The answers posted when the bot looks for work that is due."""
        before = len(self.channel.send.call_args_list)
        await poll_wakes_once(
            self.sessions, platform="discord",
            open_thread=self.bot._open_wake_thread, now=datetime.now(UTC),  # pyright: ignore[reportPrivateUsage]
        )  # fmt: skip
        while tasks := list(self.bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(*tasks)
        sends = self.channel.send.call_args_list[before:]
        said = [text for call in sends if (text := call.kwargs.get("content") or "")]
        return [text.split("\n-# ")[0] for text in said]

    def interaction(self, user: int, view: discord.ui.LayoutView) -> Any:
        message = posted(view=view, id=MESSAGE)
        message.channel.id = CHANNEL
        message._state.http = self.bot.http  # pyright: ignore[reportPrivateUsage]
        it = press(message)
        it.user = snowflake(discord.User, user)
        it.client, it.channel_id, it.channel = self.bot, CHANNEL, message.channel
        it.type, it.guild = discord.InteractionType.component, None

        async def deferred(**_: object) -> None:
            it.response.is_done.return_value = True

        async def shown(**sent: Any) -> None:
            self.edits.append("\n".join(component_text(sent["view"].to_components())))

        it.response.defer.side_effect = deferred
        it.response.edit_message.side_effect = shown
        it.edit_original_response.side_effect = shown
        it.original_response = AsyncMock(return_value=message)
        return it


def posted_data() -> dict[str, Any]:
    return {
        "id": str(MESSAGE), "channel_id": str(CHANNEL), "type": 0, "content": "",
        "author": {"id": "1", "username": "daimon", "discriminator": "0", "avatar": None},
        "attachments": [], "embeds": [], "mentions": [], "mention_roles": [],
        "mention_everyone": False, "pinned": False, "tts": False, "components": [],
        "flags": 1 << 15, "timestamp": "2026-12-29T15:00:00+00:00", "edited_timestamp": None,
    }  # fmt: skip


@pytest.fixture
async def dm(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> AsyncIterator[Dm]:
    sessions = committing_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD))
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
        people: dict[Who, Person] = {}
        for who, user in (("admin", ADMIN), ("member", MAYA)):
            principal = await get_or_create_platform_principal(
                session, tenant_id=tenant.id, platform="discord", external_id=str(user)
            )
            people[cast("Who", who)] = Person(tenant.id, principal.account_id, "discord", str(user))
    channels: dict[Who, str] = {"admin": str(CHANNEL + 1), "member": str(CHANNEL)}
    rooms = await private_rooms(
        sessions, people, workspace_id=str(GUILD), channels=channels, routes=channels
    )
    members = {str(user): Membership(is_member=True) for user in (ADMIN, MAYA, OTHER)}

    async def member(_tenant: uuid.UUID, guild: str, user: str) -> Membership:
        if guild != str(GUILD):
            return Membership(is_member=False)
        return members.get(user, Membership(is_member=False))

    resolver = CachedMembershipResolver(member)
    turns = replace(rooms.turns, membership_resolver=resolver)
    # A server nobody runs: an approved call reaches for it, and says it could not.
    mcp = McpSettings(public_url=HttpUrl("http://127.0.0.1:9/mcp"), jwt_secret=SecretStr("s" * 32))
    runtime = DiscordRuntime(
        settings=make_settings().model_copy(update={"mcp": mcp}), anthropic=turns.anthropic, sessionmaker=sessions,
        notebook_rate_limiter=RateLimiter(max_requests=999), billing_config=None,
        deployment_default=DeploymentDefault(), resolver_cache=new_resolver_cache(),
        turn_deps=turns,
    )  # fmt: skip
    bot = make_bot(runtime)
    bot.runtime = runtime
    bot.membership_resolver = resolver  # pyright: ignore[reportAttributeAccessIssue]
    guild = snowflake(discord.Guild, GUILD)
    guild.name = "Acme"
    bot._connection._guilds = {GUILD: guild}  # pyright: ignore[reportPrivateUsage]
    await bot.add_cog(DirectMessageCog(bot))
    edits: list[str] = []

    async def edited(_channel: int, _message: int, *, params: Any) -> dict[str, Any]:
        edits.append("\n".join(component_text(params.payload["components"])))
        return posted_data()

    bot.http.edit_message = edited  # type: ignore[method-assign]
    bot.http.get_message = AsyncMock(return_value=posted_data())  # type: ignore[method-assign]
    channel, maya = snowflake(discord.DMChannel, CHANNEL), snowflake(discord.User, MAYA)
    notices: list[str] = []

    async def told(*, view: discord.ui.LayoutView, **_: object) -> None:
        notices.append("\n".join(component_text(view.to_components())))

    channel.send = AsyncMock(return_value=snowflake(discord.Message, 555))
    maya.create_dm, maya.send = AsyncMock(return_value=channel), told
    bot.fetch_user = AsyncMock(return_value=maya)  # type: ignore[method-assign]
    yield Dm(bot, rooms, tenant.id, members, edits, channel, notices)


async def replaced(dm: Dm) -> None:
    """Maya starts a new conversation in the same direct message."""
    new = dm.chat.model_copy(update={"scope_id": f"dm:{uuid.uuid4()}"})
    async with dm.sessions.begin() as session:
        await start_conversation(session, conversation=new)


# --- the three cards, each pressed as Discord delivers it ---


@dataclass
class Card:
    """One card in Maya's direct message; `press` answers whether what it asks for was done."""

    press: Callable[[int], Awaitable[None]]
    done: Callable[[], Awaitable[bool]]


async def approval(dm: Dm, *, admin: bool = False, server: uuid.UUID | None = None) -> Card:
    tenant_id = server or dm.tenant_id
    async with dm.sessions.begin() as session:
        made = await host_call_cards.create_card(
            session, tenant_id=tenant_id, origin_id=uuid.uuid4(),
            requester_account_id=dm.chat.account_id, requester_platform_user_id=str(MAYA),
            platform="discord", channel_id=str(CHANNEL), thread_id=dm.chat.scope_id,
            executing_agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT),
            executing_ma_agent_id=AGENT, agent_name="helper", tool_name="delete_allowance",
            args_digest="d1", reference={"args": {"allowance_id": "a1"}, "admin": admin},
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
        )  # fmt: skip
        assert made is not None, "the call is recorded"
        await host_call_cards.mark_posted(session, card_id=made.row.id, message_id=str(MESSAGE))
    view = build_card_view(requested_call_card(made.row))

    async def pressed(user: int) -> None:
        button = discord.ui.Button[discord.ui.LayoutView](
            custom_id=card_custom_id(made.row.id, "approve")
        )
        await HostCallControl(button).callback(dm.interaction(user, view))

    async def done() -> bool:
        async with dm.sessions() as session:
            now = await host_call_cards.get_card(session, tenant_id=tenant_id, card_id=made.row.id)
        return now is not None and now.status == "approved"

    return Card(pressed, done)


async def key_form(dm: Dm, *, server: uuid.UUID | None = None) -> Card:
    tenant_id = server or dm.tenant_id
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT)
    async with dm.sessions.begin() as session:
        row: CredentialRequestRow = await create_credential_request(
            session, token=mint_request_token(), kind="env", tenant_id=tenant_id,
            agent_id=agent_id, account_id=dm.chat.account_id, target="TOGGL_TOKEN",
            mcp_server_url=None, requester_platform_user_id=str(MAYA), channel_id=str(CHANNEL),
            platform="discord", parent_channel_id=str(CHANNEL), origin_thread_id=dm.chat.scope_id,
            posted_message_id=str(MESSAGE), expires_at=datetime.now(UTC) + timedelta(minutes=10),
            idempotency_key=uuid.uuid4(), target_ma_agent_id=AGENT, target_name="helper",
            requested_work="log my hours",
        )  # fmt: skip

    async def pressed(user: int) -> None:
        view = build_card_view(card_for_request(row, state="requested"))
        modal = EnvCredentialModal(runtime=dm.bot.runtime, request_row=row)
        modal.value_input._value = KEY  # pyright: ignore[reportPrivateUsage]
        await modal.on_submit(dm.interaction(user, view))

    async def done() -> bool:
        async with dm.sessions() as session:
            files = await list_agent_files(session, tenant_id=tenant_id, agent_id=agent_id)
        return [file.key for file in files] == ["TOGGL_TOKEN"]

    return Card(pressed, done)


CARDS = pytest.mark.parametrize("make", [approval, key_form], ids=lambda make: make.__name__)


@CARDS
async def test_a_card_in_ones_own_dm_does_what_it_asks_when_its_requester_presses(
    dm: Dm, make: Callable[[Dm], Awaitable[Card]]
) -> None:
    card = await make(dm)
    await card.press(MAYA)
    assert await card.done(), dm.edits
    assert not any(KEY in shown for shown in dm.edits), "the value is never shown"


@CARDS
@pytest.mark.parametrize(
    ("member", "said"),
    [(Membership(), UNKNOWN), (Membership(is_member=False), LEFT)],
    ids=["unknown", "left"],
)
async def test_a_card_in_a_dm_does_nothing_unless_its_presser_is_in_its_server_now(
    dm: Dm, make: Callable[[Dm], Awaitable[Card]], member: Membership, said: str
) -> None:
    card = await make(dm)
    dm.members[str(MAYA)] = member
    await card.press(MAYA)
    assert not await card.done(), "nothing is approved or saved"
    assert dm.edits and dm.edits[-1].endswith(said), dm.edits


@CARDS
async def test_a_card_in_a_dm_is_nobody_elses_to_press(
    dm: Dm, make: Callable[[Dm], Awaitable[Card]]
) -> None:
    card = await make(dm)
    await card.press(OTHER)
    assert not await card.done(), "another member's press does nothing"
    await card.press(MAYA)
    assert await card.done(), "and does not use the card up"


@CARDS
async def test_a_card_of_a_replaced_conversation_says_so_and_does_nothing(
    dm: Dm, make: Callable[[Dm], Awaitable[Card]]
) -> None:
    card = await make(dm)
    await replaced(dm)
    await card.press(MAYA)
    assert not await card.done(), "nothing is approved or saved"
    assert OVER in dm.edits[-1] and "Ask Daimon again." in dm.edits[-1], dm.edits
    assert "Approved" not in dm.edits[-1], dm.edits


@pytest.mark.parametrize("make", [approval, key_form], ids=lambda make: make.__name__)
async def test_a_card_of_another_server_asks_that_server_who_presses(dm: Dm, make: Any) -> None:
    """Maya's conversation is with Acme, which says nothing of a server she is not in."""
    async with dm.sessions.begin() as session:
        other = await make_tenant(session, platform="discord", workspace_id="222")
    card = await make(dm, server=other.id)
    await card.press(MAYA)
    assert not await card.done(), "nothing is approved or saved"
    assert "You are no longer in" in dm.edits[-1], dm.edits


@pytest.mark.parametrize("admin", [False, True])
async def test_an_approval_that_needs_an_admin_reads_it_from_the_server_now(
    dm: Dm, admin: bool
) -> None:
    card = await approval(dm, admin=True)
    dm.members[str(MAYA)] = Membership(is_member=True, is_admin=admin)
    await card.press(MAYA)
    assert await card.done() is admin, dm.edits


async def test_an_answered_approval_in_a_dm_names_its_server(dm: Dm) -> None:
    card = await approval(dm)
    await card.press(MAYA)
    assert "Server: Acme" in dm.edits[-1], dm.edits


# --- workflow cards: they belong to a workflow, not to a conversation ---


@pytest.mark.parametrize(
    ("member", "said"),
    [
        (Membership(is_member=True), None),
        (Membership(), UNKNOWN),
        (Membership(is_member=False), LEFT),
    ],
    ids=["member", "unknown", "left"],
)
@pytest.mark.parametrize("action", ["pause", "run"])
async def test_a_workflow_card_in_a_dm_acts_only_for_someone_in_its_server_now(
    dm: Dm, member: Membership, said: str | None, action: str
) -> None:
    async with dm.sessions() as session:
        tenant = await get_tenant(session, dm.tenant_id)
        await set_role(session, dm.chat.account_id, Role.ADMIN)
        world = await make_world(session, {"f": {"kind": "finish"}}, "f", tenant=tenant)
    dm.members[str(MAYA)] = member
    view = build_card_view(chat_cards.notice("The workflow"))
    it = dm.interaction(MAYA, view)
    sent: list[str] = []

    async def send(**kwargs: Any) -> Any:
        sent.append("\n".join(component_text(kwargs["view"].to_components())))
        message = snowflake(discord.Message, 555)
        message.channel = it.channel
        return message

    it.channel.send = send
    button = discord.ui.Button[discord.ui.LayoutView](custom_id=f"wfc:{world.workflow_id}:{action}")
    await WorkflowCardControl(button).callback(it)
    if said is not None:
        assert dm.edits[-1].endswith(said) and not sent, (dm.edits, sent)
    elif action == "run":
        assert sent and "Server: Acme" in sent[0], (dm.edits, sent)
    else:
        assert "Server: Acme" in dm.edits[-1] and "Paused" in dm.edits[-1], dm.edits


# --- going on: what a card or a finished job lets the agent do next ---


async def queued(
    dm: Dm,
    reason: ContinuationReason,
    *,
    attended: bool = True,
    agent: tuple[str, str] = (AGENT, "helper"),
) -> uuid.UUID:
    """Work that waits for Maya's private chat, as the code that queues `reason` writes it."""
    key = uuid.uuid4()
    async with dm.sessions.begin() as session:
        await record_continuation(
            session, tenant_id=dm.tenant_id, platform="discord", parent_channel_id=str(CHANNEL),
            thread_id=dm.chat.scope_id, requester_account_id=dm.chat.account_id,
            requester_external_user_id=str(MAYA), target_ma_agent_id=agent[0], target_name=agent[1],
            reason=reason, idempotency_key=key, requested_work="log my hours", attended=attended,
            available_at=None if reason == "task_handoff" else datetime.now(UTC),
        )  # fmt: skip
    return key


async def finished_job(dm: Dm) -> None:
    now = datetime.now(UTC)
    limits = LongJobsSettings()
    job = LongJob(
        id=uuid.uuid4(), tenant_id=dm.tenant_id, owner_account_id=dm.chat.account_id,
        owner_external_user_id=str(MAYA), agent_id=AGENT, agent_name="helper", agent_version=1,
        environment_id="env_a", environment_updated_at=now, platform="discord",
        parent_channel_id=str(CHANNEL), thread_id=dm.chat.scope_id, parent_session_id="ses_a",
        tool_use_id="tool_a", command="sleep 600", title="fit", deadline_minutes=60,
        max_usd=Decimal("5"), state="queued", version=0, created_at=now,
    )  # fmt: skip
    async with dm.sessions.begin() as session:
        await set_feature_value(
            session, tenant_id=dm.tenant_id, target=FeatureTarget("workspace"), key="long_jobs",
            value="on", set_by=None, surface="chat",
        )  # fmt: skip
        await long_jobs.register(session, job, ceilings=limits)
        [running] = await long_jobs.claim(
            session, tenant_id=dm.tenant_id, owner="executor", now=now, ceilings=limits
        )
        assert await long_jobs.finish(
            session, running, state="succeeded", now=now,
            manifest=LongJobManifest(exit_code=0, summary="r2 is 0.93", output_files=[]),
        ), "the job ends"  # fmt: skip


async def talked(dm: Dm) -> None:
    """Maya wrote here before and was answered, in the conversation she opened from a channel.
    Its session is billed to that channel."""
    assert dm.chat.source_channel_id not in (None, dm.chat.channel_id)
    earlier = discord.utils.time_snowflake(datetime.now(UTC) - timedelta(minutes=1))
    reply = await reply_to_dm_result(
        dm.bot.runtime.turn_deps, platform="discord", route_key=dm.chat.route_key,
        external_user_id=str(MAYA), message_id=str(earlier), expected_scope_id=dm.chat.scope_id,
        text="Good morning", role=Role.USER, verified_membership=True,
        platform_channel_id=dm.chat.channel_id,
    )  # fmt: skip
    assert reply is not None and len(dm.rooms.asked()) == 1, "the earlier turn ran"
    dm.rooms.sent.clear()


def _say_where_private_sessions_run(connection: Connection) -> None:
    with Operations.context(MigrationContext.configure(connection)):
        load_migration("private_session_place").upgrade()


async def pressed_approval(dm: Dm) -> None:
    await (await approval(dm)).press(MAYA)


async def saved_key(dm: Dm) -> None:
    await (await key_form(dm)).press(MAYA)


async def github_ready(dm: Dm) -> None:
    await queued(dm, "github_access_ready")


async def handed_over(dm: Dm) -> None:
    await queued(dm, "task_handoff")


@pytest.mark.parametrize(
    ("start", "told"),
    [
        (pressed_approval, "delete_allowance"),
        (saved_key, "log my hours"),
        (github_ready, "log my hours"),
        (finished_job, "r2 is 0.93"),
        (handed_over, "log my hours"),
    ],
    ids=lambda value: getattr(value, "__name__", ""),
)
@pytest.mark.parametrize("before", [False, True], ids=["first turn", "later turn"])
async def test_the_agent_goes_on_in_the_dm_once_with_what_waited(
    dm: Dm, start: Callable[[Dm], Awaitable[None]], told: str, before: bool
) -> None:
    if before:
        await talked(dm)
    await start(dm)
    answers = await dm.poll()
    assert answers == [ANSWER], (answers, dm.notices, dm.channel.send.call_args_list)
    [asked] = dm.rooms.asked()
    assert told in asked, asked
    assert await dm.poll() == [] and len(dm.rooms.asked()) == 1, "and only once"


@pytest.mark.parametrize("newest", ["live", "dead"])
async def test_an_approved_call_starts_in_a_conversation_from_before_sessions_kept_their_place(
    dm: Dm, newest: str
) -> None:
    await talked(dm)
    async with dm.sessions.begin() as session:
        await session.execute(
            text(
                "UPDATE thread_sessions SET origin_platform = NULL, origin_channel_id = NULL, "
                "origin_thread_id = NULL, status = :newest"
            ),
            {"newest": newest},
        )
        connection = await session.connection()
        await connection.run_sync(_say_where_private_sessions_run)
        repaired = await session.execute(
            text(
                "SELECT origin_platform, origin_channel_id, origin_thread_id, public_thread "
                "FROM thread_sessions"
            )
        )
        assert tuple(repaired.one()) == ("discord", str(CHANNEL), dm.chat.scope_id, False)
    await pressed_approval(dm)
    assert await dm.poll() == [ANSWER], dm.notices
    [asked] = dm.rooms.asked()
    assert "delete_allowance" in asked


async def ended(dm: Dm) -> list[tuple[str, str | None]]:
    """How each piece of queued work ended: its stored status, and why it was skipped."""
    async with dm.sessions() as session:
        rows = await session.execute(
            text("SELECT status, skip_reason FROM task_continuations ORDER BY created_at")
        )
        return [(status, reason) for status, reason in rows]


async def its_wait_is_over(dm: Dm) -> None:
    async with dm.sessions.begin() as session:
        due = {"due": datetime.now(UTC)}
        await session.execute(text("UPDATE task_continuations SET available_at = :due"), due)


async def sessions_made(dm: Dm) -> int:
    async with dm.sessions() as session:
        return await session.scalar(text("SELECT count(*) FROM thread_sessions")) or 0


async def open_to_one_group(dm: Dm) -> None:
    """The agent that answers here is for the people of group 77 in direct messages."""
    async with dm.sessions.begin() as session:
        await set_grant(
            session, tenant_id=dm.tenant_id, agent_name=DEFAULT_AGENT_NAME, who="listed",
            user_ids=[], group_ids=["77"], set_by=None, now=datetime.now(UTC),
        )  # fmt: skip


def cards(dm: Dm) -> list[discord.ui.LayoutView]:
    sends = [call.kwargs for call in dm.channel.send.call_args_list]
    return [sent["view"] for sent in sends if sent.get("view")]


@pytest.mark.parametrize(
    "start",
    [github_ready, finished_job, pressed_approval],
    ids=["a repo", "a job", "an approved call"],
)
async def test_queued_work_of_someone_who_left_the_agents_group_starts_no_turn(
    dm: Dm, start: Callable[[Dm], Awaitable[object]]
) -> None:
    """Her right to the agent in direct messages is asked before the turn, not only before its
    answer. She waits for none of it, so nothing is said."""
    await open_to_one_group(dm)
    dm.members[str(MAYA)] = Membership(is_member=True, role_ids=("77",))
    await start(dm)
    dm.members[str(MAYA)] = Membership(is_member=True)
    before = await sessions_made(dm)
    assert await dm.poll() == []
    assert dm.rooms.asked() == [] and await sessions_made(dm) == before and cards(dm) == []
    assert [status for status, _ in await ended(dm)] == ["skipped"]
    assert await dm.poll() == []


async def test_work_for_an_agent_that_left_is_told_though_the_new_one_is_closed_to_the_person(
    dm: Dm,
) -> None:
    await open_to_one_group(dm)
    await queued(dm, "github_access_ready", agent=("agent_01Old", "old-helper"))
    assert await dm.poll() == [] and dm.rooms.asked() == [], "no turn runs"
    assert dm.notices == [
        "Work here was queued for old-helper, but test-agent answers here now.\n"
        "It did not run.\nAsk again and the current agent will pick it up.\n\nServer: Acme"
    ]


@contextmanager
def once_logged(event: str, happens: Callable[[], None]) -> Iterator[None]:
    """`happens` as soon as the code logs `event`."""

    def seen(_logger: object, _method: str, entry: EventDict) -> EventDict:
        if entry["event"] == event:
            happens()
        return entry

    processors = structlog.get_config()["processors"]
    processors.insert(0, seen)
    try:
        yield
    finally:
        processors.remove(seen)


async def test_work_waits_when_discord_stops_answering_once_it_is_admitted(dm: Dm) -> None:
    """Her roles are not known then, which is not the same as having none: where outsiders are
    told apart, she would be taken for one and the work would end without a word."""
    now = datetime.now(UTC)
    async with dm.sessions.begin() as session:
        await hold_audience(session, dm.tenant_id)
        await publish_facts(
            session, tenant_id=dm.tenant_id, now=now, fresh_until=now + timedelta(hours=1),
            rooms={SOURCE: StoredRoom(RoomFacts(contained=False, narrow=False))},
        )  # fmt: skip
    insider = Membership(is_member=True, role_ids=(INTERNAL_ROLE,))
    dm.members[str(MAYA)] = insider
    await github_ready(dm)
    silent = Membership()
    # The last thing that admission does.
    with once_logged("turn.admission_timing", lambda: dm.members.update({str(MAYA): silent})):
        assert await dm.poll() == [] and dm.rooms.asked() == [], "no turn runs"
    assert dm.members[str(MAYA)] is silent, "it was admitted first"
    assert await ended(dm) == [("pending", None)]
    dm.members[str(MAYA)] = insider
    await its_wait_is_over(dm)
    assert await dm.poll() == [ANSWER], (dm.notices, await ended(dm))
    assert len(dm.rooms.asked()) == 1, "it was not lost, and runs once"


async def test_a_timer_can_be_set_in_a_dm_opened_from_a_channel(dm: Dm) -> None:
    """It answers in a conversation of its own, so the one it was set in may be paid elsewhere."""
    await talked(dm)
    timer = await schedule_timer(
        dm.sessions, tenant_id=dm.tenant_id, platform="discord", parent_channel_id=str(CHANNEL),
        thread_id=dm.chat.scope_id, requester_account_id=dm.chat.account_id,
        requester_external_user_id=str(MAYA), target_ma_agent_id=AGENT, target_name="helper",
        note="log my hours", fire_at=datetime.now(UTC) + timedelta(hours=1),
    )  # fmt: skip
    waiting = await list_timers(dm.sessions, tenant_id=dm.tenant_id, account_id=dm.chat.account_id)
    assert [(row.idempotency_key, row.status) for row in waiting] == [(timer, "pending")]


@pytest.mark.parametrize(
    "start", [pressed_approval, github_ready, finished_job], ids=lambda s: s.__name__
)
@pytest.mark.parametrize("limit", [5, 0], ids=["has room", "used up"])
async def test_work_in_a_dm_is_paid_by_the_channel_the_dm_came_from(
    dm: Dm, start: Callable[[Dm], Awaitable[None]], limit: int
) -> None:
    async with dm.sessions.begin() as session:
        await set_channel_budget(
            session, tenant_id=dm.tenant_id, platform="discord", channel_id=SOURCE,
            limit_usd=Decimal(limit), window="monthly", starts_at=None, ends_at=None,
            set_by_account_id=None,
        )  # fmt: skip
    await start(dm)
    answers = await dm.poll()
    sends = [call.kwargs for call in dm.channel.send.call_args_list]
    views = [component_text(sent["view"].to_components()) for sent in sends if sent.get("view")]
    said = "\n".join([*answers, *(line for view in views for line in view)])
    async with dm.sessions() as session:
        paid = (await session.scalars(text("SELECT channel_id FROM usage_events"))).all()
    if limit:
        assert ANSWER in said and paid == [SOURCE], (said, paid)
    else:
        assert "The channel budget for this conversation is used up." in said, said
        assert dm.rooms.asked() == [] and paid == [], "no turn runs"
    sent = dm.channel.send.call_count
    assert await dm.poll() == [] and dm.channel.send.call_count == sent, "and it is settled"


async def _left(dm: Dm) -> None:
    dm.members[str(MAYA)] = Membership(is_member=False)


async def _dms_off(dm: Dm) -> None:
    async with dm.sessions.begin() as session:
        await set_dm_enabled(session, tenant_id=dm.tenant_id, enabled=False)


@pytest.mark.parametrize("start", [pressed_approval, finished_job], ids=lambda s: s.__name__)
@pytest.mark.parametrize("end", [replaced, _left, _dms_off], ids=lambda end: end.__name__)
async def test_nothing_goes_on_where_the_person_may_not_read_it_any_more(
    dm: Dm, start: Callable[[Dm], Awaitable[None]], end: Callable[[Dm], Awaitable[None]]
) -> None:
    await start(dm)
    await end(dm)
    assert await dm.poll() == [] and dm.rooms.asked() == [], "no turn runs"
    assert not dm.channel.send.called, "and nothing is posted"


async def test_nothing_goes_on_in_a_conversation_replaced_while_its_turn_waits(dm: Dm) -> None:
    await github_ready(dm)
    assert await dm.rooms.while_it_waits("member", dm.poll, lambda: replaced(dm)) == []
    assert dm.rooms.asked() == [], "no turn runs"
    assert not dm.channel.send.called and dm.notices == [], "and nothing is posted"


async def test_two_approvals_whose_turns_overlap_are_one_turn(dm: Dm) -> None:
    """The second was still to run when its turn began to wait for the first one's."""
    await pressed_approval(dm)
    await pressed_approval(dm)

    async def both_started() -> bool:
        async with dm.sessions() as session:
            started = text("SELECT count(started_at) FROM task_continuations")
            return await session.scalar(started) == 2

    async def second_poll() -> None:
        later = asyncio.create_task(dm.poll())
        assert await eventually(both_started), "both turns are on their way"
        overlapping.append(later)

    overlapping: list[asyncio.Task[list[str]]] = []
    said = await dm.rooms.while_it_waits("member", dm.poll, second_poll)
    await asyncio.gather(*overlapping)
    assert said == [ANSWER] and len(dm.rooms.asked()) == 1, "one turn runs both calls"
    async with dm.sessions() as session:
        rows = await session.execute(
            text("SELECT status, skip_reason FROM task_continuations ORDER BY created_at")
        )
        assert sorted(tuple(row) for row in rows) == [
            ("delivered", None), ("skipped", "skip_superseded")
        ]  # fmt: skip


@pytest.mark.parametrize("start", [pressed_approval, finished_job], ids=lambda s: s.__name__)
async def test_work_waits_while_membership_cannot_be_read_and_runs_after(
    dm: Dm, start: Callable[[Dm], Awaitable[None]]
) -> None:
    await start(dm)
    dm.members[str(MAYA)] = Membership()
    assert await dm.poll() == [] and dm.rooms.asked() == [], "an unread membership runs nothing"
    dm.members[str(MAYA)] = Membership(is_member=True)
    await its_wait_is_over(dm)
    assert await dm.poll() == [ANSWER], dm.notices
    assert len(dm.rooms.asked()) == 1, "it was not lost, and runs once"


async def test_a_finished_jobs_report_may_not_ask_for_an_approval(dm: Dm) -> None:
    """Nobody waits on it, so a call that needs a yes is refused and no card is posted."""
    await finished_job(dm)
    dm.rooms.calls.append(
        ToolCall(tool_use_id="tu_1", server_name="issues", tool_name="create_issue", input={})
    )
    assert await dm.poll() == [ANSWER], dm.notices
    assert dm.rooms.answers() == ["deny"], dm.rooms.answers()
