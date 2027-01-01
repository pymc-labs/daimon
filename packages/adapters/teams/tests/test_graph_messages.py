"""Messages Graph reports from private channels: parsed, claimed once, routed as Bot Framework's.

The turn and participation paths are recorded, not run; `handle_graph_message`
gets the message Graph would return, so only routing is under test.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.teams.admissions import HOLDING, admission_channel
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.identity import DENIED
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.domain import FeatureTarget, TeamsChannelSubscriptionRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.teams_graph import GraphMessage
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.teams_claims import end_process
from microsoft_teams.api import MessageActivity
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .conftest import (
    AAD_OBJECT_ID,
    BOT_CLIENT_ID,
    ENTRA_TENANT_ID,
    SERVICE_URL,
    TEAM_GROUP_ID,
    FakeSender,
    bot_token,
    build_teams_runtime,
    make_channel_activity,
    shown_text,
)

pytestmark = pytest.mark.usefixtures("provisioned_tenant")


@pytest.fixture
def db_session_factory(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine
) -> async_sessionmaker[AsyncSession]:
    """A connection per session, as in production: admission claims overlap other writes.

    `db_session` wipes the schema first.
    """
    return async_sessionmaker(db_nullpool_engine, expire_on_commit=False)


TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)
PRIVATE = "19:private-1@thread.tacv2"
ROOT = "1700000000001"
CHANNEL = TeamsChannelSubscriptionRow(
    tenant_id=TENANT,
    channel_id=PRIVATE,
    team_id="19:team@thread.tacv2",
    group_id=TEAM_GROUP_ID,
    channel_type="private",
    channel_name="Secret",
    team_name="Team",
    bot_name="Daimon",
    service_url=SERVICE_URL,
    subscription_id="sub-1",
    client_state_sha256=b"h" * 32,
    expires_at=datetime(2026, 1, 4, tzinfo=UTC),
    last_message_id=None,
    last_message_at=None,
)


def _graph(
    id: str,
    html: str,
    *,
    reply_to: str | None = ROOT,
    sender: dict[str, Any] | None = None,
    **extra: Any,
) -> GraphMessage:
    """A Graph `chatMessage` by a person in `PRIVATE`, a reply under `ROOT` unless told."""
    user = {"id": AAD_OBJECT_ID, "displayName": "Ada", "tenantId": ENTRA_TENANT_ID}
    return GraphMessage.model_validate(
        {
            "id": id,
            "messageType": "message",
            "createdDateTime": "2026-01-01T00:00:00Z",
            "replyToId": reply_to,
            "from": sender if sender is not None else {"user": user},
            "body": {"contentType": "html", "content": html},
        }
        | extra
    )


def _app(factory: async_sessionmaker[AsyncSession], sender: FakeSender | None = None) -> TeamsApp:
    return TeamsApp(
        runtime=build_teams_runtime(factory),
        sender=sender or FakeSender(),
        commands={},
        bot_token=bot_token,
    )


class Routed:
    """What reached the turn and participation paths, in order."""

    def __init__(self, teams: TeamsApp) -> None:
        self.teams = teams
        self.paths: list[tuple[str, Any]] = []

    async def graph(self, message: GraphMessage, *, mentions: bool = False) -> None:
        await self._run(self.teams.handle_graph_message(message, CHANNEL, mentions=mentions))

    async def boot(self) -> None:
        """Start the app, so it reclaims what an exited one held."""
        await self._run(self.teams.start())

    async def bot_framework(self, payload: dict[str, object]) -> None:
        activity = MessageActivity.model_validate(payload)
        ctx = SimpleNamespace(
            activity=activity,
            conversation_ref=SimpleNamespace(service_url=SERVICE_URL),
            reply=AsyncMock(),
        )
        await self._run(self.teams.handle_message(ctx))  # pyright: ignore[reportArgumentType]

    async def _run(self, delivery: Any) -> None:
        async def _handle(_self: TeamsApp, inbound: Any) -> None:
            self.paths.append(("turn", inbound))

        async def _observe(_self: TeamsApp, inbound: Any) -> None:
            self.paths.append(("participation", inbound))

        with (
            patch.object(TeamsApp, "_handle", _handle),
            patch.object(TeamsApp, "_observe", _observe),
        ):
            await delivery
            async with asyncio.timeout(10):
                while tasks := list(self.teams._tasks):  # pyright: ignore[reportPrivateUsage]
                    await asyncio.gather(*tasks)
                    await asyncio.sleep(0)  # lets a finished task's done callback drop it


async def _switch_on(factory: async_sessionmaker[AsyncSession]) -> None:
    async with factory.begin() as session:
        await set_feature_value(
            session,
            tenant_id=TENANT,
            target=FeatureTarget("workspace"),
            key="plain_text_mentions",
            value="on",
            set_by=None,
            surface="cli",
        )


async def _refused_app(
    factory: async_sessionmaker[AsyncSession], sender: FakeSender | None = None
) -> TeamsApp:
    from daimon.adapters.teams.installations import TeamInstalls
    from daimon.core.config import AllowedWorkspacesSettings
    from daimon.core.stores.tenants import set_provision_status
    from daimon.core.workspace_admission import AllowedWorkspaces

    await _switch_on(factory)
    await set_provision_status(factory, tenant_id=TENANT, archive=True)
    other = AllowedWorkspacesSettings(teams=("6f2e8c1a-0000-4000-8000-000000000001",))
    runtime = build_teams_runtime(factory, allowed_workspaces=other)
    installs = TeamInstalls(
        factory,
        SimpleNamespace(),  # type: ignore[arg-type]
        tenant_id=TENANT,
        entra_tenant_id=ENTRA_TENANT_ID,
        allowed=AllowedWorkspaces.of(runtime.settings),
    )
    return TeamsApp(
        runtime=runtime,
        sender=sender or FakeSender(),
        commands={},
        bot_token=bot_token,
        installs=installs,
    )


async def test_graph_messages_of_an_archived_organisation_that_is_not_listed_are_dropped(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    routed = Routed(await _refused_app(db_session_factory))
    await routed.graph(_graph(ROOT, "<p>@Daimon summarise the week</p>", reply_to=None))
    assert routed.paths == []


async def test_a_boot_catch_up_of_a_refused_organisation_handles_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.adapters.teams.identity import GraphSource

    sender = FakeSender()
    teams = await _refused_app(db_session_factory, sender)
    routed = Routed(teams)
    source = GraphSource.of_subscription(CHANNEL)
    await routed._run(  # pyright: ignore[reportPrivateUsage]
        teams.catch_up_graph_messages(
            source, [_graph(ROOT, "<p>@Daimon summarise the week</p>", reply_to=None)]
        )
    )
    assert routed.paths == []
    assert sender.sent == []


async def test_a_reclaim_of_a_refused_organisation_reads_no_admissions_but_a_live_one_does(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    refused = await _refused_app(db_session_factory)
    live = _app(db_session_factory)
    with patch.object(type(refused._admissions), "reclaim", new=AsyncMock()) as reclaim:  # pyright: ignore[reportPrivateUsage]
        await refused._reclaim()  # pyright: ignore[reportPrivateUsage]
        reclaim.assert_not_awaited()
        await live._reclaim()  # pyright: ignore[reportPrivateUsage]
        reclaim.assert_awaited_once()


async def test_a_typed_bot_name_on_a_root_post_starts_a_thread_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _switch_on(db_session_factory)
    routed = Routed(_app(db_session_factory))
    await routed.graph(_graph(ROOT, "<p>@Daimon summarise the week</p>", reply_to=None))

    [(path, inbound)] = routed.paths
    assert path == "turn" and inbound.text == "summarise the week", "the name is dropped"
    assert inbound.conversation_id == f"{PRIVATE};messageid={ROOT}", "the post starts a thread"
    assert (inbound.channel_type, inbound.team_group_id, inbound.service_url) == (
        "private",
        TEAM_GROUP_ID,
        SERVICE_URL,
    ), "what Graph does not carry comes from the subscription"
    assert not inbound.is_foreign, "our own tenant"


async def test_a_sender_from_another_tenant_is_marked_foreign(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _switch_on(db_session_factory)
    routed = Routed(_app(db_session_factory))
    user = {"id": AAD_OBJECT_ID, "displayName": "Ada", "tenantId": str(uuid.UUID(int=99))}
    await routed.graph(_graph(ROOT, "<p>@Daimon help</p>", reply_to=None, sender={"user": user}))

    [(path, inbound)] = routed.paths
    assert path == "turn" and inbound.is_foreign, "commands must not point them to a 1:1 chat"


async def test_a_reply_quoting_the_bot_is_addressed_to_it(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    routed = Routed(_app(db_session_factory))
    reference = {
        "messageId": "1700000000002",
        "messagePreview": "Here is the summary",
        "messageSender": {"application": {"id": BOT_CLIENT_ID, "displayName": "Daimon"}},
    }
    quote = {"id": "1700000000002", "contentType": "messageReference"}
    message = _graph(
        "1700000000003",
        '<attachment id="1700000000002"></attachment><p>why that?</p>',
        attachments=[quote | {"content": json.dumps(reference)}],
    )
    await routed.graph(message)

    [(path, inbound)] = routed.paths
    assert path == "turn" and not inbound.unprompted, "a quote of the bot is a mention"
    assert inbound.text == '[quoting Daimon: "Here is the summary"]\nwhy that?', (
        "the quote reaches the agent as a Bot Framework quote does"
    )


async def test_an_untagged_thread_reply_goes_to_participation(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    routed = Routed(_app(db_session_factory))
    await routed.graph(_graph("1700000000003", "<p>any thoughts?</p>"))

    [(path, inbound)] = routed.paths
    assert path == "participation" and inbound.unprompted, "screened for a followed thread"
    assert inbound.user_id == AAD_OBJECT_ID


async def test_the_bots_own_message_and_an_untagged_root_post_are_skipped(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    routed = Routed(_app(db_session_factory))
    bot = {"application": {"id": BOT_CLIENT_ID, "displayName": "Daimon"}}
    await routed.graph(_graph("1700000000003", "<p>Here you go</p>", sender=bot))
    await routed.graph(_graph("1700000000004", "<p>new topic</p>", reply_to=None))
    assert routed.paths == [], "no app's message and no unaddressed root post is routed"


async def test_while_draining_a_message_is_held_and_the_next_boot_runs_it_once(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Graph never resends a notice answered 202 and the watermark moves past the message,
    so the draining instance claims and holds it as a Bot Framework arrival."""
    await _switch_on(db_session_factory)
    sent = datetime.now(UTC).isoformat()
    message = _graph(ROOT, "<p>@Daimon summarise the week</p>", reply_to=None, createdDateTime=sent)
    chatter = _graph("1700000000003", "<p>any thoughts?</p>", createdDateTime=sent)
    sender = FakeSender()
    draining = Routed(_app(db_session_factory, sender))
    draining.teams.draining = True
    await draining.graph(message)
    await draining.graph(chatter)
    assert draining.paths == [], "nothing runs while draining"
    assert [shown_text(a) for _, a, _ in sender.sent] == [HOLDING], "the asker is told it is held"
    await end_process(db_session_factory, draining.teams.runtime.owner_key)

    successor = Routed(_app(db_session_factory))
    await successor.boot()
    await successor.teams.drain(0)
    assert [(path, i.activity_id) for path, i in successor.paths] == [("turn", ROOT)], (
        "only the reclaim can run it: the next boot replays it once; chatter is not held"
    )


def _private_reply(activity_id: str, *, mention: bool) -> dict[str, object]:
    return make_channel_activity(
        conversation_id=f"{PRIVATE};messageid={ROOT}", activity_id=activity_id, mention_bot=mention
    )


async def test_a_message_from_both_sources_runs_once_whichever_comes_first(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Bot Framework and Graph claim the same admission row, so a repeated notification,
    or one read again after a restart, runs nothing."""
    assert admission_channel(f"{PRIVATE};messageid={ROOT}") == PRIVATE, (
        "a thread reply's activity is keyed under its channel, as its Graph message is"
    )
    routed = Routed(_app(db_session_factory))
    await routed.bot_framework(_private_reply("1700000000003", mention=False))
    await routed.graph(_graph("1700000000003", "<p>any thoughts?</p>"))
    await routed.graph(_graph("1700000000004", "<p>and this?</p>"))
    await routed.graph(_graph("1700000000004", "<p>and this?</p>"))
    await routed.bot_framework(_private_reply("1700000000004", mention=False))
    assert [inbound.activity_id for _, inbound in routed.paths] == [
        "1700000000003",
        "1700000000004",
    ], "each message runs once, from whichever source claimed it"
    restarted = Routed(_app(db_session_factory))
    await restarted.graph(_graph("1700000000003", "<p>any thoughts?</p>"))
    assert restarted.paths == [], "the admission outlives the process"


async def test_a_refusal_from_graph_is_sent_once(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A refused Reply to the bot is answered after its receipt is recorded, once."""
    sender = FakeSender()
    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory),
        sender=sender,
        commands={},
        bot_token=bot_token,
    )
    reference = {"messageSender": {"application": {"id": BOT_CLIENT_ID}}}
    quote = {"id": "1700000000002", "contentType": "messageReference"}
    unverified = {"user": {"id": "not-a-uuid", "displayName": "Ada"}}
    message = _graph(
        "1700000000003",
        '<attachment id="1700000000002"></attachment><p>why?</p>',
        sender=unverified,
        attachments=[quote | {"content": json.dumps(reference)}],
    )
    for _ in range(2):
        await teams.handle_graph_message(message, CHANNEL)
    assert [(conversation, shown_text(activity)) for conversation, activity, _ in sender.sent] == [
        (f"{PRIVATE};messageid={ROOT}", DENIED)
    ], "one refusal, in the message's thread"


async def test_an_at_mention_from_graph_is_left_to_bot_framework(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Graph skips it without claiming it, so the Bot Framework delivery still runs."""
    routed = Routed(_app(db_session_factory))
    mention = {"id": 0, "mentioned": {"application": {"id": BOT_CLIENT_ID}}}
    html = '<p><at id="0">Daimon</at> help</p>'
    await routed.graph(_graph("1700000000003", html, mentions=[mention]))
    assert routed.paths == [], "Graph never runs an @mention"
    await routed.bot_framework(_private_reply("1700000000003", mention=True))
    assert [path for path, _ in routed.paths] == ["turn"], (
        "the mention runs once, from Bot Framework"
    )


async def test_a_boot_catch_up_runs_the_at_mention_bot_framework_missed_once(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A mention posted while the adapter restarted never reached Bot Framework's handler:
    the boot's read admits it, without the bot's own mention in its text, and a late
    Bot Framework delivery of the same activity runs nothing more."""
    routed = Routed(_app(db_session_factory))
    mention = {"id": 0, "mentioned": {"application": {"id": BOT_CLIENT_ID}}}
    html = '<p><at id="0">Daimon</at> help <at id="1">Grace</at></p>'
    other = {"id": 1, "mentioned": {"user": {"id": "grace", "displayName": "Grace"}}}
    message = _graph("1700000000003", html, mentions=[mention, other])
    await routed.graph(message, mentions=True)
    [(path, inbound)] = routed.paths
    assert path == "turn" and not inbound.unprompted, "the mention starts a turn"
    assert inbound.text == "help @Grace", "only the bot's own mention is dropped"

    await routed.graph(message, mentions=True)
    await routed.bot_framework(_private_reply("1700000000003", mention=True))
    assert len(routed.paths) == 1, "read twice and delivered late, it still runs once"
