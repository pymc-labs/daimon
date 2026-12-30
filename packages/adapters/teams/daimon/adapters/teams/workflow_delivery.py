"""Teams' `WorkflowPoster`: a workflow's Finish result, ask, reminder, ask update or notice.

Run by the app's delivery poller next to the routine poster, for the configured
organisation only. A thread is `<channel>;messageid=<root>`; its channel is what the
rules check. The speaker (the run-as person, or the owner for a notice) must still be
on the channel's roster, the rule the channel tools apply. The rules every workflow
post passes come from `daimon.core.workflows.delivery`. A notice is an error card. A DM
opens the person's 1:1 chat, found through the roster of the target's home channel. An
ask is a card with its buttons and records where it landed (a reply in the thread it
opens answers it); a reminder goes to the same place and an update rewrites the card
without its buttons. A post's files go after its message, each as a session's output files
do (`TeamsOutputDelivery`): uploaded to the channel's Files tab and linked there, where the
tenant has allowed channel files, else offered to the person in a 1:1 chat with a consent card
to save it to their OneDrive. One that cannot go (too big, not readable, no access, a card
turned away) is named in a line, and the post still counts as delivered. A titled post goes in
the thread of the top-level post of that title this workflow made before (by record only), else
a new one.
"""

from __future__ import annotations

import re
import uuid
from datetime import UTC, datetime
from functools import partial
from typing import Final, Protocol

import httpx
import structlog
from anthropic import AsyncAnthropic
from daimon.adapters.teams.card import (
    TEAMS_LIMIT,
    agent_named,
    notice_card,
)
from daimon.adapters.teams.direct_chats import BotNotInTeam, DirectChats
from daimon.adapters.teams.identity import TeamsInbound
from daimon.adapters.teams.lifecycle import TEAMS_SEND_ERRORS
from daimon.adapters.teams.workflow_asks import ask_card, settled_card
from daimon.core.config import Settings
from daimon.core.delivery import (
    DeliveryOutcome,
    NothingPosted,
    WorkflowPoster,
    failure_fields,
    files_envelope,
    sent_first,
)
from daimon.core.message_split import split_fenced
from daimon.core.output_delivery import MAX_BYTES_PER_FILE, DeliverableFile
from daimon.core.routine_delivery import resolve_post_identity
from daimon.core.routine_files import deliver_routine_files
from daimon.core.stores.platform_names import get_channel_row
from daimon.core.stores.teams_channel_subscriptions import get_teams_channel_subscription
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workflow_deliveries import DeliveryRow
from daimon.core.teams_graph import GraphUnavailable
from daimon.core.web_links import WebAt
from daimon.core.workflows import asks
from daimon.core.workflows.delivery import (
    PostFiles,
    WorkflowPost,
    clear_post,
    files_after_post,
    post_refusal,
    post_text,
    prepare_files,
    reach_limits,
    titled_thread,
    unsent_line,
    with_cut,
)
from microsoft_teams.api import MessageActivityInput
from microsoft_teams.cards import OpenUrlAction
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = ["FileDelivery", "make_teams_workflow_poster"]

log = structlog.get_logger(__name__)

#: Statuses that mean the conversation refuses the post, not that it failed for now.
_GONE: Final = (403, 404)


class FileDelivery(Protocol):
    """What a post's files go through: `TeamsOutputDelivery`, which knows each place's way."""

    async def deliver_provider_output(
        self, inbound: TeamsInbound, session_id: str, file: DeliverableFile
    ) -> bool:
        """Send the file where `inbound` is, or offer it; False when it cannot go."""
        ...


def _skipped(note: str) -> DeliveryOutcome:
    return DeliveryOutcome(status="skipped", note=note)


def _thread(channel: str, thread: str | None) -> str:
    if thread is None:
        return channel
    return thread if ";messageid=" in thread else f"{channel};messageid={thread}"


def make_teams_workflow_poster(
    sessionmaker: async_sessionmaker[AsyncSession],
    teams: DirectChats,
    *,
    tenant_id: uuid.UUID,
    settings: Settings,
    links: WebAt,
    outputs: FileDelivery,
    client: AsyncAnthropic | None = None,
    default_agent_name: str | None = None,
) -> WorkflowPoster:
    async def speaker(post: WorkflowPost) -> str | None:
        """The Post's `as_agent` name to post under where agent identity is on, else None."""
        if post.as_agent is None or client is None:
            return None
        async with sessionmaker() as session:
            tenant = await get_tenant(session, post.row.tenant_id)
        if tenant is None:
            return None
        identity = await resolve_post_identity(
            sessionmaker,
            client,
            settings,
            tenant_id=post.row.tenant_id,
            agent_name=post.as_agent,
            agent_id=None,
            platform="teams",
            workspace_id=tenant.external_id,
            default_agent_name=default_agent_name,
        )
        return None if identity.builtin else identity.name

    async def place(post: WorkflowPost) -> str | DeliveryOutcome:
        """The conversation to post in, or why the post is skipped."""
        try:
            if post.dm_to is not None:
                member = None
                if post.channel_id:
                    member = await teams.member(post.channel_id, post.dm_to, strict=True)
                if member is None:
                    return _skipped("recipient_not_on_platform")
                return await teams.open_chat(member)
            placed = post.placed or await teams.member(post.channel_id, post.speaker, strict=True)
            if not placed:
                return _skipped("creator_cannot_post")
        except BotNotInTeam:
            log.warning("workflow.teams_destination_unavailable", lookup="member", status=403)
            return _skipped("bot_not_in_team")
        return _thread(post.channel_id, post.thread_id)

    async def clear(row: DeliveryRow) -> WorkflowPost | str:
        return await clear_post(
            sessionmaker,
            row,
            platform="teams",
            dm_policies=settings.direct_message_policies,
            links=links,
        )

    async def refusal(post: WorkflowPost) -> str | None:
        """Why the post may not go to its channel; a reminder or update goes where its ask did."""
        if post.placed:
            return None
        return await post_refusal(post, place_id=post.channel_id, limits=reach_limits(settings))

    async def send_files(
        row: DeliveryRow, post: WorkflowPost, files: PostFiles, where: str
    ) -> None:
        """The files after the post's message, in the conversation it went to."""
        if not files.later:
            return
        channel = where.partition(";messageid=")[0]
        team = None
        service_url: str | None = None  # unknown: the consent click's own host is adopted
        if post.dm_to is None:  # General's id is its team's; any other channel's was recorded
            async with sessionmaker() as session:
                named = await get_channel_row(
                    session, tenant_id=row.tenant_id, platform="teams", channel_id=channel
                )
                watched = await get_teams_channel_subscription(
                    session, tenant_id=row.tenant_id, channel_id=channel
                )
            team = (named.parent_id if named else None) or channel
            service_url = watched.service_url if watched else None
        inbound = TeamsInbound(
            kind="channel" if team else "dm",
            entra_tenant_id=settings.teams.tenant_id if settings.teams else "",
            user_id=post.dm_to or post.speaker,
            conversation_id=where,
            channel_id=channel,
            activity_id="",
            text="",
            service_url=service_url,
            team_id=team,
        )

        async def upload(file: DeliverableFile) -> None:
            try:
                sent = await outputs.deliver_provider_output(inbound, str(row.id), file)
            except (GraphUnavailable, *TEAMS_SEND_ERRORS) as err:
                # The status shows a Graph denial (missing consent or scope) apart from an outage.
                log.warning("workflow_post.file_failed", **failure_fields(err))
                sent = False
            if not sent:
                await say(unsent_line(post, file))

        async def say(words: str) -> None:
            try:
                await teams.post(where, words)
            except (
                TEAMS_SEND_ERRORS
            ) as err:  # the post is out; a line about its file cannot undo it
                log.warning("workflow_post.note_failed", error=type(err).__name__)

        async def may_post() -> bool:
            again = await clear(row)
            return not isinstance(again, str) and await refusal(again) is None

        await deliver_routine_files(
            client,
            files_envelope(files.later),
            max_bytes=MAX_BYTES_PER_FILE,
            post=upload,
            notice=say,
            may_post=may_post,
            sessions=sessionmaker,
            tenant_id=row.tenant_id,
            keep_staged=True,
            unreadable=partial(unsent_line, post),
        )

    async def post(row: DeliveryRow) -> DeliveryOutcome:
        if row.tenant_id != tenant_id:
            return _skipped("tenant_archived")
        cleared = await clear(row)
        if isinstance(cleared, str):
            return _skipped(cleared)
        try:
            conversation = await place(cleared)
        except TEAMS_SEND_ERRORS as err:
            log.warning(
                "workflow.teams_destination_unavailable",
                lookup="place",
                error_type=type(err).__name__,
            )
            return _skipped("destination_unavailable")
        if isinstance(conversation, DeliveryOutcome):
            return conversation
        # No file goes on the message itself: each follows it (`send_files`).
        files = prepare_files(cleared, per_file=MAX_BYTES_PER_FILE, per_message=0)
        rendered = await post_text(sessionmaker, row, "teams", link=cleared.link, lines=files.lines)
        if (refused := await refusal(cleared)) is not None:
            return _skipped(refused)
        try:
            if row.kind == "ask_update":
                edit = MessageActivityInput(id=cleared.message_id)
                await teams.post_card(conversation, edit.add_card(settled_card(rendered.text)))
                return DeliveryOutcome(status="delivered")
            if cleared.notice:
                # A card shows one line break as none.
                facts = re.sub(r"\n+", "\n\n", rendered.text)
                link = cleared.link
                run = [OpenUrlAction(title="Open run", url=link)] if link else ()
                card = notice_card(f"{cleared.heading}\n\n{facts}", actions=run)
                await teams.post_card(conversation, card)
                return DeliveryOutcome(status="delivered")
            ask = asks.ask_of(row.payload) if row.kind == "ask" else None
            words = rendered.text if ask else agent_named(await speaker(cleared), rendered.text)
            chunks = split_fenced(
                words,
                TEAMS_LIMIT,
                word_boundary=True,
            )
            titled = (
                cleared.title is not None
                and cleared.dm_to is None
                and ";messageid=" not in conversation
            )
            if titled:
                channel = conversation

                async def create(title: str) -> str:
                    return f"{channel};messageid={await teams.post(channel, title)}"

                conversation = await titled_thread(
                    sessionmaker, cleared, platform="teams", create=create
                )
            posted: list[str] = []
            for chunk in chunks[:-1] if ask else chunks:
                posted.append(await sent_first(teams.post(conversation, chunk), first=not posted))
            if ask is None and posted:
                channel, _, thread = conversation.partition(";messageid=")
                return with_cut(
                    DeliveryOutcome(
                        status="delivered",
                        note=await files_after_post(
                            lambda: send_files(row, cleared, files, conversation)
                        ),
                        placed={
                            "channel": channel,
                            "thread": conversation if thread else None,
                            "message": posted[0],
                            "link": None,
                            "opened": titled,
                        },
                    ),
                    files,
                )
            if ask is not None:
                card = MessageActivityInput().add_card(ask_card(chunks[-1], ask))
                sent = await sent_first(teams.post_card(conversation, card), first=not posted)
                root = ";messageid=" not in conversation and cleared.dm_to is None
                thread = f"{conversation};messageid={sent}" if root else None
                async with sessionmaker.begin() as session:
                    await asks.record_post(
                        session,
                        row,
                        platform="teams",
                        channel_id=conversation,
                        # A reply in the ask's thread, or the one it opens, answers it.
                        thread_id=conversation if ";messageid=" in conversation else thread,
                        message_id=sent,
                        at=datetime.now(UTC),
                    )
                return with_cut(
                    DeliveryOutcome(
                        status="delivered",
                        note=await files_after_post(
                            lambda: send_files(row, cleared, files, conversation)
                        ),
                    ),
                    files,
                )
        except (httpx.HTTPStatusError, NothingPosted) as err:
            cause = err.__cause__ if isinstance(err, NothingPosted) else err
            if isinstance(cause, httpx.HTTPStatusError):
                status = cause.response.status_code
                if status in _GONE:
                    log.warning(
                        "workflow.teams_destination_unavailable", lookup="send", status=status
                    )
                    return _skipped("destination_unavailable")
                if status == 400:
                    # A message the platform will not take (not a missing place): say so.
                    log.warning("workflow.teams_post_rejected", status=status)
                    return DeliveryOutcome(status="skipped", note="post_failed")
            raise
        return DeliveryOutcome(status="delivered")

    return post
