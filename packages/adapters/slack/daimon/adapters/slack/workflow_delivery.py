"""Slack's `WorkflowPoster`: a workflow's Finish result, ask, reminder, ask update or notice.

Run by the app's delivery poller next to the routine poster, with a client for the
workflow's own, live workspace. The channel must take the post as it would the
speaker's own (`destination_refusal`, the routine rule), and a thread
(`<channel>:<ts>`) must still exist. The rules every workflow post passes come from
`daimon.core.workflows.delivery`. A notice is an error card with a button to its run; a
result is a markdown block escaped as agent replies are (people may be tagged, never
`<!channel>`), then its files, each its own message: Slack's upload makes one and
records no id for it. A DM opens the person's conversation with the app. An ask carries
its buttons and records where it landed (a thread under it answers it); a reminder
replies in that thread and an update rewrites the ask without its buttons and deletes
the reminders. A titled post goes under the top-level post of that title this workflow
made before (by record only), else under a new one.
"""

from __future__ import annotations

import re
from dataclasses import replace
from datetime import UTC, datetime
from functools import partial
from typing import Any, Final, cast

import structlog
from daimon.adapters.slack.agent_post import post_as_agent
from daimon.adapters.slack.blockkit import error_title_block
from daimon.adapters.slack.interactions import resolve_web_client
from daimon.adapters.slack.output_delivery import SLACK_MAX_BYTES_PER_FILE, build_output_poster
from daimon.adapters.slack.routine_delivery import destination_refusal
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.adapters.slack.tables import render_slack_tables
from daimon.adapters.slack.workflow_asks import ask_blocks, settled_fields
from daimon.adapters.slack.workflow_cards import permalink, web_at
from daimon.core.delivery import (
    DeliveryOutcome,
    WorkflowPoster,
    files_envelope,
    sent_first,
)
from daimon.core.routine_delivery import DeliveryTarget, resolve_post_identity
from daimon.core.routine_files import deliver_routine_files
from daimon.core.slack_mrkdwn import (
    escape_mrkdwn,
    escape_mrkdwn_preserving_mentions,
    notification_text,
)
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workflow_deliveries import DeliveryRow
from daimon.core.workflows import asks
from daimon.core.workflows.delivery import (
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
from slack_sdk.errors import SlackApiError
from slack_sdk.web.async_client import AsyncWebClient

__all__ = ["make_slack_workflow_poster"]

log = structlog.get_logger(__name__)
#: A channel, private channel or DM id; anything else cannot be posted to.
_CHANNEL_ID: Final = re.compile(r"[CGD][A-Z0-9]+")
#: Slack's answers for a root that is gone.
_ROOT_GONE: Final = frozenset({"thread_not_found", "message_not_found"})
#: An escaped time (`notice_facts.moment`), which Slack shows in the reader's own zone.
_ESCAPED_TIME: Final = re.compile(r"&lt;(!date\^\d+\^[^&|]*\|[^&|]*)&gt;")


def _notice_fields(title: str, facts: str, link: str | None) -> dict[str, Any]:
    """A notice's card: its title, its facts and a button to the run."""
    words = _ESCAPED_TIME.sub(r"<\1>", escape_mrkdwn(facts))
    blocks = [
        error_title_block(title),
        {"type": "section", "text": {"type": "mrkdwn", "text": words}},
    ]
    if link is not None:
        text = {"type": "plain_text", "text": "Open run"}
        button = {"type": "button", "action_id": "open_in_web", "text": text, "url": link}
        blocks.append({"type": "actions", "elements": [button]})
    return {"text": f"{escape_mrkdwn(title)}\n{words}", "blocks": blocks}


def _error(err: SlackApiError) -> str:
    return str(cast("dict[str, object]", err.response.data).get("error", ""))  # pyright: ignore[reportUnknownMemberType]


def _skipped(note: str) -> DeliveryOutcome:
    return DeliveryOutcome(status="skipped", note=note)


def make_slack_workflow_poster(runtime: SlackRuntime) -> WorkflowPoster:
    async def refusal(
        client: AsyncWebClient, post: WorkflowPost, mentioned: tuple[str, ...]
    ) -> str | None:
        if post.dm_to is not None or post.placed:
            return None  # a DM, or where the ask already went
        if not _CHANNEL_ID.fullmatch(post.channel_id):
            log.warning("workflow.slack_destination_invalid")
            return "destination_invalid"
        target = DeliveryTarget(channel_id=post.channel_id, thread_ts=post.thread_id)
        refused = await destination_refusal(client, post.speaker, target, detailed=True)
        if refused is not None:
            return refused
        return await post_refusal(
            post,
            place_id=post.channel_id,
            limits=reach_limits(runtime.settings),
            mentioned=mentioned,
        )

    async def cleared(row: DeliveryRow) -> WorkflowPost | str:
        return await clear_post(
            runtime.sessionmaker,
            row,
            platform="slack",
            dm_policies=runtime.settings.direct_message_policies,
            links=web_at(runtime),
        )

    async def _post(row: DeliveryRow) -> DeliveryOutcome:
        post = await cleared(row)
        if isinstance(post, str):
            return _skipped(post)
        async with runtime.sessionmaker() as session:
            tenant = await get_tenant(session, row.tenant_id)
        if tenant is None:
            return _skipped("tenant_archived")
        client = await resolve_web_client(runtime, team_id=tenant.external_id)
        if client is None:
            return _skipped("tenant_archived")
        files = prepare_files(post, per_file=SLACK_MAX_BYTES_PER_FILE, per_message=0)
        rendered = await post_text(
            runtime.sessionmaker, row, "slack", link=post.link, lines=files.lines
        )
        if (refused := await refusal(client, post, rendered.user_ids)) is not None:
            return _skipped(refused)
        channel = post.channel_id
        if post.dm_to is not None:
            try:
                opened = await client.conversations_open(users=post.dm_to)  # pyright: ignore[reportUnknownMemberType]
            except SlackApiError as err:
                if _error(err) != "missing_scope":
                    raise
                # The app was installed without `im:write`: it cannot open a DM.
                log.warning("workflow.slack_dm_missing_scope")
                return _skipped("dm_disabled")
            channel = cast("dict[str, str]", opened["channel"])["id"]
        thread = None if post.thread_id is None else post.thread_id.rsplit(":", 1)[-1]
        if row.kind == "reminder" and thread is None:
            thread = post.message_id
        titled = post.title is not None and thread is None and post.dm_to is None
        if titled:

            async def create(title: str) -> str:
                made = await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                    channel=channel, text=escape_mrkdwn_preserving_mentions(title)
                )
                return f"{channel}:{made.get('ts')}"  # pyright: ignore[reportUnknownMemberType]

            async def alive(root: str) -> bool:
                """A root that was deleted (a tombstone, or no message) is gone: make a new one."""
                try:
                    found = await client.conversations_replies(  # pyright: ignore[reportUnknownMemberType]
                        channel=channel, ts=root.rsplit(":", 1)[-1], limit=1
                    )
                except SlackApiError as err:
                    if _error(err) in _ROOT_GONE:
                        return False
                    raise
                messages = cast("list[dict[str, object]]", found.get("messages") or [])  # pyright: ignore[reportUnknownMemberType]
                return bool(messages) and messages[0].get("subtype") != "tombstone"

            made = await titled_thread(
                runtime.sessionmaker, post, platform="slack", create=create, alive=alive
            )
            thread = made.rsplit(":", 1)[-1]
        place: dict[str, Any] = {"channel": channel}
        if thread is not None:
            place["thread_ts"] = thread
        if row.kind == "ask_update":
            # The ask's buttons sit on its last message, which is the one edited.
            settled = await settled_fields(rendered.text)
            if not post.message_id:
                # No ask to edit (it was never recorded): say how it ended as a new message.
                await client.chat_postMessage(**settled, **place)  # pyright: ignore[reportUnknownMemberType]
                return DeliveryOutcome(status="delivered")
            await client.chat_update(channel=channel, ts=post.message_id, **settled)  # pyright: ignore[reportUnknownMemberType]
            for ts in asks.reminders_of(row.payload):
                try:
                    await client.chat_delete(channel=channel, ts=ts)  # pyright: ignore[reportUnknownMemberType]
                except SlackApiError as err:  # one that stays does no harm
                    log.info("workflow.slack_reminder_left", code=_error(err))
            return DeliveryOutcome(status="delivered")
        if post.notice:
            await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
                **_notice_fields(post.heading, rendered.text, post.link), **place
            )
            return DeliveryOutcome(status="delivered")
        # Each message's markdown, as agent answers are sent.
        messages = await render_slack_tables(rendered.text)
        ask = asks.ask_of(row.payload) if row.kind == "ask" else None
        identity = (
            None
            if post.as_agent is None or ask is not None
            else await resolve_post_identity(
                runtime.sessionmaker,
                runtime.anthropic,
                runtime.settings,
                tenant_id=row.tenant_id,
                agent_name=post.as_agent,
                agent_id=None,
                platform="slack",
                workspace_id=tenant.external_id,
                default_agent_name=runtime.deployment_default.agent_name,
            )
        )
        first: str | None = None
        for index, (chunk, block) in enumerate(messages):
            text = notification_text(chunk)
            if ask is None or index < len(messages) - 1:
                sent = await sent_first(
                    post_as_agent(client, identity, text=text, blocks=[block], **place),
                    first=not index,
                )
                first = first or str(sent.get("ts"))  # pyright: ignore[reportUnknownMemberType]
                continue
            sent = await sent_first(
                client.chat_postMessage(text=text, blocks=ask_blocks(block, ask), **place),  # pyright: ignore[reportUnknownMemberType]
                first=not index,
            )
            ts = str(sent.get("ts"))  # pyright: ignore[reportUnknownMemberType]
            async with runtime.sessionmaker.begin() as session:
                await asks.record_post(
                    session,
                    row,
                    platform="slack",
                    channel_id=channel,
                    # A reply in the ask's thread, or under the ask, answers it.
                    thread_id=f"{channel}:{thread or ts}",
                    message_id=ts,
                    link=await permalink(client, channel, ts),
                    at=datetime.now(UTC),
                )
        done = DeliveryOutcome(status="delivered")
        if first is not None and ask is None:
            done = DeliveryOutcome(
                status="delivered",
                placed={
                    "channel": channel,
                    "thread": None if thread is None else f"{channel}:{thread}",
                    "message": first,
                    "link": await permalink(client, channel, first),
                    "opened": titled,
                },
            )
        done = with_cut(done, files)
        if not files.later:
            return done

        async def may_post() -> bool:
            again = await cleared(row)
            return not isinstance(again, str) and await refusal(client, again, ()) is None

        async def notice(words: str) -> None:
            await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                text=escape_mrkdwn_preserving_mentions(words), **place
            )

        sending = partial(
            deliver_routine_files,
            runtime.anthropic,
            files_envelope(files.later),
            max_bytes=SLACK_MAX_BYTES_PER_FILE,
            post=build_output_poster(client, channel_id=channel, thread_ts=thread),
            notice=notice,
            may_post=may_post,
            sessions=runtime.sessionmaker,
            tenant_id=row.tenant_id,
            keep_staged=True,
            unreadable=partial(unsent_line, post),
        )
        return replace(done, note=await files_after_post(sending))

    return _post
