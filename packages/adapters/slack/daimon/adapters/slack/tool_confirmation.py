"""Slack's `ConfirmationHook`: post a confirmation card, wait for its button.

The card's words, states and Block Kit come from
`daimon.core.posted_controls.confirmation`; this module posts the card into
the turn's thread, routes the Approve/Deny `block_actions` click back to the
waiting turn through `PendingConfirmations`, and edits the card to the answer.

The registry is in-process, like the cancel registry: the turn waiting on a
card runs in this process, and a restart ends both together.
"""

from __future__ import annotations

import asyncio
import html
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any

import aiohttp
import structlog
from daimon.adapters.slack.agent_post import post_as_agent
from daimon.adapters.slack.blockkit import notice_attachments, notice_fields
from daimon.adapters.slack.gating import is_external_interactive
from daimon.core.agent_identity import AgentIdentity
from daimon.core.authz import Subject, origin_ids
from daimon.core.confirmation import (
    ApprovedConfirmation,
    ConfirmationAnswer,
    ConfirmationHook,
    ConfirmationPrompt,
)
from daimon.core.membership import Membership
from daimon.core.outbound.opt_out import untag_opted_out
from daimon.core.posted_controls.confirmation import (
    CONFIRMATION_CUSTOM_ID_PREFIX,
    NOT_YOURS_MESSAGE,
    ConfirmationCard,
    ConfirmationCardState,
    ConfirmationHow,
    build_confirmation_blocks,
    build_confirmation_card,
    confirmation_card_text,
    parse_always_custom_id,
    parse_confirmation_custom_id,
    parse_details_custom_id,
)
from daimon.core.posted_controls.lifecycle import (
    STILL_WAITING_MESSAGE,
    PostedConfirmations,
    check_confirmation_admin,
    edit_card_within,
    queue_card_edit,
)
from daimon.core.posted_controls.tool_rule_confirmation import (
    ASK_ADMIN_MESSAGE,
    ONLY_ADMIN_MESSAGE,
    SAVE_FAILED_MESSAGE,
    STALE_RULE_MESSAGE,
    RuleReader,
    SaveResult,
    allowed_rule_scope,
    rule_reader,
    save_always_allow,
    save_and_present,
    snapshot_tool_rule,
    start_rule_save,
)
from slack_sdk.errors import SlackApiError
from slack_sdk.web.async_client import AsyncWebClient
from slack_sdk.webhook.async_client import AsyncWebhookClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.adapters.slack.runtime import SlackRuntime
    from daimon.core.turn.admission import Admission

__all__ = ["CONFIRMATION_CUSTOM_ID_PREFIX", "SlackConfirmationCards"]

log = structlog.get_logger(__name__)
_COLORS: dict[ConfirmationCardState, str] = {
    "pending": "#FEE75C",
    "approved": "#57F287",
    "denied": "#99AAB5",
    "expired": "#99AAB5",
    "stopped": "#99AAB5",
}


def _plain_message_text(value: str) -> str:
    """Keep Slack control characters literal in fallback and private messages."""
    return html.escape(value, quote=False)


def _attachment(card: ConfirmationCard, prompt: ConfirmationPrompt) -> list[dict[str, Any]]:
    blocks = build_confirmation_blocks(card, prompt=prompt)
    if prompt.admin and card.state == "pending":
        for block in blocks:
            if block["type"] == "actions":
                block["elements"][0]["text"]["text"] = "Confirm"
        if card.detail_lines:  # Slack refuses a section with empty text.
            blocks.insert(
                1,
                {
                    "type": "section",
                    "text": {"type": "plain_text", "text": "\n".join(card.detail_lines)},
                },
            )
    return [{"color": _COLORS[card.state], "blocks": blocks}]


#: Most time a card edit may take.
EDIT_TIMEOUT_S = 2.0


@dataclass(frozen=True)
class _PostedCard:
    prompt: ConfirmationPrompt
    client: AsyncWebClient
    channel: str
    ts: str
    thread_ts: str | None
    answered_edit_done: asyncio.Event = field(default_factory=asyncio.Event)
    retired: asyncio.Event = field(default_factory=asyncio.Event)
    check_admin: Callable[[ConfirmationPrompt, str], Awaitable[str | None]] | None = None
    rule_factory: async_sessionmaker[AsyncSession] | None = None
    rule_subject: RuleReader | None = None


class SlackConfirmationCards:
    """Posted confirmation cards awaiting a click, keyed by token."""

    def __init__(self) -> None:
        self._controls = PostedConfirmations[_PostedCard]()

    def hook(
        self,
        client: AsyncWebClient,
        *,
        channel: str,
        thread_ts: str | None,
        team_id: str | None = None,
        identity: AgentIdentity | None = None,
        record_post: Callable[[str], Awaitable[None]] | None = None,
        runtime: SlackRuntime | None = None,
        admission: Admission | None = None,
        tenant_id: uuid.UUID | None = None,
        account_id: uuid.UUID | None = None,
        prepare_admin: Callable[[ConfirmationPrompt], Awaitable[ConfirmationPrompt]] | None = None,
        check_admin: Callable[[ConfirmationPrompt, str], Awaitable[str | None]] | None = None,
    ) -> ConfirmationHook:
        """A hook that posts each prompt's card into `channel`/`thread_ts`, or where a private
        chat has no thread, into the chat itself.

        `team_id` is the workspace hosting the app, which an admin re-check requires;
        without it nobody counts as an admin (a card that needs one is never settled).
        """

        if runtime is not None:
            from daimon.core.channel_backend import (
                NO_CAPTURE,
                backend_selection_enabled,
                make_backend_service,
            )

            if backend_selection_enabled(runtime.settings.turn):
                from daimon.core.confirmation import backend_switch_callbacks
                from mux.contracts.ids import ChannelRef

                if tenant_id is None or account_id is None:
                    raise ValueError("Backend confirmation requires an admitted account and tenant")

                async def current_platform_admin(clicker: str) -> bool:
                    from daimon.adapters.slack.admin import resolve_is_platform_admin

                    return team_id is not None and await resolve_is_platform_admin(
                        client, user_id=clicker, host_team_id=team_id
                    )

                # The admin cards set the allowed providers or clear a pin: no agent source.
                prepare_admin, check_admin = backend_switch_callbacks(
                    make_backend_service(
                        runtime.sessionmaker,
                        runtime.settings.turn,
                        capture_source=NO_CAPTURE,
                        deployment=runtime.settings,
                    ),
                    sessionmaker=runtime.sessionmaker,
                    tenant_id=tenant_id,
                    account_id=account_id,
                    current_platform_admin=current_platform_admin,
                    # A channel-pin card clears only the channel this turn runs in.
                    pin_channel=ChannelRef(
                        tenant_id=str(tenant_id),
                        platform="slack",
                        channel_id=admission.origin_channel_id,
                    )
                    if admission is not None and admission.origin_channel_id is not None
                    else None,
                )

        rule_factory = runtime.sessionmaker if runtime is not None else None

        async def read_membership(clicker: str, db: AsyncSession) -> Membership:
            from daimon.adapters.slack.admin import resolve_requester
            from daimon.core.stores.tenants import get_tenant

            if tenant_id is None or not team_id:
                return Membership()
            tenant = await get_tenant(db, tenant_id)
            if tenant is None or tenant.external_id != team_id:
                return Membership()
            requester = await resolve_requester(client, user_id=clicker, host_team_id=team_id)
            if requester is None:
                return Membership()
            return Membership(
                is_member=requester.is_host_member,
                is_admin=requester.is_admin,
            )

        rule_subject = rule_reader(
            rule_factory,
            tenant_id=tenant_id,
            platform="slack",
            read_membership=read_membership,
        )

        async def _confirm(prompt: ConfirmationPrompt) -> ConfirmationAnswer | ApprovedConfirmation:
            if prompt.admin:
                if prepare_admin is None or check_admin is None:
                    return "denied"
                prompt = await prepare_admin(prompt)
            if prompt.tool_rule is not None and rule_factory is not None:
                prompt = await snapshot_tool_rule(prompt, rule_factory)
            posted_cards: list[_PostedCard] = []

            async def post(token: str) -> _PostedCard:
                card = build_confirmation_card(
                    prompt, state="pending", token=token, allow_always=prompt.tool_rule is not None
                )
                response = await post_as_agent(
                    client,
                    identity,
                    channel=channel,
                    thread_ts=thread_ts,
                    text=_plain_message_text(confirmation_card_text(card)),
                    attachments=_attachment(card, prompt),
                    mrkdwn=False,
                    parse="none",
                )
                ts = str(response.get("ts") or "")  # pyright: ignore[reportUnknownMemberType]
                parent_thread_ts = (
                    thread_ts
                    if thread_ts and thread_ts != ts and not channel.startswith("D")
                    else None
                )
                posted = _PostedCard(
                    prompt=prompt,
                    client=client,
                    channel=channel,
                    ts=ts,
                    thread_ts=parent_thread_ts,
                    check_admin=check_admin,
                    rule_factory=rule_factory,
                    rule_subject=rule_subject,
                )
                posted_cards.append(posted)
                # The card is on screen and can be pressed now: a press during the
                # record below must find it, or the turn would wait out its expiry.
                self._controls.cards[token] = posted
                if record_post is not None and ts:
                    try:
                        await record_post(ts)
                    except BaseException:
                        self._controls.cards.pop(token, None)
                        raise
                return posted

            async def retire(posted: _PostedCard, state: ConfirmationCardState) -> None:
                posted.retired.set()
                await _edit(posted, state, answered_by=None)

            async def remind() -> None:
                # Once, after a while: the requester is pinged in the card's thread.
                card_ts = posted_cards[0].ts if posted_cards else None
                await post_as_agent(
                    client,
                    identity,
                    channel=channel,
                    thread_ts=thread_ts or card_ts,
                    # The mention stays in `text` so it notifies; the words ride the card.
                    text=await untag_opted_out(
                        runtime.sessionmaker if runtime is not None else None,
                        tenant_id=tenant_id,
                        platform="slack",
                        text=f"<@{prompt.requester_platform_user_id}>",
                    ),
                    attachments=notice_attachments(STILL_WAITING_MESSAGE, neutral=True),
                )

            result = await self._controls.confirm(
                prompt, post=post, retire=retire, post_errors=(SlackApiError,), remind=remind
            )
            if result == "approved" and posted_cards:
                answered_posted = posted_cards[0]

                async def retire_unsent() -> None:
                    # Queued behind the Approved edit on the same card
                    # (`edit_card_within` keeps per-card call order).
                    await answered_posted.answered_edit_done.wait()
                    answered_posted.retired.set()
                    await _edit(answered_posted, "stopped", answered_by=None)

                return ApprovedConfirmation(answer="approved", retire_unsent=retire_unsent)
            return result

        return _confirm

    async def handle_click(self, payload: dict[str, Any]) -> None:
        """Route an Approve/Deny `block_actions` click to its waiting turn."""
        actions: list[dict[str, Any]] = payload.get("actions") or []
        action_id = str(actions[0].get("action_id") or "") if actions else ""
        if details_token := parse_details_custom_id(action_id):
            posted = self._controls.cards.get(details_token)
            if posted is not None:
                details_user: dict[str, Any] = payload.get("user") or {}
                details_clicker = str(details_user.get("id") or "")
                if is_external_interactive(payload) and details_clicker != str(
                    posted.prompt.requester_platform_user_id
                ):
                    # What an agent asks to do is for the people who asked it to.
                    await _ephemeral(
                        posted,
                        details_clicker,
                        NOT_YOURS_MESSAGE.format(
                            requester=f"<@{posted.prompt.requester_platform_user_id}>"
                        ),
                    )
                    return
                await _ephemeral(
                    posted,
                    details_clicker,
                    _plain_message_text("\n".join(posted.prompt.detail_lines))
                    or "No additional details.",
                    plain=True,
                )
            return
        if always_token := parse_always_custom_id(action_id):
            await self._handle_always(payload, always_token)
            return
        parsed = parse_confirmation_custom_id(action_id)
        if parsed is None:
            return
        token, answer = parsed
        user: dict[str, Any] = payload.get("user") or {}
        clicker = str(user.get("id") or "")
        posted = self._controls.cards.get(token)
        if posted is None:
            await _ephemeral_from_payload(payload, clicker, self._controls.missing_message(token))
            return
        refusal = await check_confirmation_admin(posted.prompt, clicker, posted.check_admin, answer)
        if refusal is not None:
            await _ephemeral(posted, clicker, refusal)
            return
        if refusal := self._controls.claim(token, clicker, answer):
            if refusal == NOT_YOURS_MESSAGE:
                refusal = refusal.format(requester=f"<@{posted.prompt.requester_platform_user_id}>")
            await _ephemeral(posted, clicker, refusal)
            return
        try:
            await _edit(posted, answer, answered_by=clicker)
        finally:
            posted.answered_edit_done.set()

    async def _handle_always(self, payload: dict[str, Any], token: str) -> None:
        user: dict[str, Any] = payload.get("user") or {}
        clicker = str(user.get("id") or "")
        posted = self._controls.cards.get(token)
        if posted is None:
            await _ephemeral_from_payload(payload, clicker, self._controls.missing_message(token))
            return
        if is_external_interactive(payload):
            # "Always allow" writes a standing rule: admin only, and a member of
            # another workspace is never one.
            # external_access imports the runtime, and the runtime holds these cards.
            from daimon.adapters.slack.external_access import host_only_notice

            await _ephemeral(posted, clicker, host_only_notice(None))
            return
        reference = posted.prompt.tool_rule
        if reference is None or posted.rule_factory is None or posted.rule_subject is None:
            await _ephemeral(posted, clicker, self._controls.missing_message(token))
            return
        try:
            # Where the click came from is the origin; the card never names it.
            card: dict[str, Any] = payload.get("message") or {}
            where: dict[str, Any] = payload.get("channel") or {}
            subject = replace(
                await posted.rule_subject(clicker, None),
                origin_channel_ids=origin_ids(
                    str(where.get("id") or "") or None,
                    card.get("thread_ts"),
                ),
            )
            scope = allowed_rule_scope(reference, subject)
        except Exception:
            scope = None
            subject = Subject()
        if scope is None:
            message = ONLY_ADMIN_MESSAGE
            if clicker == posted.prompt.requester_platform_user_id:
                message += "\n" + ASK_ADMIN_MESSAGE
            await _ephemeral(posted, clicker, message)
            return
        if refusal := self._controls.claim_admin(token):
            await _ephemeral(posted, clicker, refusal)
            return

        async def present(result: SaveResult) -> None:
            if result == "saved" and not posted.retired.is_set():
                how: ConfirmationHow = "always" if scope == "agent" else "channel"
                await _edit(posted, "approved", answered_by=clicker, how=how)

        save = start_rule_save(
            save_and_present(
                save_always_allow(
                    posted.rule_factory,
                    reference=reference,
                    scope=scope,
                    subject=subject,
                    clicker=clicker,
                    reload_subject=posted.rule_subject,
                ),
                present,
            )
        )
        try:
            queue_card_edit(
                _card_update(posted, "approved", answered_by=clicker, how="once"),
                card_key=("slack", posted.channel, posted.ts),
                failure_errors=(SlackApiError,),
                failed_event="slack.tool_confirmation.edit_failed",
            )
        except Exception:
            log.warning("slack.tool_confirmation.edit_failed", exc_info=True)
        finally:
            posted.answered_edit_done.set()
        result = await asyncio.shield(save)
        if result != "saved":
            await _ephemeral(
                posted,
                clicker,
                STALE_RULE_MESSAGE if result == "stale" else SAVE_FAILED_MESSAGE,
            )


async def _edit(
    posted: _PostedCard,
    state: ConfirmationCardState,
    *,
    answered_by: str | None,
    how: ConfirmationHow | None = None,
) -> None:
    await edit_card_within(
        _card_update(posted, state, answered_by=answered_by, how=how),
        card_key=("slack", posted.channel, posted.ts),
        budget_s=EDIT_TIMEOUT_S,
        failure_errors=(SlackApiError,),
        failed_event="slack.tool_confirmation.edit_failed",
    )


def _card_update(
    posted: _PostedCard,
    state: ConfirmationCardState,
    *,
    answered_by: str | None,
    how: ConfirmationHow | None = None,
) -> Awaitable[object]:
    card = build_confirmation_card(
        posted.prompt,
        state=state,
        answered_by_platform_user_id=answered_by,
        how=how
        if how is not None
        else "once"
        if answered_by and posted.prompt.tool_rules_enabled
        else None,
    )
    return posted.client.chat_update(  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]  # slack_sdk **kwargs: Unknown
        channel=posted.channel,
        ts=posted.ts,
        text=_plain_message_text(confirmation_card_text(card)),
        attachments=_attachment(card, posted.prompt),
        mrkdwn=False,
        parse="none",
    )


async def _ephemeral(posted: _PostedCard, user: str, text: str, *, plain: bool = False) -> None:
    """A refusal as a red card; ``plain`` is for the tool's own details, shown as content."""
    fields: dict[str, Any] = (
        {"text": text, "mrkdwn": False, "parse": "none"} if plain else notice_fields(text)
    )
    try:
        await posted.client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
            channel=posted.channel,
            user=user,
            thread_ts=posted.thread_ts,
            **fields,
        )
    except SlackApiError as err:
        log.warning("slack.tool_confirmation.ephemeral_failed", error=str(err))


async def _ephemeral_from_payload(payload: dict[str, Any], user: str, text: str) -> None:
    # No card in this process to borrow a client from (answered, expired, or
    # posted before a restart); the click's own response_url still answers.
    response_url = str(payload.get("response_url") or "")
    if not response_url:
        return
    try:
        await AsyncWebhookClient(response_url).send(
            attachments=notice_attachments(text), response_type="ephemeral", replace_original=False
        )
    except aiohttp.ClientError as err:
        log.warning("slack.tool_confirmation.ephemeral_failed", error=str(err), user=user)
