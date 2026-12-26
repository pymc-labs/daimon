"""Teams' `ConfirmationHook`: post a confirmation card, wait for its button.

Draws core's `posted_controls.confirmation` card as an Adaptive Card and routes
the click to the waiting turn through `PendingConfirmations`. The registry is
in-process, like the cancel registry: a restart ends the card and its turn together.
A card posted in a channel thread also sends the requester, the one person who
may answer it, an activity feed notice (`activity_feed`).
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC
from typing import TYPE_CHECKING

import structlog
from daimon.adapters.teams.activity_feed import ActivityFeed
from daimon.adapters.teams.card import notice_card
from daimon.adapters.teams.card_actions import (
    button,
    conversation_origin,
    submitted_fields,
    toast,
)
from daimon.adapters.teams.deployment_admins import admin_team_owners, is_deployment_admin
from daimon.adapters.teams.direct_chats import BotNotInTeam, DirectChats
from daimon.adapters.teams.identity import canonical_uuid, foreign_tenant
from daimon.adapters.teams.lifecycle import TEAMS_SEND_ERRORS, TeamsSender
from daimon.core.admin_actions import DelegatedAction
from daimon.core.authz import Subject
from daimon.core.confirmation import (
    ApprovedConfirmation,
    ConfirmationAnswer,
    ConfirmationHook,
    ConfirmationPrompt,
)
from daimon.core.membership import Membership
from daimon.core.native_admins import GroupLookupFailed
from daimon.core.outbound.opt_out import tag_opt_outs
from daimon.core.posted_controls.confirmation import (
    NOT_YOURS_MESSAGE,
    ConfirmationCard,
    ConfirmationCardState,
    build_confirmation_card,
    confirmation_card_text,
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
from microsoft_teams.api import (
    Account,
    AdaptiveCardInvokeActivity,
    AdaptiveCardInvokeResponse,
    MessageActivityInput,
)
from microsoft_teams.apps import ActivityContext
from microsoft_teams.cards import (
    ActionSet,
    AdaptiveCard,
    CardElement,
    Container,
    RichTextBlock,
    TextBlock,
    TextRun,
    ToggleVisibilityAction,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.adapters.teams.runtime import TeamsRuntime
    from daimon.core.turn.admission import Admission

__all__ = ["VERB", "TeamsConfirmationCards", "confirmation_adaptive_card"]

log = structlog.get_logger(__name__)

VERB = "tool_confirm"
_ANSWERS: dict[str, ConfirmationAnswer] = {"approve": "approved", "deny": "denied"}
#: Waits between attempts to send a card edit; the last value is unused.
_CARD_SEND_RETRY_DELAYS_S: tuple[float, ...] = (1.0, 3.0, 0.0)
#: The click's brief acknowledgement; the card itself updates through its queue.
_ANSWER_TOASTS: dict[ConfirmationAnswer, str] = {
    "approved": "Approved",
    "denied": "Denied",
    "expired": "Expired",
}

#: The activity feed line for a card waiting on its requester.
APPROVAL_NOTICE = "Waiting for your approval"

#: Most time a card edit may take.
EDIT_TIMEOUT_S = 2.0

#: Most blocks the Details of one card use; Teams refuses a message over about 28 KB, and
#: every block costs bytes of its own.
MAX_DETAIL_BLOCKS = 12


async def _is_admin_now(
    runtime: TeamsRuntime,
    clicker: str,
    *,
    action: DelegatedAction | None = DelegatedAction.TOOL_RULES,
) -> bool:
    """A live admin check at a click: a revoked team ownership counts at once.

    The cached owners answer first and only a yes is read again, so a click
    by anyone else costs no Graph read and can't spend the shared rate limit.
    """
    settings = runtime.settings.teams
    if settings is None:
        return False
    for fresh in (False, True):
        owners = admin_team_owners(runtime, fresh=fresh)
        if not await is_deployment_admin(
            settings, owners, user_id=clicker, runtime=runtime, action=action
        ):
            return False
    return True


def _footer(
    card: ConfirmationCard, prompt: ConfirmationPrompt, answered_by: str | None
) -> tuple[str, ...]:
    name = prompt.requester_display_name or answered_by or "requester"
    if card.state == "pending":
        # Teams renders TIME() in the reader's own timezone.
        expires = prompt.expires_at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        return (f"Only {name} can approve or deny", f"Expires {{{{TIME({expires})}}}}")
    if card.state in {"approved", "denied"}:
        if prompt.tool_rules_enabled and card.footer is not None:
            return (card.footer.format(actor=answered_by or card.answered_by_platform_user_id),)
        return (f"by {answered_by or name}",)
    return ()


def _detail_blocks(lines: tuple[str, ...]) -> list[CardElement]:
    """Details as at most `MAX_DETAIL_BLOCKS` blocks, so a long body can't bloat the card.

    A short list gets one block a line; a longer one is cut into runs of lines
    that each share a block, with the line breaks kept.
    """
    run = -(-len(lines) // MAX_DETAIL_BLOCKS) or 1
    return [
        RichTextBlock(inlines=[TextRun(text="\n".join(lines[start : start + run]))])
        for start in range(0, len(lines), run)
    ]


def confirmation_adaptive_card(
    card: ConfirmationCard, prompt: ConfirmationPrompt, *, answered_by: str | None = None
) -> AdaptiveCard:
    """`card` as an Adaptive Card; buttons only while pending."""
    # Teams parses Markdown in TextBlock. TextRun keeps tool-provided words literal.
    body: list[CardElement] = [
        RichTextBlock(inlines=[TextRun(text=card.headline, weight="Bolder", size="Medium")])
    ]
    if card.body:
        body.append(RichTextBlock(inlines=[TextRun(text=card.body)]))
    if card.consequence:
        body.append(RichTextBlock(inlines=[TextRun(text=card.consequence)]))
    if prompt.admin:
        body.extend(RichTextBlock(inlines=[TextRun(text=line)]) for line in card.detail_lines)
    if card.token is not None:
        body.append(Container(items=[], separator=True))
        approve = button(
            VERB,
            "Confirm" if prompt.admin else "Approve",
            "approve",
            style="positive",
            token=card.token,
        )
        deny = button(
            VERB,
            "Deny",
            "deny",
            style="destructive",
            token=card.token,
        )
        actions = [approve, deny]
        if card.allow_always:
            actions.append(button(VERB, "Always allow", "always", token=card.token))
        detail_lines = card.detail_lines or ("No additional details.",)
        body.append(
            Container(
                id="approval-details",
                is_visible=False,
                items=_detail_blocks(tuple(detail_lines)),
            )
        )
        body.append(
            ActionSet(
                actions=[
                    *actions,
                    ToggleVisibilityAction(title="Details", target_elements=["approval-details"]),
                ],
            )
        )
    for line in _footer(card, prompt, answered_by):
        body.append(TextBlock(text=line, is_subtle=True, size="Small", wrap=True))
    style = (
        "warning" if card.state == "pending" else "good" if card.state == "approved" else "emphasis"
    )
    return AdaptiveCard(
        body=[Container(style=style, items=body)], fallback_text=confirmation_card_text(card)
    )


@dataclass(frozen=True)
class _PostedCard:
    prompt: ConfirmationPrompt
    conversation_id: str
    service_url: str | None
    message_id: str
    answered_edit_done: asyncio.Event = field(default_factory=asyncio.Event)
    retired: asyncio.Event = field(default_factory=asyncio.Event)
    check_admin: Callable[[ConfirmationPrompt, str], Awaitable[str | None]] | None = None
    rule_factory: async_sessionmaker[AsyncSession] | None = None
    rule_subject: RuleReader | None = None
    entra_tenant_id: str | None = None


class TeamsConfirmationCards:
    """Posted confirmation cards awaiting a click, keyed by token."""

    def __init__(
        self,
        sender: TeamsSender,
        *,
        feed: ActivityFeed | None = None,
        direct: DirectChats | None = None,
        post_wait_s: float = 1.5,
    ) -> None:
        self._sender = sender
        self._feed = feed
        self._direct = direct
        # A press is answered inside Teams' 5 s invoke window, which an admin card's own
        # check (database and Graph) already uses: the wait stays short.
        self._controls = PostedConfirmations[_PostedCard](post_wait_s=post_wait_s)
        self._always_tasks: set[asyncio.Task[None]] = set()

    def hook(
        self,
        *,
        conversation_id: str,
        service_url: str | None,
        team_group_id: str | None = None,
        requester_display_name: str | None = None,
        runtime: TeamsRuntime | None = None,
        admission: Admission | None = None,
        tenant_id: uuid.UUID | None = None,
        account_id: uuid.UUID | None = None,
        prepare_admin: Callable[[ConfirmationPrompt], Awaitable[ConfirmationPrompt]] | None = None,
        check_admin: Callable[[ConfirmationPrompt, str], Awaitable[str | None]] | None = None,
    ) -> ConfirmationHook:
        """A hook that posts each prompt's card into the turn's conversation.

        `team_group_id` is the channel's team, from the inbound activity, for its notice.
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
                    return await _is_admin_now(runtime, clicker, action=None)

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
                        platform="teams",
                        channel_id=admission.origin_channel_id,
                    )
                    if admission is not None and admission.origin_channel_id is not None
                    else None,
                )

        rule_factory = runtime.sessionmaker if runtime is not None else None

        async def read_membership(clicker: str, db: AsyncSession) -> Membership:
            from daimon.adapters.teams.deployment_admins import deployment_role
            from daimon.adapters.teams.team_owners import team_member_lookup
            from daimon.core.stores.domain import Role
            from daimon.core.stores.teams_installations import list_teams_installations
            from daimon.core.stores.tenants import get_tenant

            if runtime is None or tenant_id is None:
                return Membership()
            settings = runtime.settings.teams
            tenant = await get_tenant(db, tenant_id)
            if settings is None or tenant is None or tenant.external_id != settings.tenant_id:
                return Membership()
            role = await deployment_role(
                settings, admin_team_owners(runtime, fresh=True), user_id=clicker
            )
            if role is Role.ADMIN:
                return Membership(is_member=True, is_admin=True)
            if team_group_id is None and self._direct is not None:
                try:
                    member = await self._direct.member(conversation_id, clicker, strict=True)
                except (BotNotInTeam, *TEAMS_SEND_ERRORS):
                    # An unavailable conversation roster proves nothing. An
                    # installed team can independently confirm membership.
                    pass
                else:
                    return Membership(is_member=member is not None)
            members = team_member_lookup(runtime, fresh=True)
            if members is None:
                return Membership()
            groups = (
                [team_group_id]
                if team_group_id is not None
                else [
                    installation.group_id
                    for installation in await list_teams_installations(db, tenant_id=tenant_id)
                ]
            )
            failed = False
            for group_id in groups:
                try:
                    roster = await members(group_id)
                except GroupLookupFailed:
                    failed = True
                    continue
                if clicker in roster:
                    return Membership(is_member=True)
            return Membership() if failed else Membership(is_member=False)

        rule_subject = rule_reader(
            rule_factory,
            tenant_id=tenant_id,
            platform="teams",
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
            if requester_display_name:
                prompt = prompt.model_copy(
                    update={"requester_display_name": requester_display_name}
                )

            async def post(token: str) -> _PostedCard:
                card = build_confirmation_card(
                    prompt, state="pending", token=token, allow_always=prompt.tool_rule is not None
                )
                message = MessageActivityInput().add_card(confirmation_adaptive_card(card, prompt))
                sent = await self._sender.send(conversation_id, message, service_url=service_url)
                if self._feed is not None:
                    self._feed.notify(
                        conversation_id,
                        sent.id,
                        recipient_id=prompt.requester_platform_user_id,
                        text=APPROVAL_NOTICE,
                        preview=card.headline,
                        group_id=team_group_id,
                    )
                posted = _PostedCard(
                    prompt,
                    conversation_id,
                    service_url,
                    sent.id,
                    check_admin=check_admin,
                    rule_factory=rule_factory,
                    rule_subject=rule_subject,
                    entra_tenant_id=(
                        runtime.settings.teams.tenant_id
                        if runtime is not None and runtime.settings.teams is not None
                        else None
                    ),
                )
                posted_cards.append(posted)
                return posted

            async def retire(posted: _PostedCard, state: ConfirmationCardState) -> None:
                posted.retired.set()
                await self._edit(posted, state)

            async def remind() -> None:
                # Once, after a while: a line in the conversation, and the
                # requester's activity feed (what reaches them in Teams).
                # An @mention of the requester, as the completion ping does.
                requester = Account(
                    id=prompt.requester_platform_user_id,
                    name=prompt.requester_display_name or "you",
                )
                if tenant_id is not None and await tag_opt_outs(
                    rule_factory,
                    tenant_id=tenant_id,
                    platform="teams",
                    user_ids=[prompt.requester_platform_user_id],
                ):
                    # Someone who asked never to be tagged gets the line without the @mention.
                    mention = None
                else:
                    mention = requester
                sent = await self._sender.send(
                    conversation_id,
                    notice_card(STILL_WAITING_MESSAGE, error=False, mention=mention),
                    service_url=service_url,
                )
                if self._feed is not None:
                    self._feed.notify(
                        conversation_id,
                        sent.id,
                        recipient_id=prompt.requester_platform_user_id,
                        text=STILL_WAITING_MESSAGE,
                        preview=prompt.title,
                        group_id=team_group_id,
                    )

            result = await self._controls.confirm(
                prompt,
                post=post,
                retire=retire,
                remind=remind,
            )
            if result == "approved" and posted_cards:
                answered_posted = posted_cards[0]

                async def retire_unsent() -> None:
                    # Queued behind the Approved edit on the same card
                    # (`edit_card_within` keeps per-card call order).
                    await answered_posted.answered_edit_done.wait()
                    answered_posted.retired.set()
                    await self._edit(answered_posted, "stopped")

                return ApprovedConfirmation(answer="approved", retire_unsent=retire_unsent)
            return result

        return _confirm

    async def on_action(
        self, ctx: ActivityContext[AdaptiveCardInvokeActivity]
    ) -> AdaptiveCardInvokeResponse:
        """Approve/Deny click: only the requester's first click answers."""
        activity = ctx.activity
        data = submitted_fields(activity.value.action.data)
        token = str(data.get("token") or "")
        if data.get("op") == "always":
            posted = await self._controls.card(token)
            if posted is None or posted.prompt.tool_rule is None:
                return toast(self._controls.missing_message(token))
            if canonical_uuid(activity.from_.aad_object_id) is None:
                return toast(ONLY_ADMIN_MESSAGE)
            task = asyncio.create_task(self._on_always(ctx, token))
            self._always_tasks.add(task)
            task.add_done_callback(self._always_tasks.discard)
            return toast("Checking you're an admin...")
        answer = _ANSWERS.get(str(data.get("op") or ""))
        posted = await self._controls.card(token)
        if posted is None or answer is None:
            return toast(self._controls.missing_message(token))
        clicker = canonical_uuid(activity.from_.aad_object_id)
        refusal = await check_confirmation_admin(posted.prompt, clicker, posted.check_admin, answer)
        if refusal is not None:
            return toast(refusal)
        if refusal := self._controls.claim(token, clicker, answer):
            if refusal == NOT_YOURS_MESSAGE:
                refusal = refusal.format(
                    requester=posted.prompt.requester_display_name or "requester"
                )
            return toast(refusal)
        card = build_confirmation_card(
            posted.prompt,
            state=answer,
            answered_by_platform_user_id=clicker,
            how="once" if posted.prompt.tool_rules_enabled else None,
        )
        name = activity.from_.name
        # The answered card goes through the card's edit queue, registered
        # before this returns, rather than as the invoke response: a delayed
        # response could otherwise land after a Stopped retire that followed.
        queue_card_edit(
            self._send_card(posted, card, answered_by=name),
            card_key=self._card_key(posted),
            failure_errors=TEAMS_SEND_ERRORS,
            failed_event="teams.tool_confirmation.edit_failed",
        )
        posted.answered_edit_done.set()
        return toast(_ANSWER_TOASTS[answer])

    async def _on_always(
        self, ctx: ActivityContext[AdaptiveCardInvokeActivity], token: str
    ) -> None:
        posted = await self._controls.card(token)
        if posted is None:
            return
        reference = posted.prompt.tool_rule
        if reference is None or posted.rule_factory is None or posted.rule_subject is None:
            return
        clicker = canonical_uuid(ctx.activity.from_.aad_object_id)
        if clicker is None:
            return
        host = canonical_uuid(ctx.activity.conversation.tenant_id)
        if (
            host is None
            or (posted.entra_tenant_id is not None and host != posted.entra_tenant_id)
            or foreign_tenant(ctx.activity.from_, ctx.activity.channel_data, ours=host) is not None
        ):
            await self._notify_clicker(ctx, ONLY_ADMIN_MESSAGE)
            return
        try:
            # Where the click came from is the origin; the card never names it.
            subject = replace(
                await posted.rule_subject(clicker, None),
                origin_channel_ids=conversation_origin(ctx.activity.conversation.id),
            )
            scope = allowed_rule_scope(reference, subject)
        except Exception:
            subject = Subject()
            scope = None
        if scope is None:
            message = ONLY_ADMIN_MESSAGE
            if clicker == posted.prompt.requester_platform_user_id:
                message += "\n" + ASK_ADMIN_MESSAGE
            await self._notify_clicker(ctx, message)
            return
        if refusal := self._controls.claim_admin(token):
            await self._notify_clicker(ctx, refusal)
            return

        async def present(result: SaveResult) -> None:
            if result != "saved" or posted.retired.is_set():
                return
            card = build_confirmation_card(
                posted.prompt,
                state="approved",
                answered_by_platform_user_id=clicker,
                how="always" if scope == "agent" else "channel",
            )
            queue_card_edit(
                self._send_card(posted, card, answered_by=ctx.activity.from_.name),
                card_key=self._card_key(posted),
                failure_errors=TEAMS_SEND_ERRORS,
                failed_event="teams.tool_confirmation.edit_failed",
            )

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
            once = build_confirmation_card(
                posted.prompt,
                state="approved",
                answered_by_platform_user_id=clicker,
                how="once",
            )
            queue_card_edit(
                self._send_card(posted, once, answered_by=ctx.activity.from_.name),
                card_key=self._card_key(posted),
                failure_errors=TEAMS_SEND_ERRORS,
                failed_event="teams.tool_confirmation.edit_failed",
            )
        except Exception:
            log.warning("teams.tool_confirmation.edit_failed", exc_info=True)
        finally:
            posted.answered_edit_done.set()
        result = await asyncio.shield(save)
        if result != "saved":
            await self._notify_clicker(
                ctx, STALE_RULE_MESSAGE if result == "stale" else SAVE_FAILED_MESSAGE
            )

    @staticmethod
    def _card_key(posted: _PostedCard) -> object:
        return ("teams", posted.conversation_id, posted.message_id)

    async def _notify_clicker(
        self, ctx: ActivityContext[AdaptiveCardInvokeActivity], message: str
    ) -> None:
        conversation_type = ctx.activity.conversation.conversation_type
        if conversation_type not in {"personal", "channel", "groupChat", "meeting"}:
            log.warning("teams.tool_confirmation.private_notice_unknown_conversation")
            return
        notice = notice_card(message, error=True)
        if conversation_type != "personal":
            notice.recipient = ctx.activity.from_.model_copy(update={"is_targeted": True})
        try:
            await ctx.send(notice)
        except Exception as err:
            log.warning("teams.tool_confirmation.private_notice_failed", error=str(err))

    def _send_card(
        self, posted: _PostedCard, card: ConfirmationCard, *, answered_by: str | None = None
    ) -> Awaitable[object]:
        edit = MessageActivityInput(id=posted.message_id).add_card(
            confirmation_adaptive_card(card, posted.prompt, answered_by=answered_by)
        )

        async def _send_with_retry() -> object:
            # The click was acknowledged and its token claimed, so a failed
            # card edit could never be repaired by another click: retry a
            # transient failure a few times before giving up (and logging).
            for attempt, delay in enumerate(_CARD_SEND_RETRY_DELAYS_S):
                try:
                    return await self._sender.send(
                        posted.conversation_id, edit, service_url=posted.service_url
                    )
                except TEAMS_SEND_ERRORS:
                    if attempt == len(_CARD_SEND_RETRY_DELAYS_S) - 1:
                        raise
                    await asyncio.sleep(delay)
            raise AssertionError("unreachable")

        return _send_with_retry()

    async def _edit(self, posted: _PostedCard, state: ConfirmationCardState) -> None:
        card = build_confirmation_card(posted.prompt, state=state)
        # Bounded for the turn, finished in the background (`edit_card_within`).
        await edit_card_within(
            self._send_card(posted, card),
            card_key=self._card_key(posted),
            budget_s=EDIT_TIMEOUT_S,
            failure_errors=TEAMS_SEND_ERRORS,
            failed_event="teams.tool_confirmation.edit_failed",
        )
