"""Which agent a Teams personal chat reaches, by the DM grants, rules and picks Slack uses.

A chat is pinned by a hand-over binding on the chat itself, the one Switch to
agent writes. A chat with none is routed on its first message
(`daimon.core.dm_routing`): one agent starts at once, several get a card of
buttons whose pick answers every message the burst held for it, and a refusal says why.
In an unrouted workspace with no default, the chat's own agent answers unpinned.
Each turn rechecks the pinned agent's grant with the cached team rosters
(`daimon.core.direct_messages.require_dm_turn_grant`).
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from functools import partial
from time import time
from typing import Final

import anthropic
import structlog
from daimon.adapters.teams.card import notice_adaptive_card, notice_card
from daimon.adapters.teams.card_actions import (
    FAILED,
    button,
    card_actor,
    guarded,
    replace_card,
    submitted_fields,
    toast,
)
from daimon.adapters.teams.identity import DENIED, TeamsInbound
from daimon.adapters.teams.lifecycle import TEAMS_SEND_ERRORS
from daimon.adapters.teams.runtime import TeamsRuntime
from daimon.adapters.teams.team_owners import team_group_lookup
from daimon.core.authz import build_subject
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.direct_messages import DM_AGENT_REFUSED, dm_permission_text
from daimon.core.dm_access import (
    DmAgent,
    decide_dm,
    list_routable_dm_agents,
    lookup_dm_groups,
)
from daimon.core.dm_debounce import (
    PICK_EXPIRED,
    PICK_SECONDS,
    DmBurst,
    DmBursts,
    PickOutcome,
    React,
    retain_pick,
)
from daimon.core.dm_routing import DmChoose, DmDecision, DmRefused, DmStart, DmUnchecked, Route
from daimon.core.errors import DaimonError
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.dm_access import set_pick
from daimon.core.stores.domain import ThreadAgentBindingRow
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.thread_agent_bindings import get_binding, upsert_responder_binding
from microsoft_teams.api import (
    AdaptiveCardInvokeActivity,
    AdaptiveCardInvokeResponse,
    MessageActivityInput,
)
from microsoft_teams.apps import ActivityContext

__all__ = [
    "UNCHECKED",
    "VERB",
    "TeamsDmPick",
    "chat_groups",
    "route_personal_chat",
]

log = structlog.get_logger()

VERB: Final = "dm_pick_agent"
UNCHECKED: Final = "I couldn't check your access just now.\n\nTry again in a minute."
_CHOOSE: Final = "Several agents can answer you here.\n\nChoose one."
_MAX_CHOICES: Final = 6

Post = Callable[[MessageActivityInput], Awaitable[None]]


async def chat_groups(
    runtime: TeamsRuntime, *, tenant_id: uuid.UUID, user_id: str, fresh: bool
) -> frozenset[str] | None:
    """The granted or ruled teams `user_id` is in; None when a roster could not be read."""
    return await lookup_dm_groups(
        runtime.sessionmaker,
        tenant_id=tenant_id,
        user_id=user_id.lower(),
        groups=team_group_lookup(runtime, fresh=fresh),
    )


async def _decide(
    runtime: TeamsRuntime, *, tenant_id: uuid.UUID, user_id: str
) -> tuple[DmDecision, list[DmAgent], uuid.UUID | None]:
    """The route for a chat with no agent yet, with the person's teams read afresh.

    When the agents cannot be listed the chat is `unrouted`: its own agent answers, as
    before DM routing, rather than the chat going unanswered.
    """
    groups = await chat_groups(runtime, tenant_id=tenant_id, user_id=user_id, fresh=True)
    async with runtime.sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
        try:
            agents = await list_routable_dm_agents(
                session,
                tenant_id=tenant_id,
                anthropic=runtime.turn_deps.anthropic,
                records=runtime.turn_deps.sessionmaker,
            )
        except (DaimonError, MAResolverMissError, anthropic.APIError) as error:
            log.warning(
                "teams.dm.agents_unlisted",
                causes=backend_refusal_causes(error),
                error_type=type(error).__name__,
            )
            return DmDecision(DmRefused("unrouted")), [], None
        principal = await find_platform_principal(
            session, tenant_id=tenant_id, platform="teams", external_id=user_id
        )
        account_id = None if principal is None else principal.account_id
        decision = await decide_dm(
            session,
            runtime.settings,
            policy,
            tenant_id=tenant_id,
            platform="teams",
            agents=agents,
            subject=build_subject(is_admin=False, platform_user_id=user_id.lower()),
            account_id=account_id,
            groups=groups,
        )
    return decision, agents, account_id


async def _pin(
    runtime: TeamsRuntime,
    *,
    tenant_id: uuid.UUID,
    chat: str,
    agent: DmAgent,
    account_id: uuid.UUID | None,
    remember_pick: bool,
) -> None:
    """Bind the chat to `agent`, as Switch to agent does; a pick is saved for next time."""
    now = datetime.now(UTC)
    async with runtime.sessionmaker() as session, session.begin():
        await upsert_responder_binding(
            session,
            tenant_id=tenant_id,
            platform="teams",
            parent_channel_id=chat,
            thread_id=chat,
            responder_ma_agent_id=agent.ma_agent_id,
            responder_name=agent.name,
            created_by_account_id=account_id,
            now=now,
        )
        if remember_pick and account_id is not None:
            await set_pick(
                session, tenant_id=tenant_id, account_id=account_id, agent_name=agent.name, now=now
            )


def _refusal(route: Route) -> str:
    if isinstance(route, DmUnchecked):
        return UNCHECKED
    if isinstance(route, DmRefused) and route.reason == "no_agent":
        return dm_permission_text("teams")
    return DM_AGENT_REFUSED


async def _binding(
    runtime: TeamsRuntime, *, tenant_id: uuid.UUID, chat: str
) -> ThreadAgentBindingRow | None:
    async with runtime.sessionmaker() as session:
        return await get_binding(
            session, tenant_id=tenant_id, platform="teams", parent_channel_id=chat, thread_id=chat
        )


async def route_personal_chat(
    runtime: TeamsRuntime,
    inbound: TeamsInbound,
    *,
    tenant_id: uuid.UUID,
    post: Post,
    burst: DmBurst[TeamsInbound],
    bursts: DmBursts[str, TeamsInbound],
    mark: React[TeamsInbound],
) -> bool:
    """True to answer `inbound`; False once the person was told why not.

    Only a personal chat with no binding is routed; a bound one is rechecked after admission.
    When several agents may answer, `burst` holds every message until a pick, on any
    process, binds the chat (`DmBurst.hold`).
    """
    chat = inbound.conversation_id
    if inbound.kind != "dm" or inbound.setup_thread_id is not None:
        return True
    if await _binding(runtime, tenant_id=tenant_id, chat=chat) is not None:
        return True
    decision, agents, account_id = await _decide(
        runtime, tenant_id=tenant_id, user_id=inbound.user_id
    )
    route = decision.route
    log.info("teams.dm.routed", route=type(route).__name__)
    if isinstance(route, DmRefused) and route.reason == "unrouted":
        return True  # the chat's own agent answers, as before DM routing
    if isinstance(route, DmStart):
        agent = next(a for a in agents if a.name == route.agent)
        await _pin(
            runtime,
            tenant_id=tenant_id,
            chat=chat,
            agent=agent,
            account_id=account_id,
            remember_pick=False,
        )
        return True
    if not isinstance(route, DmChoose):
        await post(notice_card(_refusal(route)))
        return False
    until = int(time() + PICK_SECONDS)
    pick_id = uuid.uuid4().hex
    choices = [
        button(VERB, name, "pick", agent=name, until=until, pick_id=pick_id)
        for name in route.agents[:_MAX_CHOICES]
    ]
    card = (chat, pick_id)
    bursts.remember_card(card, burst)
    try:
        await post(notice_card(_CHOOSE, actions=choices, error=False))
        found = partial(_binding, runtime, tenant_id=tenant_id, chat=chat)
        if await burst.hold(found, mark, PICK_SECONDS) is not None:
            return True
        outcome = PickOutcome.INTERRUPTED if burst.stopped else PickOutcome.EXPIRED
        if bursts.claim_card(card, burst, outcome) and outcome is PickOutcome.EXPIRED:
            burst.end()
            await retain_pick(post(notice_card(PICK_EXPIRED)))
        return False
    finally:
        bursts.forget_card(card, burst)


class TeamsDmPick:
    """Agent choice clicks in a personal chat: recheck, pin, then wake the held burst.

    A late click is refused by the expiry on its button; the holder already said so. A
    refused click ends the held burst at once.
    """

    def __init__(
        self,
        runtime: TeamsRuntime,
        *,
        held: Callable[[str, str], DmBurst[TeamsInbound] | None],
        begin: Callable[[str, str, DmBurst[TeamsInbound] | None], bool],
        finish: Callable[[str, str, DmBurst[TeamsInbound] | None, PickOutcome], None],
    ) -> None:
        self._runtime = runtime
        self._held = held
        self._begin = begin
        self._finish = finish

    async def on_action(
        self, ctx: ActivityContext[AdaptiveCardInvokeActivity]
    ) -> AdaptiveCardInvokeResponse:
        return await guarded(self._on_action(ctx), toast(FAILED), "teams.dm.pick_failed")

    async def _on_action(
        self, ctx: ActivityContext[AdaptiveCardInvokeActivity]
    ) -> AdaptiveCardInvokeResponse:
        runtime, activity = self._runtime, ctx.activity
        actor = await card_actor(runtime, activity)
        if actor is None:
            return toast(DENIED)
        fields = submitted_fields(activity.value.action.data)
        name, until = str(fields.get("agent") or ""), str(fields.get("until") or "")
        pick_id = str(fields.get("pick_id") or activity.reply_to_id or activity.id)
        if activity.conversation.conversation_type != "personal" or not name:
            return toast(FAILED)
        chat = activity.conversation.id.split(";", 1)[0]
        burst = self._held(chat, pick_id)
        if not until.isdigit() or int(until) < time():
            if burst is not None:
                if burst.picking:
                    return toast(FAILED)
                if self._begin(chat, pick_id, burst):
                    self._finish(chat, pick_id, burst, PickOutcome.EXPIRED)
            return replace_card(notice_adaptive_card(PICK_EXPIRED))
        if not self._begin(chat, pick_id, burst):
            return toast(FAILED)

        async def complete() -> tuple[PickOutcome, str]:
            return await guarded(
                self._start_pick(chat, actor.tenant_id, actor.user_id, name),
                (PickOutcome.REFUSED, FAILED),
                "teams.dm.pick_failed",
                errors=(Exception,),
            )

        result = retain_pick(complete())
        try:
            outcome, text = await asyncio.shield(result)
        except asyncio.CancelledError:
            # The invoke can no longer return a card. Let its claimant use the
            # same conversation's bot transport, including the fallback post.
            async def deliver() -> None:
                outcome, text = await result
                card = notice_adaptive_card(text, error=outcome is not PickOutcome.SELECTED)
                try:
                    if activity.reply_to_id:
                        try:
                            await ctx.send(
                                MessageActivityInput(id=activity.reply_to_id).add_card(card)
                            )
                            return
                        except TEAMS_SEND_ERRORS:
                            pass
                    with contextlib.suppress(*TEAMS_SEND_ERRORS):
                        await ctx.send(MessageActivityInput().add_card(card))
                finally:
                    self._finish(chat, pick_id, burst, outcome)

            retain_pick(deliver())
            raise
        self._finish(chat, pick_id, burst, outcome)
        return replace_card(notice_adaptive_card(text, error=outcome is not PickOutcome.SELECTED))

    async def _start_pick(
        self, chat: str, tenant_id: uuid.UUID, user_id: str, name: str
    ) -> tuple[PickOutcome, str]:
        runtime = self._runtime
        decision, agents, account_id = await _decide(runtime, tenant_id=tenant_id, user_id=user_id)
        if not decision.may_use(name):
            refusal = UNCHECKED if isinstance(decision.route, DmUnchecked) else DM_AGENT_REFUSED
            return PickOutcome.REFUSED, refusal
        agent = next(a for a in agents if a.name == name)
        await _pin(
            runtime,
            tenant_id=tenant_id,
            chat=chat,
            agent=agent,
            account_id=account_id,
            remember_pick=True,
        )
        log.info("teams.dm.picked", agent=name)
        return PickOutcome.SELECTED, f"You chose {name}."
