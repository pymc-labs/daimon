"""The Teams memory command only clears the caller's own notes."""

from __future__ import annotations

import anthropic
import structlog
from daimon.adapters.teams.card_actions import clip
from daimon.adapters.teams.commands import CommandContext
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.errors import DaimonError
from daimon.core.memory_view import (
    get_own_personal_memory_store,
    memory_views_gone,
    parse_memory_args,
    personal_memory_reply,
    resolve_channel_agent,
)
from daimon.core.turn_hold import RequesterOrg
from microsoft_teams.cards import AdaptiveCard, CardElement, TextBlock

log = structlog.get_logger()
VIEWS_GONE = memory_views_gone("memory")


def _card(title: str, *, hint: str | None = None) -> AdaptiveCard:
    title = clip(title, 300)
    body: list[CardElement] = [TextBlock(text=title, wrap=True)]
    if hint is not None:
        body.append(TextBlock(text=clip(hint, 1000), wrap=True))
    return AdaptiveCard(body=body, fallback_text=title)


async def show_memory(context: CommandContext) -> None:
    request = parse_memory_args(context.args)
    asked = context.asked_in or context.inbound
    try:
        if request.kind == "invalid":
            message = VIEWS_GONE
        else:
            agent = await resolve_channel_agent(
                context.runtime.sessionmaker,
                context.runtime.anthropic,
                tenant_id=context.tenant_id,
                platform="teams",
                user_id=asked.user_id,
                channel_id=asked.channel_id,
                default=context.runtime.deployment_default,
                requester_org=RequesterOrg.HOST,
                channel_shared=None,
                thread_id=asked.thread_id if asked.thread_id != asked.channel_id else None,
            )
            if agent is None:
                message = "No agent is available here."
            else:
                reply = await personal_memory_reply(
                    await get_own_personal_memory_store(
                        context.runtime.sessionmaker, context.runtime.anthropic, agent
                    ),
                    agent_name=agent.agent_name,
                    request=request,
                    command="memory",
                    held=agent.hold is not None,
                )
                await context.send_card(_card(reply.title, hint=reply.hint))
                return
    except (DaimonError, anthropic.APIError) as exc:
        log.warning("teams.memory.failed", exc_info=exc, causes=backend_refusal_causes(exc))
        message = (
            str(exc)
            if isinstance(exc, DaimonError)
            else "Couldn't clear your notes. Try again in a minute."
        )
    await context.send_card(_card(message))
