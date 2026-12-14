"""Snapshot, authorize and save an Always allow click on a pending card."""

from __future__ import annotations

from typing import Literal

import structlog
from daimon.core import rule_settings
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Action, Place, Subject, authorize
from daimon.core.confirmation import ConfirmationPrompt, ToolRuleCardReference
from daimon.core.stores import agent_tool_rules
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)
SaveResult = Literal["saved", "stale", "failed", "once"]
"""`once`: approved this time only, with nothing to save it to (`rule_settings.card_home`)."""
RuleScope = Literal["agent", "channel"]

ONLY_ADMIN_MESSAGE = "Only an admin can allow this for everyone."
ASK_ADMIN_MESSAGE = "Ask an admin, or use Approve for just this time."
STALE_RULE_MESSAGE = (
    "Approved this time only.\n"
    "Someone changed this tool's setting while the card waited, so Always allow wasn't saved."
)
SAVE_FAILED_MESSAGE = (
    "Approved this time only.\nAlways allow wasn't saved. Try again on the next card."
)
ONCE_ONLY_MESSAGE = "Approved this time only."


def not_saved_message(result: SaveResult) -> str:
    """What a chat app tells the person who pressed Always allow when nothing was saved."""
    if result == "stale":
        return STALE_RULE_MESSAGE
    return ONCE_ONLY_MESSAGE if result == "once" else SAVE_FAILED_MESSAGE


async def snapshot_tool_rule(
    prompt: ConfirmationPrompt, factory: async_sessionmaker[AsyncSession]
) -> ConfirmationPrompt:
    """Read both key revisions before posting; a failed read hides the button."""
    reference = prompt.tool_rule
    if reference is None:
        return prompt
    # The card's Space, when it carries one, was decided by its turn's own switch.
    home = rule_settings.RuleHome(
        reference.tenant_id,
        by_space=reference.space_id is not None,
        space_id=reference.space_id,
    )
    try:
        async with factory() as session:
            agent = await rule_settings.current(
                session,
                home,
                agent_id=reference.agent_id,
                tool_key=reference.tool_key,
                channel_id=None,
            )
            channel = (
                await rule_settings.current(
                    session,
                    home,
                    agent_id=reference.agent_id,
                    tool_key=reference.tool_key,
                    channel_id=reference.channel_id,
                )
                if reference.channel_id is not None
                else None
            )
    except Exception as err:
        _log.warning("tool_confirmation.rule_snapshot_failed", error=str(err))
        return prompt.model_copy(update={"tool_rule": None})
    return prompt.model_copy(
        update={
            "tool_rule": reference.model_copy(
                update={
                    "agent_revision": agent.revision if agent is not None else 0,
                    "channel_revision": channel.revision if channel is not None else 0,
                }
            )
        }
    )


def allowed_rule_scope(reference: ToolRuleCardReference, subject: Subject) -> RuleScope | None:
    """Use the same action checks as direct rule edits; workspace admins win."""
    policy = TenantAccessPolicy()
    if authorize(policy, subject=subject, action=Action.SET_AGENT_TOOL_RULE, place=Place()):
        return "agent"
    if reference.channel_id is not None and authorize(
        policy,
        subject=subject,
        action=Action.SET_CHANNEL_AGENT_TOOL_RULE,
        place=Place(channel_id=reference.channel_id),
    ):
        return "channel"
    return None


async def save_always_allow(
    factory: async_sessionmaker[AsyncSession],
    *,
    reference: ToolRuleCardReference,
    scope: RuleScope,
    subject: Subject,
    clicker: str,
) -> SaveResult:
    """CAS after a won settle; a replay of approval never calls this function. Saved by
    agent below Spaces On; On, in the Space the card carries while its place still reaches
    exactly that Space, and otherwise approved this time only (`rule_settings.card_home`)."""
    channel_id = reference.channel_id if scope == "channel" else None
    expected_revision = (
        reference.channel_revision if scope == "channel" else reference.agent_revision
    )
    try:
        home = await rule_settings.card_home(factory, reference=reference)
        if home is None:
            return "once"
        async with factory() as session, session.begin():
            await rule_settings.save(
                session,
                home,
                agent_id=reference.agent_id,
                agent_name=reference.agent_name,
                tool_key=reference.tool_key,
                channel_id=channel_id,
                server_url=reference.server_url,
                rule="allow",
                scope="chat",
                set_by=clicker,
                actor=subject,
                expected_revision=expected_revision,
            )
    except agent_tool_rules.StaleAgentToolRule:
        return "stale"
    except Exception as err:
        _log.warning("tool_confirmation.rule_save_failed", error=str(err))
        return "failed"
    return "saved"
