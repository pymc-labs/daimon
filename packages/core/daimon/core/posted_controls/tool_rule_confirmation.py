"""Snapshot, authorize and save an Always allow click on a pending card."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from contextlib import nullcontext
from dataclasses import replace
from typing import Any, Literal

import structlog
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.admin_actions import DelegatedAction
from daimon.core.authz import Action, Place, Subject, authorize
from daimon.core.confirmation import ConfirmationPrompt, ToolRuleCardReference
from daimon.core.membership import Membership
from daimon.core.native_admins import AdminCaller, load_live_subject
from daimon.core.stores import agent_tool_rules
from daimon.core.stores.identity import find_platform_principal
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)
SaveResult = Literal["saved", "stale", "failed"]
RuleScope = Literal["agent", "channel"]
RuleReader = Callable[[str, AsyncSession | None], Awaitable[Subject]]
MembershipReader = Callable[[str, AsyncSession], Awaitable[Membership]]


def rule_reader(
    factory: async_sessionmaker[AsyncSession] | None,
    *,
    tenant_id: uuid.UUID | None,
    platform: str,
    read_membership: MembershipReader,
) -> RuleReader:
    """The same uncached reader at claim and under the rule writer's lock."""

    async def read(clicker: str, db: AsyncSession | None) -> Subject:
        if factory is None or tenant_id is None or not clicker:
            return Subject()
        source = factory() if db is None else nullcontext(db)
        async with source as session:
            facts = await read_membership(clicker, session)
            if facts.is_member is not True or facts.is_bot:
                return Subject()
            principal = await find_platform_principal(
                session, tenant_id=tenant_id, platform=platform, external_id=clicker
            )
            if principal is not None and principal.foreign_home_id is not None:
                return Subject()
            subject = await load_live_subject(
                session,
                tenant_id=tenant_id,
                platform=platform,
                caller=AdminCaller(
                    platform_user_id=clicker,
                    is_server_admin=facts.is_admin,
                    role_ids=facts.role_ids,
                ),
                action=DelegatedAction.TOOL_RULES,
            )
            return replace(subject, verified_membership=True)

    return read


async def save_and_present(
    write: Awaitable[SaveResult],
    present: Callable[[SaveResult], Awaitable[None]],
) -> SaveResult:
    """Keep the write and its resulting card under one retained owner."""
    try:
        result = await write
    except Exception as error:
        _log.warning("tool_confirmation.rule_save_failed", error=str(error))
        result = "failed"
    await present(result)
    return result


_RULE_SAVES: set[asyncio.Task[SaveResult]] = set()


def start_rule_save(
    write: Coroutine[Any, Any, SaveResult],
) -> asyncio.Task[SaveResult]:
    """Own a claimed standing-rule write independently of the click handler."""
    task = asyncio.create_task(write, name="tool_confirmation.save_rule")
    _RULE_SAVES.add(task)

    def finished(done: asyncio.Task[SaveResult]) -> None:
        _RULE_SAVES.discard(done)
        if done.cancelled():
            _log.warning("tool_confirmation.rule_save_cancelled")
            return
        if (error := done.exception()) is not None:
            _log.warning("tool_confirmation.rule_save_failed", error=str(error))

    task.add_done_callback(finished)
    return task


async def drain_rule_saves(timeout_s: float) -> int:
    """Observe this event loop's retained saves under one absolute deadline."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(0.0, timeout_s)
    while True:
        pending = {task for task in _RULE_SAVES if task.get_loop() is loop and not task.done()}
        if not pending:
            return 0
        remaining = deadline - loop.time()
        if remaining <= 0:
            return len(pending)
        await asyncio.wait(pending, timeout=remaining)


async def shutdown_rule_saves(timeout_s: float) -> None:
    remaining = await drain_rule_saves(timeout_s)
    if remaining:
        _log.warning(
            "tool_confirmation.shutdown_rule_saves_pending",
            remaining=remaining,
            budget_s=timeout_s,
        )


ONLY_ADMIN_MESSAGE = "Only an admin can allow this for everyone."
ASK_ADMIN_MESSAGE = "Ask an admin, or use Approve for just this time."
STALE_RULE_MESSAGE = (
    "Approved this time only.\n"
    "Someone changed this tool's setting while the card waited, so Always allow wasn't saved."
)
SAVE_FAILED_MESSAGE = (
    "Approved this time only.\nAlways allow wasn't saved. Try again on the next card."
)


async def snapshot_tool_rule(
    prompt: ConfirmationPrompt, factory: async_sessionmaker[AsyncSession]
) -> ConfirmationPrompt:
    """Read both key revisions before posting; a failed read hides the button."""
    reference = prompt.tool_rule
    if reference is None:
        return prompt
    try:
        async with factory() as session:
            agent = await agent_tool_rules.get_rule(
                session,
                tenant_id=reference.tenant_id,
                agent_id=reference.agent_id,
                tool_key=reference.tool_key,
            )
            channel = (
                await agent_tool_rules.get_rule(
                    session,
                    tenant_id=reference.tenant_id,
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
    reload_subject: RuleReader,
) -> SaveResult:
    """CAS after a won settle; a replay of approval never calls this function."""
    channel_id = reference.channel_id if scope == "channel" else None
    expected_revision = (
        reference.channel_revision if scope == "channel" else reference.agent_revision
    )

    async def refresh(session: AsyncSession) -> Subject:
        current = await reload_subject(clicker, session)
        if current.platform_user_id != clicker:
            raise PermissionError("the approving account changed")
        return replace(current, origin_channel_ids=subject.origin_channel_ids)

    try:
        async with factory() as session, session.begin():
            await agent_tool_rules.set_rule(
                session,
                tenant_id=reference.tenant_id,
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
                refresh_actor=refresh,
            )
    except agent_tool_rules.StaleAgentToolRule:
        return "stale"
    except Exception as err:
        _log.warning("tool_confirmation.rule_save_failed", error=str(err))
        return "failed"
    return "saved"
