"""Runs Daimon actions (`daimon.core.daimon_actions`) for a workflow's Action steps, in
this process, behind the Action step's own tool client.

The Action step executor does everything else as for any tool: the unattended decision,
test runs, approvals, send intent and retries. This client only answers the reserved
server, then runs the action's handler where a server's `tools/call` would go out.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from uuid import UUID

import structlog
from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import AgentRef
from daimon.core.company_emails import company_email_handlers
from daimon.core.config import Settings
from daimon.core.daimon_actions import DAIMON_ACTIONS_SERVER, daimon_action
from daimon.core.executing_agent import executing_agent_ref
from daimon.core.lead_intake_workflow import lead_intake_handlers
from daimon.core.ma_resolver import ResolverCache
from daimon.core.workflows.action_step import Claim, NotClaimed, ToolClient, ToolFailed
from daimon.core.workflows.runs import StepWork
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

#: Where a Daimon action "is": no server has this address.
DAIMON_ACTIONS_URL = "daimon-actions:"

#: Runs one Daimon action for the step's run; raises `ToolFailed` to fail the step.
type Handler = Callable[[StepWork], Awaitable[JsonValue]]


@dataclass(frozen=True)
class DaimonActionsClient:
    """The step's tool client, which also runs the Daimon actions `handlers` names."""

    servers: ToolClient
    handlers: Mapping[str, Handler]

    async def server_url(self, work: StepWork, server: str, /) -> str | None:
        if server == DAIMON_ACTIONS_SERVER:
            return DAIMON_ACTIONS_URL
        return await self.servers.server_url(work, server)

    async def call(
        self,
        work: StepWork,
        url: str,
        tool: str,
        args: dict[str, JsonValue],
        /,
        *,
        timeout_s: float | None = None,
        asked: bool = False,
        channel: str | None = None,
        claim: Claim | None = None,
    ) -> JsonValue:
        if url != DAIMON_ACTIONS_URL:
            return await self.servers.call(
                work, url, tool, args, timeout_s=timeout_s, asked=asked, channel=channel,
                claim=claim,
            )  # fmt: skip
        handler = self.handlers.get(tool)
        if handler is None or daimon_action(DAIMON_ACTIONS_SERVER, tool) is None:
            raise ToolFailed(
                "Daimon cannot run this step here.",
                sent=False,
                step="Ask an admin to update Daimon.",
            )
        # No agent's tool rule names an action: rules are kept per connection, and an action
        # has none. The operator's denies and the publish grants govern it, as the Action
        # step executor applies them before this call.
        if claim is not None and not await claim():
            raise NotClaimed
        deadline = asyncio.timeout(timeout_s)
        try:
            async with deadline:
                return await handler(work)
        except ToolFailed:
            raise
        except TimeoutError:
            if not deadline.expired():
                raise ToolFailed("Daimon could not finish this step.", transient=True) from None
            raise ToolFailed("The step ran out of time.", transient=True) from None
        except Exception:
            # It may have half-run: the executor reads that as sent, so a write that is not
            # repeatable is never run again blindly.
            log.warning("daimon_action.failed", action=tool, exc_info=True)
            raise ToolFailed("Daimon could not finish this step.", transient=True) from None


def daimon_action_handlers(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    fernet: MultiFernet | None,
    client: AsyncAnthropic,
    cache: ResolverCache,
) -> dict[str, Handler]:
    """Every Daimon action this scheduler runs, by name. An action the registry lists and
    no handler runs fails its step before anything is sent. Lead intake's need the
    deployment's keys (`fernet`); without them none of those runs."""

    async def agent_ref(policy: TenantAccessPolicy, tenant_id: UUID, agent_id: UUID) -> AgentRef:
        return await executing_agent_ref(
            client, cache, sessions, policy, tenant_id=tenant_id, agent_id=agent_id
        )

    handlers = company_email_handlers(sessions, settings)
    if fernet is None:
        return handlers
    return {**lead_intake_handlers(sessions, settings, fernet, agent_ref), **handlers}
