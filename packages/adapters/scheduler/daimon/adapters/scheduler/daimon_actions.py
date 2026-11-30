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

from daimon.core.daimon_actions import DAIMON_ACTIONS_SERVER, daimon_action
from daimon.core.workflows.action_step import Claim, NotClaimed, ToolClient, ToolFailed
from daimon.core.workflows.runs import StepWork
from pydantic import JsonValue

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
        if claim is not None and not await claim():
            raise NotClaimed
        try:
            async with asyncio.timeout(timeout_s):
                return await handler(work)
        except TimeoutError:
            raise ToolFailed("The step ran out of time.", transient=True) from None


def daimon_action_handlers() -> dict[str, Handler]:
    """Every Daimon action this scheduler runs, by name. An action the registry lists and
    no handler runs fails its step before anything is sent."""
    return {}
