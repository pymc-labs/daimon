"""The briefing before a message (`daimon.core.turn.mcp_context`) from connections: only those the
caller names, as every message would else go to each shared server that offers one.

A named connection that Daimon reaches with its own key, or with none, is asked like a server
in the agent's definition, when its context tool is a read with full access. The call goes
through `connections.calls`, so a pause, a tool's level and the call record hold for it. One that
people sign in to themselves is not asked: the message would go out in a person's name.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Collection
from dataclasses import dataclass, field

import structlog
from daimon.core.config import McpContextSettings
from daimon.core.connections import calls
from daimon.core.connections.agent_safety import inner_verdict
from daimon.core.connections.agent_use import AgentTurn, AgentUse, agent_use
from daimon.core.connections.model import Reach, Refused
from daimon.core.connections.review import level_of
from daimon.core.stores import connections as store
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn.mcp_context import (
    MAX_PROMPT_CHARS,
    REST_S,
    Expiring,
    context_block,
    context_text,
    context_tool,
    thread_session_id,
)

log = structlog.get_logger(__name__)


@dataclass
class NamedContext:
    """Asks for one process: `resting` keeps those that just failed from holding up turns, and
    `looks` the listings that outlast the turn that began them, for the next one."""

    deps: calls.CallDeps
    settings: McpContextSettings
    id_key: bytes
    resting: Expiring[uuid.UUID, bool] = field(default_factory=lambda: Expiring[uuid.UUID, bool]())
    looks: set[asyncio.Task[object]] = field(default_factory=set[asyncio.Task[object]])

    async def __call__(
        self,
        turn: AgentTurn,
        policy: ToolSafetyPolicy,
        *,
        connections: Collection[uuid.UUID | None],
        thread_scope: str,
        prompt: str,
    ) -> str:
        """The answers of `connections` in front of the message; empty where none has any."""
        place, tenants = turn.place, self.settings.tenants
        if not connections or (tenants and place.tenant_id not in tenants):
            return ""
        sessions = self.deps.upstream.sessions
        use = await agent_use(sessions, self.deps.settings, turn, now=self.deps.upstream.clock())
        if not isinstance(use, AgentUse):
            return ""
        asked = [
            reach
            for reach in use.usable
            if reach.connection.id in connections
            and reach.connection.sign_in in ("key", "none")
            and not self.resting.recall(reach.connection.id)
            and await self._offers(reach)
        ]
        caller = calls.ByAgent(turn, inner_verdict(sessions, policy, turn))
        texts = await asyncio.gather(
            *(
                self._ask(
                    caller,
                    reach,
                    prompt=prompt,
                    thread_id=thread_session_id(
                        reach.connection.url,
                        key=self.id_key,
                        tenant_id=place.tenant_id,
                        platform=place.platform,
                        thread_scope=thread_scope,
                    ),
                )
                for reach in asked
            )
        )
        return "".join(
            context_block(reach.handle, text)
            for reach, text in zip(asked, texts, strict=True)
            if text
        )

    async def _offers(self, reach: Reach) -> bool:
        """Whether the context tool is a read with full access, so nothing else is dialled."""
        conn = reach.connection
        async with self.deps.upstream.sessions() as session:
            rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        return any(
            row.name == self.settings.tool and level_of(row) == "full" and row.kind == "read"
            for row in rows
        )

    async def _ask(
        self, caller: calls.ByAgent, reach: Reach, *, prompt: str, thread_id: str
    ) -> str:
        tool, key = self.settings.tool, reach.handle
        look = asyncio.create_task(calls.readable(self.deps, caller, key, tool))
        self.looks.add(look)
        look.add_done_callback(self.looks.discard)
        try:
            async with asyncio.timeout(self.settings.timeout_s):
                listed = await asyncio.shield(look)
                if isinstance(listed, Refused):
                    return self._rest(reach, "refused") if listed.again else ""
                offered = context_tool([dict(listed)], tool)
                if offered is None or not offered.offered:
                    return ""
                done = await calls.call(
                    self.deps,
                    caller,
                    key,
                    tool,
                    {"prompt": prompt[:MAX_PROMPT_CHARS], "session": thread_id},
                    via="read",
                )
            if isinstance(done, Refused):
                return self._rest(reach, "refused") if done.again else ""
            return context_text(done)
        # Boundary, as in `mcp_context`: whatever a server does costs the turn its answer,
        # never its reply.
        except Exception as err:
            return self._rest(reach, type(err).__name__)

    def _rest(self, reach: Reach, error: str) -> str:
        self.resting.remember(reach.connection.id, True, for_s=REST_S)
        log.warning("mcp_context.failed", server=reach.handle, error=error)
        return ""


__all__ = ["NamedContext"]
