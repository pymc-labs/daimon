"""The seam to personal sign-in: how a door connection is dialled, and which operator servers
a person's Spaces open.

`NotYetRoute` is the route while personal sign-in is not set up: a door connection is refused
in plain words, and Spaces narrow nothing (`None`), so an operator's opt-in (`direct_calls`)
alone decides which signed servers people may call.
"""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from datetime import datetime
from typing import Protocol

from daimon.core.config import SignedIdentityServer
from daimon.core.connections.model import Person
from daimon.core.mcp_tool_call import McpToolSession
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: What a door connection is refused with while personal sign-in is not set up.
NOT_SET_UP_TEXT = "This connection's sign-in is not set up yet. Ask whoever runs Daimon."


class NotSetUp(Exception):
    """`str(err)` is the plain refusal."""


class PersonalRoute(Protocol):
    @property
    def ready(self) -> bool:
        """Whether personal sign-in is set up. While it is not, a door connection is not
        offered to whoever adds one."""
        ...

    def door_session(
        self, server: SignedIdentityServer, person: Person, *, now: datetime
    ) -> AbstractAsyncContextManager[McpToolSession]:
        """An initialised session with a door server for this person, closed on exit."""
        ...

    async def spaces_servers(
        self, sessions: async_sessionmaker[AsyncSession], person: Person, *, now: datetime
    ) -> frozenset[str] | None:
        """The operator servers this person's Spaces open, or None when Spaces do not narrow."""
        ...


class NotYetRoute:
    @property
    def ready(self) -> bool:
        return False

    def door_session(
        self, server: SignedIdentityServer, person: Person, *, now: datetime
    ) -> AbstractAsyncContextManager[McpToolSession]:
        raise NotSetUp(NOT_SET_UP_TEXT)

    async def spaces_servers(
        self, sessions: async_sessionmaker[AsyncSession], person: Person, *, now: datetime
    ) -> frozenset[str] | None:
        return None
