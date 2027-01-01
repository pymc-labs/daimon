"""Owner registrations for Teams apps that a test runs without `hold_owner_key`.

Only a process that counts as alive may claim or reclaim a Teams message. An app under test
registers like one when it first touches the store, and stays alive until the test ends it
with `end_process`. A registration that ended is never brought back.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Literal, cast

import pytest
from daimon.adapters.teams import admissions
from daimon.core.stores.message_workers import register_worker, stop_worker
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def start_process(
    session: AsyncSession, owner_key: int, mode: Literal["reader", "writer"] = "reader"
) -> None:
    """Register a Teams process once; an existing registration stays as it is."""
    await register_worker(session, owner_key=owner_key, platform="teams", mode=mode)


async def end_process(sessions: async_sessionmaker[AsyncSession], owner_key: int) -> None:
    """The process stops cleanly: from here others may take what it left."""
    async with sessions.begin() as session:
        await stop_worker(session, owner_key=owner_key)


@pytest.fixture(autouse=True)
def teams_apps_register(monkeypatch: pytest.MonkeyPatch) -> None:
    """Register each app before its first call into the store, then make the real call.

    So it hides an app that never registered, or whose registration was pruned. A test about
    a process's own registration defines a fixture of this name that does nothing.
    """

    def registering[**P, R](call: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
        async def registered(*args: P.args, **kwargs: P.kwargs) -> R:
            session, owner_key = args[0], kwargs["owner_key"]
            assert isinstance(session, AsyncSession) and isinstance(owner_key, int)
            mode = cast(Literal["reader", "writer"], kwargs.get("mode", "reader"))
            await start_process(session, owner_key, mode)
            return await call(*args, **kwargs)

        return registered

    for name in ("claim_teams_message", "reclaim_teams_messages", "record_settled_teams_message"):
        monkeypatch.setattr(admissions, name, registering(getattr(admissions, name)))
