"""Every Teams watch report rechecks that its owner is still in the conversation."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Literal, cast
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.teams.app import TeamsApp
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.turn.errors import AdmissionDenied
from daimon.testing.factories import make_tenant
from daimon.testing.watch_fixtures import add_due_report, owner_acts, watch_as_seen
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

ROW = cast(Any, SimpleNamespace(requester_external_user_id="aad-1"))


async def _check(direct: object) -> AsyncMock:
    app = cast(Any, SimpleNamespace(_direct=direct, runtime=SimpleNamespace(sessionmaker=None)))
    pause = AsyncMock(return_value=AdmissionDenied(reason="invoker_not_allowed"))
    with patch("daimon.adapters.teams.app.pause_for_lost_access", pause):
        await TeamsApp._require_watch_owner(app, ROW, "conv")  # pyright: ignore[reportPrivateUsage]
    return pause


async def test_an_owner_still_in_the_roster_gets_the_report() -> None:
    pause = await _check(SimpleNamespace(member=AsyncMock(return_value="29:owner")))
    pause.assert_not_awaited()


async def test_an_owner_gone_from_the_roster_pauses_the_watch() -> None:
    with pytest.raises(AdmissionDenied):
        await _check(SimpleNamespace(member=AsyncMock(return_value=None)))


async def test_no_roster_reader_refuses_without_pausing() -> None:
    with pytest.raises(AdmissionDenied):
        await _check(None)


@pytest.mark.fresh_schema
@pytest.mark.parametrize(
    ("act", "seen"),
    [
        ("pauses", ("paused", "owner_paused", "Report changes.", 2)),
        ("edits", ("active", None, "Report deletions.", 2)),
    ],
)
async def test_the_watch_its_owner_changed_during_the_check_stays_as_they_left_it(
    db_session_factory: async_sessionmaker[AsyncSession],
    act: Literal["pauses", "edits"],
    seen: tuple[str, str | None, str, int],
) -> None:
    """The owner acts while the roster is read, and they are then not on it."""
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db, platform="teams")
        owner = await get_or_create_platform_principal(
            db, tenant_id=tenant.id, platform="teams", external_id="U1"
        )
        row = await add_due_report(
            db,
            tenant_id=tenant.id,
            owner_account_id=owner.account_id,
            owner_external_id="U1",
            platform="teams",
            parent_channel_id="C1",
            thread_id="42",
            agent_id="ag_target",
            agent_name="target-agent",
            delivery="new_thread",
        )

    async def member(_conversation: str, _user: str) -> None:
        async with db_session_factory.begin() as db:
            await owner_acts(db, row, act)

    app = cast(
        Any,
        SimpleNamespace(
            _direct=SimpleNamespace(member=member),
            runtime=SimpleNamespace(sessionmaker=db_session_factory),
        ),
    )
    with pytest.raises(AdmissionDenied) as refused:
        await TeamsApp._require_watch_owner(app, row, "C1")  # pyright: ignore[reportPrivateUsage]
    assert refused.value.reason == "invoker_not_allowed"
    async with db_session_factory() as db:
        assert await watch_as_seen(db, row) == seen
