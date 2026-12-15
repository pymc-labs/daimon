"""The scheduler's GitHub access refresh: registered from its own module, and while its switch
is Off everywhere a tick costs one read."""

from __future__ import annotations

from typing import cast

from daimon.adapters.scheduler import staged
from daimon.core import github_user_access
from daimon.core.config import Settings
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import make_tenant
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _refresh() -> staged.StagedLoop:
    [loop] = [x for x in staged.LOOPS if x.switch == "github_user_access"]
    return loop


def test_the_refresh_is_registered_from_its_own_module() -> None:
    assert _refresh().step is github_user_access.refresh_workspace


async def test_a_tick_while_the_refresh_is_off_everywhere_is_one_read(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    for value in ("off", "shadow"):
        tenant = (await make_tenant(db_session, workspace_id=f"refresh-{value}")).id
        await set_feature_value(
            db_session,
            tenant_id=tenant,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value=value,
            set_by=None,
            surface="cli",
        )
    await db_session.commit()
    statements: list[str] = []

    def count(conn: object, cursor: object, statement: str, *_: object) -> None:
        statements.append(statement)

    connection = (await db_session.connection()).sync_connection
    assert connection is not None
    event.listen(connection, "before_cursor_execute", count)
    try:
        await staged.run_staged_loop(_refresh(), db_session_factory, cast(Settings, object()))
    finally:
        event.remove(connection, "before_cursor_execute", count)
    assert len(statements) == 1, statements
