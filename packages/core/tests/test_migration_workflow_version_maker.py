"""Migration workflow_version_maker: a version published before it runs as its publisher."""

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import WorkflowVersion
from daimon.testing.migrations import load_migration
from daimon.testing.workflows import make_world
from sqlalchemy import Connection, select
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.fresh_schema
async def test_an_old_version_runs_as_its_publisher(db_session: AsyncSession) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    await world.made_by(None)
    module = load_migration("workflow_version_maker")

    def cycle(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            module.downgrade()
            module.upgrade()

    await (await db_session.connection()).run_sync(cycle)
    maker = await db_session.scalar(select(WorkflowVersion.maker_account_id))
    assert maker == world.owner, maker
