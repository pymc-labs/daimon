"""The add-on bindings migration: a down and up cycle whose table matches the models, and on
the table it makes, one binding per workspace and connection, deleted with its workspace."""

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Base
from daimon.core.ids import TenantId
from daimon.core.stores.addon_bindings import OperatorBinding, get_binding, set_binding
from daimon.core.stores.tenants import delete_tenant
from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, inspect, text
from sqlalchemy.ext.asyncio import AsyncSession

TABLE = "addon_bindings"


@pytest.mark.fresh_schema
async def test_bindings_on_the_migrated_table_are_per_workspace_and_go_with_it(
    db_session: AsyncSession,
) -> None:
    connection = await db_session.connection()
    module = load_migration("addon_bindings")

    def cycle(sync: Connection) -> None:
        here = sync.scalar(text("SELECT current_schema()"))
        with Operations.context(MigrationContext.configure(sync)):
            module.downgrade()
            assert TABLE not in inspect(sync).get_table_names(schema=here)
            module.upgrade()
        columns = [c["name"] for c in inspect(sync).get_columns(TABLE, schema=here)]
        assert columns == list(Base.metadata.tables[TABLE].columns.keys())
        differences = compare_metadata(MigrationContext.configure(sync), Base.metadata)
        assert not [d for d in differences if TABLE in str(d)], differences

    await connection.run_sync(cycle)

    first = TenantId((await make_tenant(db_session, workspace_id="100")).id)
    second = TenantId((await make_tenant(db_session, workspace_id="200")).id)
    ours = OperatorBinding(first, "notes-demo", "notes", {"endpoint": "notes://demo"})
    theirs = OperatorBinding(second, "notes-demo", "notes", {"endpoint": "notes://demo-2"})
    for binding in (ours, theirs):
        await set_binding(db_session, binding, set_by="ops")

    assert await get_binding(db_session, first, "notes-demo") == ours
    assert await get_binding(db_session, second, "notes-demo") == theirs, (
        "two workspaces that name one connection hold two rows with their own settings"
    )

    await delete_tenant(db_session, tenant_id=first)
    assert await get_binding(db_session, first, "notes-demo") is None
    assert await get_binding(db_session, second, "notes-demo") == theirs
