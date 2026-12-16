"""Migration publish_request_cards: requests from before it get no cards and no outcome."""

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.testing.migrations import load_migration
from daimon.testing.workflows import NOW, make_world
from sqlalchemy import Connection
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.fresh_schema
async def test_a_request_from_before_the_migration_gets_no_card(db_session: AsyncSession) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    old = await publish_requests.open_request(
        db_session,
        tenant_id=world.tenant_id,
        workflow_id=world.workflow_id,
        revision=1,
        spec={"name": "T"},
        note="",
        grants=[],
        requested_by=world.owner,
    )
    module = load_migration("publish_request_cards")

    def cycle(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            module.downgrade()
            module.upgrade()

    await (await db_session.connection()).run_sync(cycle)
    claimed = await publish_requests.claim_uncarded(db_session, platform="discord")
    assert claimed == [], "a deploy sends no card for an old request"
    told = await publish_requests.claim_untold(db_session, platform="discord", now=NOW)
    assert told == [], "nor an outcome"
    row = await publish_requests.get_request(
        db_session, tenant_id=world.tenant_id, request_id=old.id
    )
    assert row is not None and row.cards == [], row
