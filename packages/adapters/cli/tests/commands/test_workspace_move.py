"""daimon deployment move-workspace rewrite: refuses unfinished copies and leftovers."""

from __future__ import annotations

from io import StringIO
from types import SimpleNamespace
from typing import cast

import pytest
from daimon.adapters.cli.commands import workspace_move
from daimon.core.stores.domain import WorkspaceMoveMapRow
from daimon.core.stores.workspace_move import list_map, upsert_map_entry
from daimon.core.workspace_move import WorkspaceMoveError
from daimon.testing.factories import make_tenant
from rich.console import Console
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

pytestmark = pytest.mark.no_cli_local_seed


async def test_rewrite_refuses_while_a_copy_is_unfinished(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sm = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sm.begin() as session:
        await upsert_map_entry(
            session,
            WorkspaceMoveMapRow(
                kind="agent",
                old_id="agent_01OLDaN19jjMqbk8DbNz9H",
                new_id="agent_01NEWaN19jjMqbk8DbNz9H",
                source_version=None,
            ),
        )
    rt = cast(workspace_move.CliRuntime, SimpleNamespace(sessionmaker=sm))
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=200)

    with pytest.raises(WorkspaceMoveError, match="unfinished"):
        await workspace_move._rewrite(rt, console, dry_run=True, undo=False)  # pyright: ignore[reportPrivateUsage]

    async with sm() as session:
        assert len(await list_map(session)) == 1, "the refusal changes nothing"


async def test_rewrite_rolls_back_when_the_rescan_finds_an_old_id(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    first, second, third = (f"agent_01{name}aN19jjMqbk8DbNz9H" for name in ("AAA", "BBB", "CCC"))
    sm = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session)
        # A chained map: the rewrite turns the first ID into the second, which
        # the map also names, so the rescan finds an old ID left behind.
        for old, new in ((first, second), (second, third)):
            await upsert_map_entry(
                session,
                WorkspaceMoveMapRow(kind="agent", old_id=old, new_id=new, source_version="1"),
            )
        await session.execute(
            text(
                "INSERT INTO workspace_members (tenant_id, platform_user_id, role_ids) "
                "VALUES (:t, 'u1', ARRAY[:agent])"
            ),
            {"t": tenant.id, "agent": first},
        )
    rt = cast(workspace_move.CliRuntime, SimpleNamespace(sessionmaker=sm))
    output = StringIO()
    console = Console(file=output, force_terminal=False, highlight=False, width=200)

    with pytest.raises(WorkspaceMoveError, match="remain after the rewrite"):
        await workspace_move._rewrite(rt, console, dry_run=False, undo=False)  # pyright: ignore[reportPrivateUsage]

    async with sm() as session:
        roles = (await session.execute(text("SELECT role_ids FROM workspace_members"))).scalar_one()
    assert roles == [first], "nothing is committed when an old ID is left"
    lines = output.getvalue().splitlines()
    assert any(
        line.startswith("rewrite workspace_members.role_ids: 1 rows read, 1 rewritten")
        for line in lines
    ), "each column's rewrite is reported as it finishes"
    assert any(
        line.startswith("rescan workspace_members.role_ids: 1 rows read, 1 still holding")
        for line in lines
    ), "the rescan reports the column that still holds an old ID"
