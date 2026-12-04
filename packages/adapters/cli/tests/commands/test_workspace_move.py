"""daimon deployment move-workspace rewrite: refuses to cut over on unfinished copies."""

from __future__ import annotations

from io import StringIO
from types import SimpleNamespace
from typing import cast

import pytest
from daimon.adapters.cli.commands import workspace_move
from daimon.core.stores.domain import WorkspaceMoveMapRow
from daimon.core.stores.workspace_move import list_map, upsert_map_entry
from daimon.core.workspace_move import WorkspaceMoveError
from rich.console import Console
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
