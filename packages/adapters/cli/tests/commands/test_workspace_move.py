"""daimon deployment move-workspace: rewrite refuses unfinished copies and leftovers;
external-ids lists the agent UUIDs each signed-identity server must be told."""

from __future__ import annotations

import json
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest
import typer
from daimon.adapters.cli.commands import workspace_move
from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.domain import WorkspaceMoveMapRow
from daimon.core.stores.workspace_move import list_map, upsert_map_entry
from daimon.core.workspace_move import WorkspaceMoveError
from daimon.testing.factories import make_tenant
from rich.console import Console
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

pytestmark = pytest.mark.no_cli_local_seed

OLD_AGENT = "agent_01OLDaN19jjMqbk8DbNz9H"
NEW_AGENT = "agent_01NEWaN19jjMqbk8DbNz9H"
EXAMPLE_SERVER = SignedIdentityServer(
    name="example",
    url="https://example.com/mcp",
    issuer="daimon",
    audience="example",
    workspaces=frozenset({"discord:1"}),
)


def _runtime(engine: AsyncEngine, servers: list[SignedIdentityServer]) -> workspace_move.CliRuntime:
    sm = async_sessionmaker(engine, expire_on_commit=False)
    settings = SimpleNamespace(mcp_identity=McpIdentitySettings(servers=servers))
    return cast(workspace_move.CliRuntime, SimpleNamespace(sessionmaker=sm, settings=settings))


async def _moved_agent_in_two_workspaces(rt: workspace_move.CliRuntime) -> dict[str, str]:
    """One copied agent in a served workspace and an unserved one; the served one's UUIDs."""
    async with rt.sessionmaker.begin() as session:
        served = await make_tenant(session, workspace_id="1")
        await make_tenant(session, workspace_id="2")
        await upsert_map_entry(
            session,
            WorkspaceMoveMapRow(
                kind="agent", old_id=OLD_AGENT, new_id=NEW_AGENT, source_version="1"
            ),
        )
    return {
        "workspace": "discord:1",
        "old": str(derive_agent_uuid(tenant_id=served.id, ma_agent_id=OLD_AGENT)),
        "new": str(derive_agent_uuid(tenant_id=served.id, ma_agent_id=NEW_AGENT)),
    }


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


async def test_external_ids_prints_json_or_writes_it_swapped_for_undo(
    db_nullpool_engine: AsyncEngine, db_clean: None, tmp_path: Path
) -> None:
    rt = _runtime(db_nullpool_engine, [EXAMPLE_SERVER])
    change = await _moved_agent_in_two_workspaces(rt)
    output = StringIO()
    console = Console(file=output, force_terminal=False, highlight=False, width=80)

    await workspace_move._external_ids(rt, console, output=None, undo=False)  # pyright: ignore[reportPrivateUsage]

    assert json.loads(output.getvalue()) == {"example": [change]}, (
        "stdout holds only the served workspace's change, keyed by server"
    )

    path = tmp_path / "ids.json"
    await workspace_move._external_ids(rt, console, output=path, undo=True)  # pyright: ignore[reportPrivateUsage]

    swapped = {**change, "old": change["new"], "new": change["old"]}
    assert json.loads(path.read_text()) == {"example": [swapped]}, (
        "--output writes the file, and --undo swaps old and new"
    )
    async with rt.sessionmaker() as session:
        assert len(await list_map(session)) == 1, "external-ids changes nothing"


async def test_external_ids_says_so_when_no_server_is_configured(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    rt = _runtime(db_nullpool_engine, [])
    await _moved_agent_in_two_workspaces(rt)
    output = StringIO()
    console = Console(file=output, force_terminal=False, highlight=False, width=200)

    await workspace_move._external_ids(rt, console, output=None, undo=False)  # pyright: ignore[reportPrivateUsage]

    assert output.getvalue() == (
        "No signed-identity server is configured; nothing to re-point.\n"
    ), "one plain line, no JSON"


async def test_rewrite_and_check_remind_to_re_point_servers_without_failing(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    rt = _runtime(db_nullpool_engine, [EXAMPLE_SERVER])
    await _moved_agent_in_two_workspaces(rt)
    reminder = "Signed-identity server example knows agents by the old IDs."
    check_reminder = "Signed-identity server example keeps its own record of agent IDs"

    async with rt.sessionmaker.begin() as session:
        await session.execute(
            text(
                "INSERT INTO workspace_members (tenant_id, platform_user_id, role_ids) "
                "SELECT id, 'u1', ARRAY[:agent] FROM tenants LIMIT 1"
            ),
            {"agent": OLD_AGENT},
        )

    unmoved = StringIO()
    with pytest.raises(typer.Exit) as failed:
        await workspace_move._check(rt, Console(file=unmoved, width=400))  # pyright: ignore[reportPrivateUsage]
    assert failed.value.exit_code == 1, "a stored old ID still fails the check"
    assert check_reminder in unmoved.getvalue(), "the failing check names the servers too"
    assert "old IDs. Re-point" not in unmoved.getvalue(), (
        "a check cannot tell which IDs the servers hold, so it never calls them stale"
    )

    dry_run = StringIO()
    await workspace_move._rewrite(  # pyright: ignore[reportPrivateUsage]
        rt, Console(file=dry_run, width=400), dry_run=True, undo=False
    )
    assert reminder not in dry_run.getvalue(), "a dry run commits nothing, so no reminder"

    committed = StringIO()
    await workspace_move._rewrite(  # pyright: ignore[reportPrivateUsage]
        rt, Console(file=committed, width=400), dry_run=False, undo=False
    )
    assert reminder in committed.getvalue(), "a committed rewrite names the servers to re-point"

    checked = StringIO()
    await workspace_move._check(rt, Console(file=checked, width=400))  # pyright: ignore[reportPrivateUsage]
    assert "No mapped old ID is stored." in checked.getvalue(), "the check passes as before"
    assert check_reminder in checked.getvalue(), (
        "the passing check names the servers too, and still exits cleanly"
    )


async def test_the_reminder_names_the_agents_entries_that_hold_a_moved_id(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    served = SignedIdentityServer(
        name="example",
        url="https://example.com/mcp",
        issuer="daimon",
        audience="example",
        workspaces=frozenset({"discord:1"}),
    )
    rt = _runtime(db_nullpool_engine, [served])
    moved = await _moved_agent_in_two_workspaces(rt)
    served = served.model_copy(update={"agents": ("by-name", moved["old"].upper())})
    rt = _runtime(db_nullpool_engine, [served])

    rewrite = StringIO()
    await workspace_move._rewrite(  # pyright: ignore[reportPrivateUsage]
        rt, Console(file=rewrite, width=400), dry_run=False, undo=False
    )
    check = StringIO()
    await workspace_move._check(rt, Console(file=check, width=400))  # pyright: ignore[reportPrivateUsage]
    undone = _runtime(db_nullpool_engine, [served.model_copy(update={"agents": (moved["new"],)})])
    corrected = StringIO()
    await workspace_move._check(undone, Console(file=corrected, width=400))  # pyright: ignore[reportPrivateUsage]
    undo = StringIO()
    await workspace_move._rewrite(  # pyright: ignore[reportPrivateUsage]
        undone, Console(file=undo, width=400), dry_run=False, undo=True
    )

    line = f"Server example lists an agent by id in its agents: replace {moved['old']} with {moved['new']}."
    assert line in rewrite.getvalue(), "after a rewrite the old id becomes the new one"
    assert "by-name" not in rewrite.getvalue(), "a name entry survives a move"
    wanted = f"After `rewrite` the list must hold {moved['new']}; after `rewrite --undo`, {moved['old']}."
    assert f"in its agents: {moved['old'].lower()}. {wanted}" in check.getvalue()
    assert f"in its agents: {moved['new']}. {wanted}" in corrected.getvalue()
    assert "replace" not in check.getvalue() + corrected.getvalue(), "a check never says to undo"
    assert f"replace {moved['new']} with {moved['old']}" in undo.getvalue(), "undo swaps them"
