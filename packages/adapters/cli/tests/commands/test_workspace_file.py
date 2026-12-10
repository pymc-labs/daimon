"""`daimon workspace-file plan | apply | export`: what each command prints.

The rules are `daimon.core.workspace_file`'s and its tests prove them on a migrated database;
these check the commands' words, their exit codes and the one line each prints while Server
history is off for the workspace.
"""

from __future__ import annotations

from datetime import UTC, datetime
from io import StringIO
from typing import cast

import click
import pytest
import typer
import yaml
from daimon.adapters.cli import main as main_mod
from daimon.adapters.cli.commands.workspace_file import file_apply, file_export, file_plan
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.config import Settings
from daimon.core.ids import PlatformKey
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.stores.workspace_members import replace_members
from daimon.core.workspace_file import tenant_of
from daimon.testing.factories import make_platform_principal, make_tenant
from daimon.testing.settings_mock import bare_settings
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import build_cli_runtime

pytestmark = pytest.mark.no_cli_local_seed

GUILD = "555"
FILE = f"workspace: discord:{GUILD}\ngroups:\n  finance:\n    people: [bob]\n"
WORKSPACE = PlatformKey("discord", GUILD)
OFF = f"Server history and Add-on tools are off for discord:{GUILD}: nothing reads this file yet."


def _console() -> Console:
    return Console(file=StringIO(), force_terminal=False, highlight=False, width=80)


def _out(console: Console) -> str:
    return cast(StringIO, console.file).getvalue()


def _demo_on(key: str = "server_history") -> Settings:
    settings = bare_settings()
    return settings.model_copy(
        update={
            "features": {key: "on"},
            "data_store": settings.data_store.model_copy(update={"url": "postgresql://x"}),
        }
    )


async def _workspace(
    db_session: AsyncSession, sm: async_sessionmaker[AsyncSession], settings: Settings
) -> CliRuntime:
    tenant = await make_tenant(db_session, platform="discord", workspace_id=GUILD)
    await make_platform_principal(db_session, platform="discord", external_id="42", tenant=tenant)
    await upsert_user_names(
        db_session, tenant_id=tenant.id, platform="discord", names={"42": KnownName(handle="bob")}
    )
    await db_session.commit()
    return build_cli_runtime(sm, settings=settings)


async def test_each_command_says_demo_chat_is_off_and_works_anyway(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    rt = await _workspace(db_session, db_session_factory, bare_settings())

    planned = _console()
    await file_plan(rt=rt, console=planned, text=FILE)
    lines = _out(planned).splitlines()
    assert lines[0] == OFF
    assert lines[1:3] == ["bob is discord:42", "bob gains finance"]
    digest = lines[3].removeprefix("digest ")
    assert lines[4] == f"The plan gives access: apply it with --confirm {digest}."

    async with db_session_factory() as session, session.begin():
        tenant_id = await tenant_of(session, WORKSPACE)
        assert tenant_id is not None
        await replace_members(
            session,
            tenant_id=tenant_id,
            members={},
            workspace_name="Harbor Studio",
            now=datetime.now(UTC),
        )
    named = f"Applying the file to Harbor Studio (discord:{GUILD})."
    unconfirmed = _console()
    with pytest.raises(typer.Exit) as exit_:
        await file_apply(rt=rt, console=unconfirmed, text=FILE, path="org.yaml", confirm=None)
    assert exit_.value.exit_code == 1
    said = _out(unconfirmed)
    assert said.splitlines()[:2] == [OFF, named], "the workspace is named before anything"
    assert "bob gains finance" in said, "the refused apply shows the plan it would make"
    assert f"daimon workspace-file apply org.yaml --confirm {digest}" in said.replace("\n", "")

    applied = _console()
    plan = await file_apply(rt=rt, console=applied, text=FILE, path="org.yaml", confirm=digest)
    assert _out(applied).splitlines()[:2] == [OFF, named]
    assert f"Applied revision 1 of discord:{GUILD}." in _out(applied)
    assert plan.revision == 1

    exported, notes = _console(), _console()
    await file_export(rt=rt, console=exported, notes=notes, workspace=WORKSPACE)
    assert _out(notes).strip() == OFF, "the note goes beside the file, not into it"
    assert yaml.safe_load(_out(exported))["groups"] == {"finance": {"people": ["discord:42"]}}


@pytest.mark.parametrize("reader", ["server_history", "addon_tools"])
async def test_with_demo_chat_on_no_command_prints_the_line(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], reader: str
) -> None:
    """Either reader of the file, Server history or Add-on tools, on alone keeps the line out."""
    rt = await _workspace(db_session, db_session_factory, _demo_on(reader))
    planned = _console()
    await file_plan(rt=rt, console=planned, text=FILE)
    assert "nothing reads this file" not in _out(planned)
    assert _out(planned).startswith("bob is discord:42")
    applied = _console()
    with pytest.raises(typer.Exit):
        await file_apply(rt=rt, console=applied, text=FILE, path="org.yaml", confirm=None)
    assert _out(applied).splitlines()[0] == f"Applying the file to discord:{GUILD}.", (
        "a workspace whose name Daimon has not seen is named by its id"
    )


async def test_a_refused_file_prints_each_sentence_and_changes_nothing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    rt = await _workspace(db_session, db_session_factory, bare_settings())
    console = _console()
    with pytest.raises(typer.Exit):
        await file_plan(rt=rt, console=console, text=FILE + "sealed_rooms: {}\ndomains: []\n")
    said = _out(console)
    assert "sealed_rooms: Set a room's readers with `daimon channels rule set`." in said
    assert "domains is not supported yet." in said
    assert said.rstrip().endswith("Nothing was planned.")


def test_the_commands_hang_off_workspace_file() -> None:
    root = typer.main.get_command(main_mod.app)
    assert isinstance(root, click.Group)
    group = root.commands["workspace-file"]
    assert isinstance(group, click.Group)
    assert set(group.commands) == {"plan", "apply", "export"}
