"""daimon company-data app-changes."""

from io import StringIO
from types import SimpleNamespace

import pytest
from daimon.adapters.cli.commands import company_data
from daimon.adapters.cli.main import app
from daimon.core.stores.company_data_changes import Switch, read_switch
from rich.console import Console
from sqlalchemy.ext.asyncio import async_sessionmaker
from typer.testing import CliRunner

pytestmark = pytest.mark.no_cli_local_seed


async def test_the_switch_starts_off_and_every_off_makes_a_new_number(db_nullpool_engine, db_clean):
    sm = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    console = Console(file=StringIO(), highlight=False)
    for state in (None, "on", "off", "on"):
        await company_data.app_changes(
            rt=SimpleNamespace(sessionmaker=sm), console=console, state=state
        )
    async with sm() as db:
        assert await read_switch(db) == Switch(True, 2)
    said = console.file.getvalue().splitlines()
    assert [line.split(": ")[1] for line in said] == ["off (0)", "on (1)", "off (2)", "on (2)"]


def test_the_command_is_registered_and_takes_only_on_or_off() -> None:
    result = CliRunner().invoke(app, ["company-data", "app-changes", "maybe"])
    assert result.exit_code == 2 and "say on or off" in result.output, result.output


def test_turning_on_refuses_until_apps_can_confirm() -> None:
    result = CliRunner().invoke(app, ["company-data", "app-changes", "on"])
    assert result.exit_code == 1
    assert result.output == "Apps can't confirm changes to company data yet.\n"
