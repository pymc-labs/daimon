"""`daimon addons`: what this image declares, and each workspace's bindings of a family.

The made-up notes add-on is installed in the `dev` group, so `check` lists it. The binding
commands run on the worker's test schema through their functions; the command line is driven
where it stops before the database.
"""

import pytest
from daimon.adapters.cli.commands.addons import (
    SERVER_DECIDES,
    AddonCommandRefused,
    BindRequest,
    Workspace,
    bind,
    binding_lines,
    check,
    checked,
    unbind,
)
from daimon.adapters.cli.main import app
from daimon.core.extend import Loaded, Refusal, installed
from daimon.core.ids import TenantId
from daimon.core.stores.addon_bindings import BindingRefused, get_binding
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner


def test_check_lists_the_installed_family_and_exits_zero() -> None:
    result = CliRunner().invoke(app, ["addons", "check"])
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [
        "Declared add-on families:",
        "  notes (notes, provider notes): find_notes",
        SERVER_DECIDES,
    ]
    assert "accept" not in result.output


def test_check_prints_each_refusal_and_exits_non_zero(capsys: pytest.CaptureFixture[str]) -> None:
    refused = Refusal("daimon-addon-clash:clash", "another add-on claims find_notes")
    assert check(Loaded(installed().families, (refused,))) == 1
    assert capsys.readouterr().out.splitlines()[-2:] == [
        "Refused add-ons:",
        "  daimon-addon-clash:clash: another add-on claims find_notes",
    ]
    assert check(Loaded()) == 0
    assert capsys.readouterr().out == "No add-on families declared.\n"


@pytest.mark.parametrize(
    ("args", "said"),
    [
        (["bind", "nope", "discord", "100", "c"], "nope is not an installed add-on family"),
        (
            ["bind", "notes", "discord", "100", "c", "--set", "endpoint"],
            "--set takes a setting's name",
        ),
    ],
)
def test_bind_refuses_before_it_reaches_the_database(args: list[str], said: str) -> None:
    result = CliRunner().invoke(app, ["addons", *args])
    assert result.exit_code == 1
    assert said in result.output


async def test_bind_writes_a_binding_each_workspace_holds_on_its_own(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as session:
        first = TenantId((await make_tenant(session, workspace_id="100")).id)
        second = TenantId((await make_tenant(session, workspace_id="200")).id)
    for workspace, endpoint in (("100", "notes://demo"), ("200", "notes://demo-2")):
        request = BindRequest(
            "notes", "discord", workspace, "notes-demo", (f"endpoint={endpoint}", "delay_seconds=1")
        )
        await bind(db_session_factory, checked(request, installed()), set_by="ops")

    async with db_session_factory() as session:
        ours = await get_binding(session, first, "notes-demo")
        theirs = await get_binding(session, second, "notes-demo")
    stored = {"endpoint": "notes://demo", "delay_seconds": 1.0}
    assert ours is not None and dict(ours.settings) == stored, "the model's values, not the text"
    assert theirs is not None and dict(theirs.settings) == {**stored, "endpoint": "notes://demo-2"}
    ours_lines = await binding_lines(db_session_factory, Workspace("discord", "100"), installed())
    assert ours_lines == ["notes-demo: notes delay_seconds=1.0 endpoint=notes://demo"]

    assert await unbind(db_session_factory, Workspace("discord", "100"), "notes-demo") is True
    assert await binding_lines(db_session_factory, Workspace("discord", "100"), installed()) == [
        "No add-on bindings in this workspace."
    ]
    lines = await binding_lines(db_session_factory, Workspace("discord", "200"), Loaded())
    assert lines == ["notes-demo: notes (family not installed) settings delay_seconds, endpoint"], (
        "a family not installed cannot say what its settings are, so their values are not shown"
    )


async def test_bind_refuses_a_family_not_installed_and_settings_its_model_refuses(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as session:
        tenant = TenantId((await make_tenant(session, workspace_id="100")).id)
    with pytest.raises(AddonCommandRefused, match="notes is not an installed add-on family"):
        checked(BindRequest("notes", "discord", "100", "c"), Loaded())
    with pytest.raises(BindingRefused, match="notes has no setting colour"):
        request = BindRequest(
            "notes", "discord", "100", "c", ("endpoint=notes://demo", "colour=red")
        )
        checked(request, installed())
    with pytest.raises(AddonCommandRefused, match="no slack workspace 100 here"):
        request = BindRequest("notes", "slack", "100", "c", ("endpoint=notes://demo",))
        await bind(db_session_factory, checked(request, installed()), set_by="ops")
    async with db_session_factory() as session:
        assert await get_binding(session, tenant, "c") is None, "nothing refused is written"
