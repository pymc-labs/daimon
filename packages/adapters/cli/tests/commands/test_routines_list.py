"""Operator routine inventory."""

from __future__ import annotations

import json
from io import StringIO
from pathlib import Path
from typing import Any

import pytest
from daimon.adapters.cli import main as main_mod
from daimon.core.errors import UserFacingError
from daimon.core.stores.routines import create_routine
from daimon.testing.factories import make_routine, make_tenant
from rich.console import Console
from typer.testing import CliRunner

from ..harness import build_cli_runtime


def test_list_errors_do_not_write_to_stdout() -> None:
    result = CliRunner().invoke(
        main_mod.app,
        [
            "routines",
            "list",
            "--tenant",
            "00000000-0000-0000-0000-000000000001",
            "--json",
            "--to",
            "invalid",
        ],
        env={"DAIMON_DATABASE__URL": "postgresql+asyncpg://unused:unused@localhost/unused"},
    )
    assert result.exit_code == 1
    assert result.stdout == ""
    assert "Use --to with --provider" in result.stderr


async def test_list_prints_no_text_unless_asked(db_session_factory: Any, tmp_path: Path) -> None:
    from daimon.adapters.cli.commands.routines import run_list

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        row = await create_routine(
            session,
            tenant_id=tenant.id,
            created_by_user_id=None,
            agent_id="agent-1",
            agent_name="Agent One",
            cron_expr="0 * * * *",
            timezone_="UTC",
            name="A very long :warning: routine name that extends beyond the narrow console width",
            trigger_message="private prompt marker",
            destination_kind="channel",
            destination_id="1234567890",
        )
    output = StringIO()
    await run_list(
        rt=build_cli_runtime(db_session_factory),
        console=Console(file=output, width=40),
        tenant_id=tenant.id,
        agent_name=None,
        as_json=True,
        texts=None,
        provider=False,
        target=None,
    )
    assert "private prompt marker" not in output.getvalue()
    listed = json.loads(output.getvalue())
    assert listed[0]["id"] == str(row.id)
    assert listed[0]["name"] == row.name
    assert listed[0]["destination_id"] == "1234567890" == row.destination_id
    capture = tmp_path / "routine-texts.json"
    with_texts = StringIO()
    await run_list(
        rt=build_cli_runtime(db_session_factory),
        console=Console(file=with_texts, width=40),
        tenant_id=tenant.id,
        agent_name=None,
        as_json=True,
        texts=capture,
        provider=True,
        target="gemini",
    )
    assert capture.stat().st_mode & 0o777 == 0o600
    contents = capture.read_text()
    assert "private prompt marker" in contents
    assert '"provider": "anthropic"' in contents
    assert '"proposed_provider": "gemini"' in contents
    assert "private prompt marker" not in with_texts.getvalue()
    assert json.loads(with_texts.getvalue())[0]["name"] == row.name

    with pytest.raises(UserFacingError, match="Cannot write --texts file"):
        await run_list(
            rt=build_cli_runtime(db_session_factory),
            console=Console(file=StringIO()),
            tenant_id=tenant.id,
            agent_name=None,
            as_json=True,
            texts=capture,
            provider=False,
            target=None,
        )
    assert capture.read_text() == contents


async def test_list_plain_text_filters_tenant_and_agent(
    db_session_factory: Any, tmp_path: Path
) -> None:
    from daimon.adapters.cli.commands.routines import run_list

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        other_tenant = await make_tenant(session)
        wanted = await make_routine(
            session, tenant=tenant, agent_name="Wanted :warning:", trigger_message="secret prompt"
        )
        unwanted = await make_routine(session, tenant=tenant, agent_name="Other")
        outside = await make_routine(session, tenant=other_tenant, agent_name="Wanted :warning:")
    output = StringIO()
    capture = tmp_path / "routine-texts.json"
    await run_list(
        rt=build_cli_runtime(db_session_factory),
        console=Console(file=output, width=40),
        tenant_id=tenant.id,
        agent_name="Wanted :warning:",
        as_json=False,
        texts=capture,
        provider=False,
        target=None,
    )
    printed = output.getvalue()
    assert str(wanted.id) in printed
    assert str(unwanted.id) not in printed
    assert str(outside.id) not in printed
    assert "Wanted :warning:" in printed
    assert "secret prompt" not in printed
    assert "secret prompt" in capture.read_text()


async def test_list_refuses_symlink_and_invalid_target(
    db_session_factory: Any, tmp_path: Path
) -> None:
    from daimon.adapters.cli.commands.routines import run_list

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        await make_routine(session, tenant=tenant)
    destination = tmp_path / "destination"
    destination.write_text("keep this")
    symlink = tmp_path / "link"
    symlink.symlink_to(destination)
    for texts in (symlink, tmp_path / "missing" / "file"):
        with pytest.raises(UserFacingError, match="Cannot write --texts file"):
            await run_list(
                rt=build_cli_runtime(db_session_factory),
                console=Console(file=StringIO()),
                tenant_id=tenant.id,
                agent_name=None,
                as_json=True,
                texts=texts,
                provider=False,
                target=None,
            )
    assert destination.read_text() == "keep this"
    with pytest.raises(UserFacingError, match="Use --to with --provider"):
        await run_list(
            rt=build_cli_runtime(db_session_factory),
            console=Console(file=StringIO()),
            tenant_id=tenant.id,
            agent_name=None,
            as_json=True,
            texts=None,
            provider=False,
            target="gemini",
        )
