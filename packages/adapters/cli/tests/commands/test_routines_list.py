"""Operator routine inventory."""

from __future__ import annotations

from io import StringIO
from pathlib import Path
from typing import Any

from daimon.testing.factories import make_routine, make_tenant
from rich.console import Console

from ..harness import build_cli_runtime


async def test_list_prints_no_text_unless_asked(db_session_factory: Any, tmp_path: Path) -> None:
    from daimon.adapters.cli.commands.routines import run_list

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        row = await make_routine(session, tenant=tenant, trigger_message="private prompt marker")
    output = StringIO()
    await run_list(
        rt=build_cli_runtime(db_session_factory),
        console=Console(file=output, width=300),
        tenant_id=tenant.id,
        agent_name=None,
        as_json=True,
        texts=None,
        provider=False,
        target=None,
    )
    assert "private prompt marker" not in output.getvalue()
    assert str(row.id) in output.getvalue()
    capture = tmp_path / "routine-texts.json"
    await run_list(
        rt=build_cli_runtime(db_session_factory),
        console=Console(file=StringIO()),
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
