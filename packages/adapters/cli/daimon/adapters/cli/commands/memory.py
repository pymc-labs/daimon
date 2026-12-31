"""`daimon memory` — inspect stored agent memory or run an inventory-led purge.

`personal-report` scans every agent's SHARED store for entries that look
personal (`daimon.core.memory_personal_scan`) and prints, per agent, a count
and a few redacted examples without changing memory. The purge commands
inventory, delete and verify stored agent memory.
"""

from __future__ import annotations

import uuid
from typing import Annotated

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.flags import JSON_OPTION
from daimon.adapters.cli.output import emit_rows
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.config import load_settings
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.memory_personal_scan import scan_shared_memory
from daimon.core.memory_store import (
    AnthropicMemoryStore,
    MemoryStore,
    SelfHostedMemoryStore,
    keeps_daimon_memory,
    selfhosted_store,
)
from daimon.core.memory_view import get_memory_content, list_memory_paths
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_memory_store
from daimon.core.stores import selfhosted_memory
from daimon.core.stores.agent_memory_stores import get_memory_store_id, list_memory_stores
from daimon.core.stores.domain import Platform
from daimon.core.stores.selfhosted_memory import SHARED_SCOPE
from pydantic import BaseModel
from rich.console import Console

memory_app = typer.Typer(help="Inspect or remove stored agent memory")

_VALID_PLATFORMS = ("discord", "cli", "slack", "teams")


def _validate_platform(value: str) -> Platform:
    """Validate a raw CLI `--platform` value before it reaches `derive_tenant_uuid`.

    Mirrors `daimon.adapters.cli.commands.tenants._validate_platform` so an
    unrecognized platform (e.g. a typo) fails with a clear usage error instead
    of silently deriving a wrong tenant UUID.
    """
    if value in _VALID_PLATFORMS:
        return value  # type: ignore[return-value]
    raise typer.BadParameter(
        f"unsupported platform {value!r}; valid: {', '.join(_VALID_PLATFORMS)}"
    )


class _MemoryPathRow(BaseModel):
    """Report row for `memory list` output."""

    path: str


async def _resolve_store(
    rt: CliRuntime, *, platform: str, workspace: str, agent: str
) -> MemoryStore | None:
    tenant_id = derive_tenant_uuid(platform=_validate_platform(platform), workspace_id=workspace)
    ma_agent = await find_agent_by_daimon_tag(
        rt.anthropic, tenant_id=tenant_id, name=agent, records=rt.sessionmaker
    )
    if ma_agent is None:
        raise DaimonError(f"agent {agent!r} not found for {platform}/{workspace}")
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(ma_agent.id))
    if keeps_daimon_memory(str(ma_agent.id)):
        return await selfhosted_store(
            rt.sessionmaker, tenant_id=tenant_id, agent_id=agent_uuid, scope=SHARED_SCOPE
        )
    async with rt.sessionmaker() as session:
        store_id = await get_memory_store_id(session, tenant_id=tenant_id, agent_id=agent_uuid)
    if store_id is None:
        return None
    return AnthropicMemoryStore(rt.anthropic, store_id, resource_scope(tenant_id=str(tenant_id)))


async def memory_list_impl(
    *,
    rt: CliRuntime,
    console: Console,
    platform: str,
    workspace: str,
    agent: str,
    as_json: bool,
) -> None:
    store = await _resolve_store(rt, platform=platform, workspace=workspace, agent=agent)
    paths = [] if store is None else await list_memory_paths(store)
    if not paths:
        console.print("No memories yet.")
        return
    emit_rows(
        console,
        [_MemoryPathRow(path=path) for path in paths],
        columns=("path",),
        as_json=as_json,
    )


async def memory_show_impl(
    *,
    rt: CliRuntime,
    console: Console,
    path: str,
    platform: str,
    workspace: str,
    agent: str,
) -> None:
    store = await _resolve_store(rt, platform=platform, workspace=workspace, agent=agent)
    if store is None:
        raise DaimonError("agent has no memory store")
    content = await get_memory_content(store, path)
    if content is None:
        raise DaimonError(f"no memory at {path!r}")
    # untrusted agent-written text — never interpret as Rich markup
    console.print(content, markup=False, highlight=False)


@memory_app.command("list")
def memory_list_command(
    platform: str = typer.Option(..., help="Platform (discord|slack|teams)"),
    workspace: str = typer.Option(..., help="Workspace/guild external id"),
    agent: str = typer.Option(..., help="Agent name"),
    as_json: Annotated[bool, JSON_OPTION] = False,
) -> None:
    """List an agent's memory file paths."""
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await memory_list_impl(
                rt=rt,
                console=console,
                platform=platform,
                workspace=workspace,
                agent=agent,
                as_json=as_json,
            )

    run_cli(_with_defaults(), console=console)


@memory_app.command("show")
def memory_show_command(
    path: str = typer.Argument(..., help="Memory file path, e.g. /notes/a.md"),
    platform: str = typer.Option(..., help="Platform (discord|slack|teams)"),
    workspace: str = typer.Option(..., help="Workspace/guild external id"),
    agent: str = typer.Option(..., help="Agent name"),
) -> None:
    """Print one memory file's content."""
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await memory_show_impl(
                rt=rt,
                console=console,
                path=path,
                platform=platform,
                workspace=workspace,
                agent=agent,
            )

    run_cli(_with_defaults(), console=console)


class _PersonalReportRow(BaseModel):
    """Report row for `memory personal-report`: counts and redacted examples only."""

    tenant_id: str
    agent: str
    memories: int
    looks_personal: int
    examples: str


async def memory_personal_report_impl(
    *,
    rt: CliRuntime,
    console: Console,
    platform: str | None,
    workspace: str | None,
    max_examples: int,
    as_json: bool,
) -> None:
    """Scan shared stores for personal-looking entries. Reads only."""
    if (platform is None) != (workspace is None):
        raise typer.BadParameter("--platform and --workspace go together")
    tenant_id = (
        derive_tenant_uuid(platform=_validate_platform(platform), workspace_id=workspace)
        if platform is not None and workspace is not None
        else None
    )
    async with rt.sessionmaker() as session:
        bound = await list_memory_stores(session, tenant_id=tenant_id)
        own = await selfhosted_memory.list_shared_stores(session, tenant_id=tenant_id)
    found: list[tuple[uuid.UUID, str, MemoryStore]] = []
    if bound and not anthropic_configured(rt.anthropic):
        console.print(
            f"Skipped {len(bound)} shared memories kept with Anthropic: no Anthropic key."
        )
        bound = []
    for store_tenant, agent_id, store_id in bound:
        scope = resource_scope(tenant_id=str(store_tenant))
        named = await retrieve_memory_store(rt.anthropic, store_id, scope=scope)
        found.append(
            (
                store_tenant,
                named.name or str(agent_id),
                AnthropicMemoryStore(rt.anthropic, store_id, scope),
            )
        )
    for store_tenant, agent_id, store_id in own:
        found.append(
            (
                store_tenant,
                str(agent_id),
                SelfHostedMemoryStore(rt.sessionmaker, store_tenant, store_id),
            )
        )
    rows: list[_PersonalReportRow] = []
    for store_tenant, name, store in found:
        scan = await scan_shared_memory(store, max_examples=max_examples)
        rows.append(
            _PersonalReportRow(
                tenant_id=str(store_tenant),
                agent=name,
                memories=scan.memories,
                looks_personal=scan.flagged,
                examples=" | ".join(scan.examples),
            )
        )
    if not rows:
        console.print("No shared memory stores.")
        return
    emit_rows(
        console,
        rows,
        columns=("tenant_id", "agent", "memories", "looks_personal", "examples"),
        as_json=as_json,
    )


@memory_app.command("personal-report")
def memory_personal_report_command(
    platform: str | None = typer.Option(None, help="Only this platform (with --workspace)"),
    workspace: str | None = typer.Option(None, help="Only this workspace/guild external id"),
    max_examples: int = typer.Option(3, help="Redacted examples per agent"),
    as_json: Annotated[bool, JSON_OPTION] = False,
) -> None:
    """Count shared-memory entries that look personal, per agent (read-only, redacted)."""
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await memory_personal_report_impl(
                rt=rt,
                console=console,
                platform=platform,
                workspace=workspace,
                max_examples=max_examples,
                as_json=as_json,
            )

    run_cli(_with_defaults(), console=console)


from daimon.adapters.cli.commands.memory_purge import register as _register_purge  # noqa: E402

_register_purge(memory_app)
