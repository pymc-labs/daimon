"""Operator commands for sessions and conversations.

`create` composes adapter preconditions, name resolution, and
`daimon.core.sessions.create_session` (ephemeral MA session); an agent that is
not on Claude gets a conversation instead (`agent_chat`). `get` is a thin proxy
through the session port under CLI operator authority.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from typing import Annotated

import typer
from daimon.adapters.cli import agent_chat
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.flags import JSON_OPTION
from daimon.adapters.cli.logging import configure_admin_logging
from daimon.adapters.cli.output import emit_rows
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.adapters.cli.sessions_bootstrap import (
    check_preconditions,
    configured_names,
    resolve_agent_and_environment,
)
from daimon.adapters.cli.tenant import discover_tenant
from daimon.core.agent_chat_turns import conversation_of
from daimon.core.agent_mcp_credentials import sync_session_vault
from daimon.core.config import get_repo_memory_settings, load_settings
from daimon.core.connections.move import before_turn
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.features.toolset import place_session
from daimon.core.github_credentials import build_multifernet
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.memory_continuity_report import count_memory_conversations
from daimon.core.mux_backend import platform_scope
from daimon.core.session_ports_compat import retrieve_session_record
from daimon.core.sessions import create_session
from daimon.core.stores.github_issued_tokens import count_live_mcp_app_sessions
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.core.stores.thread_sessions import mark_workspace_fresh_start
from daimon.core.stores.workflow_runs import archive_retryable_lanes, count_resumable_lanes
from mux.profiles import MANAGED_AGENTS
from rich.console import Console

sessions_app = typer.Typer(help="Create, inspect or start sessions fresh.")
_GET_COLUMNS = ("id", "status", "environment_id", "title", "created_at", "updated_at")


@sessions_app.command("create")
def sessions_create_command(
    agent: Annotated[str | None, typer.Option("--agent", help="Agent name")] = None,
    environment: Annotated[
        str | None, typer.Option("--environment", help="Environment name")
    ] = None,
    as_json: Annotated[bool, typer.Option("--json", help="Emit JSON (default: bare id)")] = False,
) -> None:
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await sessions_create(
                rt=rt,
                console=console,
                agent_flag=agent,
                environment_flag=environment,
                as_json=as_json,
            )

    run_cli(_with_defaults(), console=console)


async def sessions_create(
    *,
    rt: CliRuntime,
    console: Console,
    agent_flag: str | None,
    environment_flag: str | None,
    as_json: bool,
) -> None:
    configure_admin_logging()
    async with rt.sessionmaker() as db:
        tenant_id = await discover_tenant(db)
        await db.commit()
    await check_preconditions(rt.sessionmaker, tenant_id=tenant_id, default=rt.deployment_default)
    async with rt.sessionmaker() as db:
        principal = await get_or_create_cli_principal(
            db, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
        await db.commit()
    agent_name, configured_env = await configured_names(
        rt.sessionmaker,
        tenant_id=tenant_id,
        account_id=principal.account_id,
        agent_flag=agent_flag,
        default=rt.deployment_default,
    )
    provider = await agent_chat.other_provider(rt, tenant_id=tenant_id, agent_name=agent_name)
    if provider is not None:
        handle = await agent_chat.create_conversation(
            rt,
            tenant_id=tenant_id,
            account_id=principal.account_id,
            agent_name=agent_name,
            provider=provider,
            environment_flag=environment_flag,
            configured_environment=configured_env,
        )
        if as_json:
            env = environment_flag or configured_env
            print(json.dumps({"session_id": handle, "agent": agent_name, "environment": env}))
        else:
            print(handle)
        return
    agent_row, env_row = await resolve_agent_and_environment(
        rt.sessionmaker,
        rt.anthropic,
        tenant_id=tenant_id,
        account_id=principal.account_id,
        agent_flag=agent_flag,
        environment_flag=environment_flag,
        defaults_root=rt.settings.defaults_root,
        default=rt.deployment_default,
        cache=rt.resolver_cache,
        settings=rt.settings,
    )
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent_row.id))
    keys = tuple(key.get_secret_value() for key in rt.settings.crypto.keys)
    agent_row = await before_turn(
        agent_row,
        tenant_id=tenant_id,
        settings=rt.settings,
        sessions=rt.sessionmaker,
        client=rt.anthropic,
        fernet=build_multifernet(keys) if keys else None,
        cache=rt.resolver_cache,
    )
    toolset, identity = await place_session(
        rt.sessionmaker,
        rt.settings,
        FeaturePlace(tenant_id, "cli", agent_id=agent_row.id, backend=MANAGED_AGENTS.provider),
        agent_row,
    )
    # `create_session` gets no workspace here, so it would leave the person's vault as it is.
    keys = tuple(key.get_secret_value() for key in rt.settings.crypto.keys)
    await sync_session_vault(
        rt.anthropic,
        mcp=rt.settings.mcp,
        sessionmaker=rt.sessionmaker,
        fernet=build_multifernet(keys) if keys else None,
        tenant_id=tenant_id,
        agent_id=agent_uuid,
        account_id=principal.account_id,
        server_urls=[server.url for server in agent_row.mcp_servers],
    )
    ma_session = await create_session(
        rt.anthropic,
        account_id=principal.account_id,
        agent=agent_row,
        environment=env_row,
        toolset=toolset,
        identity=identity,
        mcp_settings=rt.settings.mcp,
        agent_uuid=agent_uuid,
        session_factory=rt.sessionmaker,
        github_fallback_pat=None,
        github_app_id=rt.settings.github_app.app_id,
        github_app_private_key=(
            rt.settings.github_app.private_key.get_secret_value()
            if rt.settings.github_app.private_key is not None
            else None
        ),
        agent_github_app=getattr(rt.settings, "github_app", None),
        requester_is_headless=True,
        tool_safety=rt.settings.tool_safety,
        legacy_memory_servers=toolset.legacy_memory_servers(
            get_repo_memory_settings(rt.settings).legacy_servers
        ),
    )

    if as_json:
        print(
            json.dumps(
                {
                    "session_id": ma_session.id,
                    "agent": agent_row.name,
                    "environment": env_row.name,
                }
            )
        )
    else:
        print(ma_session.id)


@sessions_app.command("get")
def sessions_get_command(
    session_id: Annotated[str, typer.Argument(help="Session id (sesn_... or chat_...)")],
    as_json: Annotated[bool, JSON_OPTION] = False,
) -> None:
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await sessions_get(rt=rt, console=console, session_id=session_id, as_json=as_json)

    run_cli(_with_defaults(), console=console)


async def sessions_get(*, rt: CliRuntime, console: Console, session_id: str, as_json: bool) -> None:
    configure_admin_logging()
    if (conversation_id := conversation_of(session_id)) is not None:
        chat = await agent_chat.get_conversation(rt, conversation_id)
        emit_rows(console, [chat], columns=_GET_COLUMNS, as_json=as_json)
        return
    session = await retrieve_session_record(
        rt.anthropic,
        session_id,
        scope=platform_scope("CLI operator raw session inspection"),
    )
    emit_rows(
        console,
        [session],
        columns=_GET_COLUMNS,
        as_json=as_json,
    )


@sessions_app.command("memory-counts")
def sessions_memory_counts_command(
    tenant: Annotated[uuid.UUID, typer.Option("--tenant", help="Workspace UUID.")],
    as_json: Annotated[bool, JSON_OPTION] = False,
) -> None:
    """Count live conversations that still name a memory store or cannot be read."""
    console = Console(highlight=False)

    async def run() -> None:
        async with build_runtime(load_settings()) as rt:
            await sessions_memory_counts(rt=rt, console=console, tenant=tenant, as_json=as_json)

    run_cli(run(), console=console)


async def sessions_memory_counts(
    *, rt: CliRuntime, console: Console, tenant: uuid.UUID, as_json: bool
) -> None:
    async with rt.sessionmaker() as db:
        tenant_id = await discover_tenant(db, override=tenant)
    counts = await count_memory_conversations(rt.anthropic, rt.sessionmaker, tenant_id=tenant_id)
    emit_rows(
        console,
        [counts],
        columns=("workspace", "idle", "turn_running", "turn_paused", "waiting_workflow_run"),
        as_json=as_json,
    )


@sessions_app.command("start-fresh")
def sessions_start_fresh_command(
    tenant: Annotated[uuid.UUID, typer.Option("--tenant", help="Workspace UUID.")],
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Count without marking.")] = False,
) -> None:
    """Mark live sessions to start fresh on their next message. Run with services stopped."""
    console = Console(highlight=False)

    async def run() -> None:
        async with build_runtime(load_settings()) as rt:
            await sessions_start_fresh(rt=rt, console=console, tenant=tenant, dry_run=dry_run)

    run_cli(run(), console=console)


async def sessions_start_fresh(
    *, rt: CliRuntime, console: Console, tenant: uuid.UUID, dry_run: bool
) -> None:
    async with rt.sessionmaker.begin() as db:
        tenant_id = await discover_tenant(db, override=tenant)
        now = datetime.now(UTC)
        agent_chats = await count_live_mcp_app_sessions(db, tenant_id=tenant_id, now=now)
        lanes = await count_resumable_lanes(db, tenant_id=tenant_id)
        archived = await archive_retryable_lanes(db, tenant_id=tenant_id, dry_run=dry_run)
        count = await mark_workspace_fresh_start(db, tenant_id=tenant_id, at=now, dry_run=dry_run)
    label = "Live sessions to mark" if dry_run else "Live sessions marked"
    console.print(f"{label}: {count}")
    console.print(f"Open Claude agent chats with GitHub App vaults: {agent_chats}")
    console.print(f"Resumable workflow lanes with sessions: {lanes}")
    archive_label = "Workflow lanes to archive" if dry_run else "Workflow lanes archived"
    console.print(f"{archive_label}: {archived}")
