"""Routines admin CLI commands.

Operators create owner-DM and channel or thread routines; interactive edits use chat tools
and the adapters' `/routines` command. `sandbox-tools` is the operator's
switch for a routine's built-in sandbox tools, one routine or a confirmed list
of them, or `--agent` for every routine run of an agent (kept through agent edits),
with a dry run. `reword` is the operator's replacement of a routine's prompt that keeps
its owner, destination and opt-in. `check-roles` lists routines whose owner would be
refused or paused at the next run for the agent's roles.
"""

from __future__ import annotations

import asyncio
import difflib
import json
import os
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Annotated, Literal, cast

import httpx
import typer
from anthropic import APIStatusError
from daimon.adapters.cli.commands.workflows import operator_env
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.flags import JSON_OPTION
from daimon.adapters.cli.output import render_json
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.access_policy import agent_invoker_roles
from daimon.core.authz import Action, Place, Subject, Surface, authorize, build_agent_ref
from daimon.core.bot_access import bot_access_wait_on
from daimon.core.channel_changes import ChannelChangeRefused
from daimon.core.config import env_admits, load_settings
from daimon.core.cron import validated_next_slot
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.discord_destination import DiscordRestDestinationResolver
from daimon.core.discord_membership import DiscordRestMembershipResolver, verify_discord_source
from daimon.core.errors import StoreError, UserFacingError
from daimon.core.features.registry import DEFAULT
from daimon.core.features.service import FeatureActor
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.membership import MembershipResolver
from daimon.core.membership_subject import resolve_subject
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.routine_delivery import lapsed_role
from daimon.core.routine_move import (
    RoutineFreshnessSettings,
    RoutineSeedEntry,
    routine_rollback_document,
    seed_scheduler_action,
)
from daimon.core.routine_provider import routine_fire_provider
from daimon.core.routine_sandbox import (
    AgentSandboxPin,
    SandboxPin,
    change_sandbox,
    current_agent_pin,
    current_pin,
    opted_in_by,
    own_opt_in,
    routine_place,
)
from daimon.core.routine_service import (
    DestinationResolver,
    Happened,
    NewRoutine,
    RoutineCaller,
    RoutineEnv,
    RoutineRefused,
)
from daimon.core.routine_service import create_routine as create_routine_checked
from daimon.core.routines import LEGACY_USE_WORKFLOWS
from daimon.core.stores import agent_backends
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.direct_messages import dm_enabled
from daimon.core.stores.domain import (
    SANDBOX_KEY,
    AgentBackendRevision,
    AnySandboxPin,
    RoutineRow,
    stored_pin,
)
from daimon.core.stores.feature_values import list_feature_values
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.core.stores.routine_move import (
    moved_routines,
    pause_for_handback,
    rollback_rows,
    seed_routines,
)
from daimon.core.stores.routines import (
    NO_ROUTINE_TO_REWORD,
    PrivateRequester,
    create_routine,
    get_routine,
    link_source_routine,
    list_routines_for_tenant,
    operator_reword_routine,
    pause_routine,
    prompt_sha256,
    resume_routine,
    reword_blocked_by,
    update_routine,
    validate_dm_source,
)
from daimon.core.stores.tenants import get_tenant, list_all_tenant_ids
from daimon.core.workflows import convert
from daimon.core.workflows.service import WorkflowError
from mux.contracts.ids import PROVIDERS, Provider
from mux.profiles import backend_profile
from pydantic import JsonValue, ValidationError
from rich.console import Console
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

routines_app = typer.Typer(help=f"{LEGACY_USE_WORKFLOWS} (daimon workflows). Routines admin tasks.")


def write_private_json(path: Path, payload: object) -> None:
    """Create a local capture without making it readable by other users or replacing one."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            json.dump(payload, out, indent=2)
            out.write("\n")
    except BaseException:
        path.unlink(missing_ok=True)
        raise


async def run_list(
    *,
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    agent_name: str | None,
    as_json: bool,
    texts: Path | None,
    provider: bool,
    target: str | None,
) -> None:
    """Read an operator inventory; prompts go only to a private file when requested."""
    if target is not None and (not provider or target not in PROVIDERS):
        raise UserFacingError("Use --to with --provider and name an available backend.")
    async with rt.sessionmaker() as session:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None:
            raise UserFacingError("Workspace not found.")
        rows = [
            row
            for row in await list_routines_for_tenant(session, tenant_id=tenant_id)
            if agent_name is None or row.agent_name == agent_name
        ]
        rows.sort(key=lambda row: str(row.id))
        result: list[dict[str, str | bool | None]] = []
        for row in rows:
            item = {
                "id": str(row.id),
                "name": row.name,
                "agent": row.agent_name,
                "enabled": row.enabled,
                "private": row.private,
                "destination_kind": row.destination_kind,
                "destination_id": row.destination_id,
                "schedule": row.cron_expr,
                "timezone": row.timezone,
                "owner_id": row.created_by_user_id,
                "next_fire_at": row.next_fire_at.isoformat() if row.next_fire_at else None,
            }
            if provider:
                item["provider"] = await routine_fire_provider(
                    session, row, platform=tenant.platform
                )
                if target is not None:
                    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=row.agent_id)
                    current = await agent_backends.current(session, tenant_id, agent_id)
                    proposed = AgentBackendRevision(
                        tenant_id=tenant_id,
                        agent_id=agent_id,
                        local=current.local + 1 if current else 1,
                        backend=cast(Provider, target),
                        model=None,
                        profile=backend_profile(cast(Provider, target)),
                        agent_name=row.agent_name,
                        preview_digest="routine-list-preview",
                        digest="routine-list-preview",
                        previous_local=current.local if current else None,
                        created_at=datetime.now(UTC),
                    )
                    async with agent_backends.revision_view(session, proposed):
                        item["proposed_provider"] = await routine_fire_provider(
                            session, row, platform=tenant.platform
                        )
            result.append(item)
    if texts is not None:
        try:
            write_private_json(
                texts,
                [
                    {**item, "trigger_message": row.trigger_message}
                    for item, row in zip(result, rows, strict=True)
                ],
            )
        except OSError as exc:
            raise UserFacingError(f"Cannot write --texts file: {exc}") from exc
    if as_json:
        render_json(console, result)
    else:
        for item in result:
            console.print(
                "  ".join(f"{key}: {value}" for key, value in item.items()),
                markup=False,
                emoji=False,
            )
        console.print(f"{len(result)} routine(s)", markup=False)


@routines_app.command("list")
def list_command(
    tenant: Annotated[uuid.UUID, typer.Option("--tenant", help="Workspace to list.")],
    agent: Annotated[
        str | None, typer.Option("--agent", help="Show only this agent's jobs.")
    ] = None,
    as_json: Annotated[bool, JSON_OPTION] = False,
    texts: Annotated[
        Path | None, typer.Option("--texts", help="Save prompts to a new private file.")
    ] = None,
    provider: Annotated[bool, typer.Option("--provider", help="Show where each job runs.")] = False,
    to: Annotated[str | None, typer.Option("--to", help="Preview a proposed provider.")] = None,
) -> None:
    """List saved routines; write their trigger text only with --texts FILE."""
    console = Console(highlight=False)

    async def work() -> None:
        async with build_runtime(load_settings()) as rt:
            await run_list(
                rt=rt,
                console=console,
                tenant_id=tenant,
                agent_name=agent,
                as_json=as_json,
                texts=texts,
                provider=provider,
                target=to,
            )

    run_cli(work(), console=Console(stderr=True, highlight=False))


@routines_app.command("private")
def private_command(
    *,
    tenant: Annotated[uuid.UUID, typer.Option("--tenant")],
    routine: Annotated[uuid.UUID, typer.Option("--routine")],
    on: Annotated[bool, typer.Option("--on")] = False,
    off: Annotated[bool, typer.Option("--off")] = False,
    apply: Annotated[bool, typer.Option("--apply")] = False,
    json_output: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Operator only: switch a job's owner-only private delivery on or off."""
    if on == off:
        raise typer.BadParameter("Choose exactly one of --on and --off.")
    settings = load_settings()

    async def run() -> None:
        async with build_runtime(settings) as rt:
            await run_private_change(
                rt=rt,
                console=Console(highlight=False),
                tenant_id=tenant,
                routine_id=routine,
                private=on,
                apply=apply,
                json_output=json_output,
            )

    run_cli(run(), console=Console(stderr=True, highlight=False))


async def run_private_change(
    *,
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    private: bool,
    apply: bool,
    json_output: bool,
) -> None:
    """Preview or apply through the owner's store edit and its private refusals."""
    try:
        async with rt.sessionmaker() as session, session.begin():
            tenant = await get_tenant(session, tenant_id)
            if tenant is None or tenant.archived_at is not None:
                raise UserFacingError("Select an active tenant.")
            before = await get_routine(session, routine_id, tenant_id=tenant_id)
            if before is None:
                raise UserFacingError(f"{routine_id}: routine does not exist in the selected team.")
            after = await update_routine(
                session,
                routine_id,
                tenant_id=tenant_id,
                expected_updated_at=before.updated_at,
                private=private,
                private_asking=PrivateRequester("operator", rt.settings.cli.local_user),
            )
            assert after is not None
            changed = before.private != after.private
            result = {
                "routine": str(routine_id),
                "tenant": str(tenant_id),
                "private_before": before.private,
                "private_after": after.private,
                "changed": changed,
                "applied": apply and changed,
            }
            if not apply:
                await session.rollback()
        if json_output:
            console.print(json.dumps(result), soft_wrap=True, highlight=False, markup=False)
        else:
            action = "Applied" if apply else "Would apply"
            console.print(
                f"{action}: private {'on' if private else 'off'} for {routine_id} "
                f"({'changed' if changed else 'already set'})."
            )
            if not apply:
                console.print("Dry run: nothing written.")
    except StoreError as exc:
        raise UserFacingError(str(exc)) from exc


def _enabled_command(*, tenant: uuid.UUID, routine: uuid.UUID, apply: bool, enabled: bool) -> None:
    settings = load_settings()

    async def run() -> None:
        async with build_runtime(settings) as rt:
            await run_enabled_change(
                rt=rt,
                console=Console(highlight=False),
                tenant_id=tenant,
                routine_id=routine,
                enabled=enabled,
                apply=apply,
            )

    run_cli(run(), console=Console(stderr=True, highlight=False))


@routines_app.command("enable")
def enable_command(
    *,
    tenant: Annotated[uuid.UUID, typer.Option("--tenant")],
    routine: Annotated[uuid.UUID, typer.Option("--routine")],
    apply: Annotated[bool, typer.Option("--apply")] = False,
) -> None:
    """Operator only: resume a job from its next scheduled slot."""
    _enabled_command(tenant=tenant, routine=routine, apply=apply, enabled=True)


@routines_app.command("disable")
def disable_command(
    *,
    tenant: Annotated[uuid.UUID, typer.Option("--tenant")],
    routine: Annotated[uuid.UUID, typer.Option("--routine")],
    apply: Annotated[bool, typer.Option("--apply")] = False,
) -> None:
    """Operator only: pause a job and clear its next scheduled slot."""
    _enabled_command(tenant=tenant, routine=routine, apply=apply, enabled=False)


async def run_enabled_change(
    *,
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    enabled: bool,
    apply: bool,
) -> None:
    """Use the same pause and resume store functions as the web switch."""
    try:
        async with rt.sessionmaker() as session, session.begin():
            tenant = await get_tenant(session, tenant_id)
            if tenant is None or tenant.archived_at is not None:
                raise UserFacingError("Select an active tenant.")
            before = await get_routine(session, routine_id, tenant_id=tenant_id)
            if before is None:
                raise UserFacingError(f"{routine_id}: routine does not exist in the selected team.")
            if enabled:
                after = await resume_routine(
                    session,
                    routine_id,
                    tenant_id=tenant_id,
                    now=datetime.now(UTC),
                    expected_updated_at=before.updated_at,
                )
            else:
                after = await pause_routine(
                    session,
                    routine_id,
                    tenant_id=tenant_id,
                    expected_updated_at=before.updated_at,
                )
            assert after is not None
            changed = before.enabled != after.enabled or (
                before.handback_paused_at != after.handback_paused_at
            )
            if not apply:
                await session.rollback()
        console.print(
            f"{'Applied' if apply else 'Would apply'}: {'enable' if enabled else 'disable'} "
            f"{routine_id} ({'changed' if changed else 'already set'})."
        )
        if not apply:
            console.print("Dry run: nothing written.")
    except StoreError as exc:
        raise UserFacingError(str(exc)) from exc


@routines_app.command("create")
def create_command(
    tenant: Annotated[uuid.UUID, typer.Option("--tenant")],
    owner: Annotated[str, typer.Option("--owner")],
    agent: Annotated[str, typer.Option("--agent")],
    schedule: Annotated[str, typer.Option("--schedule")],
    timezone: Annotated[str, typer.Option("--timezone")],
    trigger: Annotated[str, typer.Option("--trigger")],
    destination: Annotated[
        Literal["dm", "channel", "thread"],
        typer.Option(
            "--destination", help="Where results go: the owner's DM, a channel or a thread."
        ),
    ],
    destination_id: Annotated[
        str | None,
        typer.Option("--destination-id", help="The channel or thread id; not used for dm."),
    ] = None,
    source_channel: Annotated[str | None, typer.Option("--source-channel")] = None,
    paused: Annotated[
        bool, typer.Option("--paused", help="Create paused, with no next fire time scheduled.")
    ] = False,
    dry_run: Annotated[bool, typer.Option("--dry-run")] = False,
    defer_bot_access: Annotated[
        bool,
        typer.Option(
            "--defer-bot-access",
            help="Save a channel the bot has no access to yet; it waits until the bot has access. "
            "Channel destinations only; needs the bot_access_wait feature on.",
        ),
    ] = False,
) -> None:
    """Create a Discord routine for --owner, who is its owner and, for dm, sole recipient.

    A channel or thread destination must be one the owner could post in, the same
    checks as creating the routine in chat. --defer-bot-access skips them for a channel
    Discord says the bot cannot access yet (not for a thread or dm).
    """
    if defer_bot_access and destination == "dm":
        raise UserFacingError("--defer-bot-access is for a channel destination, not dm.")
    if (destination == "dm") != (destination_id is None):
        raise UserFacingError(
            "Give --destination-id with channel or thread, and not with dm."
            if destination == "dm"
            else f"--destination {destination} needs --destination-id."
        )
    if destination != "dm" and source_channel is not None:
        raise UserFacingError("--source-channel is only for dm; a channel routine posts there.")
    settings = load_settings()

    if settings.discord is None:
        raise UserFacingError("Discord bot credentials are required to verify the owner.")
    bot_token = settings.discord.bot_token.get_secret_value()

    async def run() -> None:
        async with build_runtime(settings) as rt:
            if destination != "dm":
                await run_create_channel_routine(
                    rt=rt,
                    console=Console(highlight=False),
                    tenant_id=tenant,
                    owner=owner,
                    agent_name=agent,
                    schedule=schedule,
                    timezone=timezone,
                    trigger=trigger,
                    kind=destination,
                    destination_id=cast("str", destination_id),
                    paused=paused,
                    dry_run=dry_run,
                    resolver=DiscordRestMembershipResolver(bot_token),
                    defer_bot_access=defer_bot_access,
                )
                return
            await run_create_dm_routine(
                rt=rt,
                console=Console(highlight=False),
                tenant_id=tenant,
                owner=owner,
                agent_name=agent,
                schedule=schedule,
                timezone=timezone,
                trigger=trigger,
                source_channel=source_channel,
                paused=paused,
                dry_run=dry_run,
                resolver=DiscordRestMembershipResolver(bot_token),
            )

    asyncio.run(run())


async def run_create_dm_routine(
    *,
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    owner: str,
    agent_name: str,
    schedule: str,
    timezone: str,
    trigger: str,
    source_channel: str | None,
    dry_run: bool,
    resolver: MembershipResolver,
    source_transport: httpx.AsyncBaseTransport | None = None,
    paused: bool = False,
) -> None:
    """Verify the selected owner and source before writing, including in dry-run."""
    next_fire = validated_next_slot(schedule, timezone, datetime.now(UTC))
    if not owner.isdecimal():
        raise UserFacingError("The owner must be a Discord user ID.")
    if not trigger.strip():
        raise UserFacingError("A trigger message is required.")
    async with rt.sessionmaker() as session:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None or tenant.archived_at is not None or tenant.platform != "discord":
            raise UserFacingError("Select an active Discord tenant.")
        policy = await load_access_policy(session, tenant_id=tenant_id)
        if not await dm_enabled(session, tenant_id=tenant_id) or not env_admits(
            rt.settings.direct_message_policies, tenant_id, owner
        ):
            raise UserFacingError("Routine DMs are disabled or the owner is not allowed.")
        source_thread_id = None
        if source_channel is not None:
            if rt.settings.discord is None:
                raise UserFacingError("Discord bot credentials are required to verify the source.")
            try:
                source_channel, source_thread_id = await verify_discord_source(
                    rt.settings.discord.bot_token.get_secret_value(),
                    guild_id=tenant.external_id,
                    channel_id=source_channel,
                    transport=source_transport,
                )
                await validate_dm_source(session, tenant_id, source_channel, source_thread_id)
            except StoreError as exc:
                raise UserFacingError(str(exc)) from exc
    subject = await resolve_subject(
        rt.sessionmaker, resolver, tenant_id=tenant_id, user_id=owner, require_fresh=True
    )
    if subject.verified_membership is not True or not authorize(
        policy, subject=subject, action=Action.ACT_FOR_CREATOR, surface=Surface.ROUTINE
    ):
        raise UserFacingError("The owner is not a verified, allowed tenant member.")
    agent = await find_agent_by_daimon_tag(
        rt.anthropic, tenant_id=tenant_id, name=agent_name, records=rt.sessionmaker
    )
    if agent is None or not authorize(
        policy,
        subject=subject,
        action=Action.SAVE_ROUTINE,
        surface=Surface.ROUTINE,
        agent=build_agent_ref(agent.name, agent.metadata, agent_name),
        place=Place(),
    ):
        raise UserFacingError("The agent is unavailable for private routines.")
    console.print(
        f"Owner / recipient: {owner}; budget source: {source_channel or 'tenant/account'}"
    )
    if dry_run:
        console.print(
            "Dry run: no routine created. "
            + ("Would be created paused." if paused else "Would be created enabled.")
        )
        return
    async with rt.sessionmaker.begin() as session:
        row = await create_routine(
            session,
            tenant_id=tenant_id,
            created_by_user_id=owner,
            agent_id=agent.id,
            agent_name=agent_name,
            cron_expr=schedule,
            timezone_=timezone,
            trigger_message=trigger,
            destination_kind="dm",
            channel_id=source_channel,
            source_thread_id=source_thread_id,
            source_channel_id=source_channel,
            source_provenance_known=True,
            enabled=not paused,
            next_fire_at=None if paused else next_fire,
        )
    console.print(f"Created routine {row.id}.")


class _DryRun(Exception):
    """Raised inside the creating transaction so a dry run rolls back."""


async def run_create_channel_routine(
    *,
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    owner: str,
    agent_name: str,
    schedule: str,
    timezone: str,
    trigger: str,
    kind: Literal["channel", "thread"],
    destination_id: str,
    resolver: MembershipResolver,
    dry_run: bool = False,
    paused: bool = False,
    destination_resolver: DestinationResolver | None = None,
    defer_bot_access: bool = False,
) -> None:
    """Create a routine that posts to a channel or thread, as the owner would in chat.

    The owner is the routine's owner, attribution and budget source. Every check
    chat applies runs once, in `create_routine`; the operator choosing the agent
    stands in for the owner talking to it. A dry run does all of it, then rolls back.
    """
    if not owner.isdecimal():
        raise UserFacingError("The owner must be a Discord user ID.")
    if not trigger.strip():
        raise UserFacingError("A trigger message is required.")
    if defer_bot_access and kind != "channel":
        raise UserFacingError("--defer-bot-access is for a channel destination, not a thread.")
    if defer_bot_access and not (destination_id.isascii() and destination_id.isdecimal()):
        raise UserFacingError("--defer-bot-access needs the channel's Discord ID.")
    async with rt.sessionmaker() as session:
        tenant = await get_tenant(session, tenant_id)
        policy = await load_access_policy(session, tenant_id=tenant_id)
    if tenant is None or tenant.archived_at is not None or tenant.platform != "discord":
        raise UserFacingError("Select an active Discord tenant.")
    if defer_bot_access and not await bot_access_wait_on(
        rt.sessionmaker, tenant_id=tenant_id, platform="discord"
    ):
        raise UserFacingError("Turn on the bot_access_wait feature for this workspace first.")
    subject = await resolve_subject(
        rt.sessionmaker, resolver, tenant_id=tenant_id, user_id=owner, require_fresh=True
    )
    if subject.verified_membership is not True or not authorize(
        policy, subject=subject, action=Action.ACT_FOR_CREATOR, surface=Surface.ROUTINE
    ):
        raise UserFacingError("The owner is not a verified, allowed tenant member.")
    agent = await find_agent_by_daimon_tag(
        rt.anthropic, tenant_id=tenant_id, name=agent_name, records=rt.sessionmaker
    )
    if agent is None:
        raise UserFacingError(f"No agent named {agent_name!r} found for this tenant.")
    if destination_resolver is None:
        if rt.settings.discord is None:
            raise UserFacingError("Discord bot credentials are required to verify the destination.")
        destination_resolver = DiscordRestDestinationResolver(
            rt.settings.discord.bot_token.get_secret_value(),
            guild_id=tenant.external_id,
            owner_id=owner,
            defer_bot_access=defer_bot_access,
        )

    async def stop_if_dry(_session: AsyncSession, _happened: Happened, _row: RoutineRow) -> None:
        if dry_run:
            raise _DryRun

    env = RoutineEnv(
        sessionmaker=rt.sessionmaker,
        anthropic=rt.anthropic,
        resolve_destination=destination_resolver,
        on_change=stop_if_dry,
    )

    async def fresh_subject() -> Subject:
        return await resolve_subject(
            rt.sessionmaker, resolver, tenant_id=tenant_id, user_id=owner, require_fresh=True
        )

    caller = RoutineCaller(
        tenant_id=tenant_id,
        subject=subject,
        platform="discord",
        own_agent_ids=frozenset({derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)}),
        fresh_subject=fresh_subject,
    )
    new = NewRoutine(
        agent_name=agent_name,
        cron_expr=schedule,
        timezone=timezone,
        trigger_message=trigger,
        enabled=not paused,
        destination_kind=kind,
        destination_id=destination_id,
    )
    try:
        row = await create_routine_checked(env, caller, new)
    except RoutineRefused as exc:
        raise UserFacingError(str(exc)) from exc
    except _DryRun:
        console.print(
            f"Owner: {owner}; destination: {kind} {destination_id}\n"
            "Dry run: no routine created. "
            + ("Would be created paused." if paused else "Would be created enabled.")
        )
        return
    console.print(f"Created routine {row.id}.")


@routines_app.command("sandbox-tools")
def sandbox_tools_command(
    routine_ids: Annotated[
        list[uuid.UUID] | None, typer.Argument(help="Routine ids to change.")
    ] = None,
    *,
    tenant: Annotated[uuid.UUID, typer.Option("--tenant")],
    agent: Annotated[
        str | None,
        typer.Option("--agent", help="Change the agent's value instead, for all its routines."),
    ] = None,
    agent_id: Annotated[
        str | None,
        typer.Option(
            "--agent-id",
            help="With --off or --inherit: the agent id (see sandbox-tools-list), for an "
            "agent renamed or gone.",
        ),
    ] = None,
    environment: Annotated[
        str | None,
        typer.Option(
            "--environment", help="With --agent: the environment name; default is the workspace's."
        ),
    ] = None,
    off: Annotated[bool, typer.Option("--off", help="Set Off instead of On.")] = False,
    inherit: Annotated[
        bool, typer.Option("--inherit", help="Clear the value, so the level above decides.")
    ] = False,
    dry_run: Annotated[bool, typer.Option("--dry-run")] = False,
) -> None:
    """Set the `routine_sandbox_tools` setting On (or --off, --inherit) for each routine.

    Operator only. A routine's own value beats its agent's, unless a level above locks
    it. Every id must name a routine in --tenant, or nothing is changed; a routine
    already set that way is left alone. A routine's On covers its current agent version
    and environment. With --agent the value is the agent's: its On names the agent and
    the environment's name, so an agent edit keeps it, and it covers DM routines too.
    `unattended_capabilities` still caps both. `sandbox-tools-list` shows the opt-ins.
    """
    if off and inherit:
        raise typer.BadParameter("Give --off or --inherit, not both.")
    if agent is not None and agent_id is not None:
        raise typer.BadParameter("Give --agent or --agent-id, not both.")
    by_agent = agent is not None or agent_id is not None
    if by_agent == bool(routine_ids):
        raise typer.BadParameter("Give routine ids, or --agent / --agent-id, not both or neither.")
    if agent_id is not None and not (off or inherit):
        raise typer.BadParameter("--agent-id only turns an opt-in off; add --off or --inherit.")
    if environment is not None and agent is None:
        raise typer.BadParameter("--environment needs --agent.")
    value = DEFAULT if inherit else "off" if off else "on"
    settings = load_settings()

    async def run() -> None:
        async with build_runtime(settings) as rt:
            console = Console(highlight=False)
            if by_agent:
                await run_agent_sandbox_tools(
                    rt=rt,
                    console=console,
                    tenant_id=tenant,
                    agent_name=agent,
                    agent_id=agent_id,
                    environment_name=environment,
                    value=value,
                    dry_run=dry_run,
                )
                return
            await run_sandbox_tools(
                rt=rt,
                console=console,
                tenant_id=tenant,
                routine_ids=routine_ids or [],
                value=value,
                dry_run=dry_run,
            )

    asyncio.run(run())


@routines_app.command("sandbox-tools-list")
def sandbox_tools_list_command(*, tenant: Annotated[uuid.UUID, typer.Option("--tenant")]) -> None:
    """List the agents and routines opted in to built-in sandbox tools."""
    settings = load_settings()

    async def run() -> None:
        async with build_runtime(settings) as rt:
            async with rt.sessionmaker() as session:
                lines = await sandbox_pin_lines(session, tenant_id=tenant)
            console = Console(highlight=False)
            for line in lines or ["No agent or routine is opted in."]:
                console.print(line)

    asyncio.run(run())


async def sandbox_pin_lines(session: AsyncSession, *, tenant_id: uuid.UUID) -> list[str]:
    """One line per pinned On, agents first."""
    rows = await list_feature_values(session, tenant_id=tenant_id, keys=[SANDBOX_KEY])
    pinned = [(row, pin) for row in rows if (pin := stored_pin(row)) is not None]
    return [
        f"{row.tier} {row.agent_id or row.routine_id}  {_pin_words(pin)}  "
        f"since {row.set_at:%Y-%m-%d %H:%M} UTC"
        for row, pin in sorted(pinned, key=lambda e: (e[0].tier, e[0].set_at))
    ]


def _pin_words(pin: AnySandboxPin) -> str:
    if isinstance(pin, AgentSandboxPin):
        return f"environment {pin.environment_name}, any agent version"
    return (
        f"agent {pin.agent_id} version {pin.agent_version}, environment "
        f"{pin.environment_id} as of {pin.environment_updated_at.isoformat()}"
    )


def _value_words(value: str | None) -> str:
    return "inherited" if value in (None, DEFAULT) else value


@dataclass(frozen=True)
class _CliFeatureTarget:
    platform: str
    actor: FeatureActor


async def _feature_target(rt: CliRuntime, tenant_id: uuid.UUID) -> _CliFeatureTarget:
    """The tenant's platform and the CLI operator as a feature writer."""
    async with rt.sessionmaker.begin() as session:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None or tenant.archived_at is not None:
            raise UserFacingError("Select an active tenant.")
        principal = await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )

    async def is_admin(_: object) -> bool:
        return True  # whoever holds the database credentials is the operator

    actor = FeatureActor(tenant_id, principal.account_id, "cli", None, is_admin, operator=True)
    return _CliFeatureTarget(tenant.platform, actor)


async def run_agent_sandbox_tools(
    *,
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    agent_name: str | None,
    environment_name: str | None,
    value: str,
    dry_run: bool,
    agent_id: str | None = None,
) -> None:
    """Set one agent's value, after checking an On's agent and environment are live.

    Off and inherit take the agent by name or by id, as the opt-in may sit on an agent
    that was renamed, or whose name another agent now uses.
    """
    target = await _feature_target(rt, tenant_id)
    pin: AgentSandboxPin | None = None
    if value == "on":
        assert agent_name is not None
        try:
            pin = await current_agent_pin(
                rt.anthropic,
                rt.sessionmaker,
                tenant_id=tenant_id,
                agent_name=agent_name,
                environment_name=environment_name,
                default=rt.deployment_default,
            )
        except ChannelChangeRefused as exc:
            raise UserFacingError(str(exc)) from exc
        agent_id = pin.agent_id
    elif agent_id is None:
        assert agent_name is not None
        found = await find_agent_by_daimon_tag(
            rt.anthropic,
            tenant_id=tenant_id,
            name=agent_name,
            include_archived=True,
            records=rt.sessionmaker,
        )
        if found is None:
            raise UserFacingError(f"No agent named {agent_name}. Nothing was changed.")
        agent_id = found.id
    label = f"{agent_name or agent_id} ({agent_id})"
    place = FeaturePlace.of(tenant_id, target.platform, None, agent_id=agent_id)
    if await own_opt_in(rt.sessionmaker, place) == (
        None if value == DEFAULT else value,
        pin,
    ):
        console.print(f"Agent {label}: already {_value_words(value)}.")
        if value != "on" and agent_name is not None:
            console.print(
                "If the opt-in sits on another agent id, find it with "
                "`routines sandbox-tools-list` and use --agent-id."
            )
        return
    detail = f" ({_pin_words(pin)})" if pin else ""
    console.print(f"Agent {label}: set {_value_words(value)}{detail}")
    if dry_run:
        console.print("Dry run: nothing written.")
        return
    try:
        await change_sandbox(
            rt.sessionmaker, rt.settings, target.actor, place, value=value, pin=pin
        )
    except ChannelChangeRefused as exc:
        raise UserFacingError(str(exc)) from exc
    console.print(f"Sandbox tools {_value_words(value)} for agent {label}.")
    if pin is not None:
        console.print(
            "The opt-in names this agent id and the environment's name, so an environment "
            "recreated under the same name keeps built-ins. It covers every routine of the "
            "agent without a value of its own, DM routines included."
        )


async def run_sandbox_tools(
    *,
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    routine_ids: list[uuid.UUID],
    value: str,
    dry_run: bool,
) -> None:
    """Check every id and read every pin first, then change each routine not already set."""
    ids = list(dict.fromkeys(routine_ids))
    target = await _feature_target(rt, tenant_id)
    async with rt.sessionmaker() as session:
        rows = {rid: await get_routine(session, rid, tenant_id=tenant_id) for rid in ids}
    found = {rid: row for rid, row in rows.items() if row is not None}
    if missing := [str(rid) for rid in ids if rid not in found]:
        raise UserFacingError(
            f"No routine in this tenant with id {', '.join(missing)}. Nothing was changed."
        )
    pins: dict[uuid.UUID, SandboxPin | None] = {}
    refused: list[str] = []
    for rid, row in found.items():
        try:
            pins[rid] = (
                await current_pin(rt.anthropic, rt.sessionmaker, row, default=rt.deployment_default)
                if value == "on"
                else None
            )
        except ChannelChangeRefused as exc:
            refused.append(f"{rid}: {exc}")
    if refused:
        raise UserFacingError("\n".join(refused))
    pending: list[uuid.UUID] = []
    want = None if value == DEFAULT else value
    for rid, row in found.items():
        place = routine_place(row, target.platform)
        own, own_pin = await own_opt_in(rt.sessionmaker, place)
        pin = pins[rid]
        if (own, own_pin) == (want, pin):
            label = f"already {_value_words(value)}"
        else:
            pending.append(rid)
            label = (
                "re-approve current agent and environment"
                if own == want
                else f"set {_value_words(value)}"
            )
        console.print(f"{rid}: {label}" + (f" ({_pin_words(pin)})" if pin else ""))
    if dry_run:
        console.print(f"Dry run: {len(pending)} routine(s) would change; nothing written.")
        return
    for rid in pending:
        try:
            await change_sandbox(
                rt.sessionmaker,
                rt.settings,
                target.actor,
                routine_place(found[rid], target.platform),
                value=value,
                pin=pins[rid],
            )
        except ChannelChangeRefused as exc:
            raise UserFacingError(f"{rid}: {exc}") from exc
    console.print(
        f"Sandbox tools {_value_words(value)} for {len(pending)} routine(s); "
        f"{len(ids) - len(pending)} unchanged."
    )


@routines_app.command("reword")
def reword_command(
    routine_id: Annotated[uuid.UUID, typer.Argument(help="The routine whose prompt to replace.")],
    *,
    tenant: Annotated[uuid.UUID, typer.Option("--tenant")],
    show: Annotated[
        bool,
        typer.Option(
            "--show",
            help="Print the current prompt exactly to stdout, and its SHA-256 and updated_at "
            "to stderr. Changes nothing.",
        ),
    ] = False,
    message_file: Annotated[
        Path | None,
        typer.Option("--message-file", help="The whole new prompt, UTF-8, used as it is."),
    ] = None,
    expect_sha256: Annotated[
        str | None,
        typer.Option("--expect-sha256", help="The current prompt's SHA-256, from the preview."),
    ] = None,
    expect_updated_at: Annotated[
        str | None,
        typer.Option("--expect-updated-at", help="The routine's updated_at, from the preview."),
    ] = None,
    reason: Annotated[
        str | None, typer.Option("--reason", help="Why; the audit log keeps it. Needed to apply.")
    ] = None,
    dry_run: Annotated[bool, typer.Option("--dry-run")] = False,
) -> None:
    """Operator only: replace a routine's prompt, keeping its owner, destination and opt-in.

    Without both --expect-* values, or with --dry-run, it prints the routine, the current
    prompt's SHA-256 and updated_at and a diff, and changes nothing. With both it applies,
    unless the routine changed since the preview or a run or delivery is unfinished. A run
    with no recorded finish blocks it until the routine's next finished run, which uses the
    old prompt; resume a paused routine so that it runs. Each change is audited with the
    reason and both hashes. Not for a routine moved to a workflow.
    """
    given = (message_file, expect_sha256, expect_updated_at, reason)
    if show and (dry_run or any(value is not None for value in given)):
        raise typer.BadParameter("Give --show alone.")
    if not show and message_file is None:
        raise typer.BadParameter("Give --message-file with the whole new prompt, or --show.")
    if (expect_sha256 is None) != (expect_updated_at is None):
        raise typer.BadParameter("Give --expect-sha256 and --expect-updated-at together.")
    expect: tuple[str, datetime] | None = None
    if expect_sha256 is not None and expect_updated_at is not None:
        expect = (expect_sha256, _aware_time(expect_updated_at))
        if not dry_run and not (reason or "").strip():
            raise typer.BadParameter("Give --reason to apply; the audit log keeps it.")
    settings = load_settings()

    async def run() -> None:
        async with build_runtime(settings) as rt:
            if message_file is None:
                async with rt.sessionmaker() as session:
                    row = await get_routine(session, routine_id, tenant_id=tenant)
                if row is None:
                    raise UserFacingError(NO_ROUTINE_TO_REWORD.format(routine_id=routine_id))
                typer.echo(f"sha256: {prompt_sha256(row.trigger_message)}", err=True)
                typer.echo(f"updated_at: {row.updated_at.isoformat()}", err=True)
                typer.echo(row.trigger_message, nl=False)
                return
            try:
                message = message_file.read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError) as exc:
                raise UserFacingError(f"Cannot read --message-file: {exc}") from exc
            await run_reword(
                rt=rt,
                console=Console(highlight=False),
                tenant_id=tenant,
                routine_id=routine_id,
                message=message,
                expect=expect,
                reason=reason or "",
                dry_run=dry_run,
            )

    run_cli(run(), console=Console(stderr=True, highlight=False))


def _aware_time(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise typer.BadParameter(f"--expect-updated-at is not an ISO time: {value}") from exc
    if parsed.utcoffset() is None:
        raise typer.BadParameter("--expect-updated-at needs its UTC offset, as the preview shows.")
    return parsed


async def run_reword(
    *,
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    message: str,
    expect: tuple[str, datetime] | None,
    reason: str,
    dry_run: bool,
) -> None:
    """Print the preview; with `expect` (SHA-256, updated_at) and no dry run, apply it.

    The store checks the expected values again under the row lock, so a change after
    this read is refused, not applied.
    """
    async with rt.sessionmaker() as session:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None or tenant.archived_at is not None:
            raise UserFacingError("Select an active tenant.")
        row = await get_routine(session, routine_id, tenant_id=tenant_id)
        if row is None:
            raise UserFacingError(NO_ROUTINE_TO_REWORD.format(routine_id=routine_id))
        opt_in = await opted_in_by(session, row, tenant.platform)
    sha = prompt_sha256(row.trigger_message)
    lines = [
        f"routine: {row.id}",
        f"name: {row.name or '-'}",
        f"owner: {row.created_by_user_id or '-'}",
        f"agent: {row.agent_name} ({row.agent_id})",
        f"destination: {row.destination_kind or 'none'} {row.destination_id or ''}".rstrip(),
        f"sandbox_tools_opt_in: {f'{opt_in} (kept)' if opt_in else 'none'}",
        f"apply_blocked: {reword_blocked_by(row) or 'no'}",
        *(["dm_stored_output: erased on apply"] if row.destination_kind == "dm" else []),
        f"sha256: {sha}",
        f"updated_at: {row.updated_at.isoformat()}",
        *(_prompt_diff(row.trigger_message, message) or ["diff: none, the prompt is the same"]),
    ]
    say = partial(console.print, markup=False, emoji=False, soft_wrap=True)
    for line in lines:
        say(line)
    if expect is None or dry_run:
        say("Dry run: nothing written.")
        if expect is None:
            say(
                f"To apply, add --expect-sha256 {sha} "
                f"--expect-updated-at {row.updated_at.isoformat()} --reason TEXT"
            )
        return
    try:
        async with rt.sessionmaker.begin() as session:
            changed = await operator_reword_routine(
                session,
                routine_id,
                tenant_id=tenant_id,
                trigger_message=message,
                expected_sha256=expect[0],
                expected_updated_at=expect[1],
                operator=rt.settings.cli.local_user,
                reason=reason,
            )
    except StoreError as exc:
        raise UserFacingError(str(exc)) from exc
    say(f"Applied. updated_at: {changed.updated_at.isoformat()}")


def _prompt_diff(current: str, new: str) -> list[str]:
    """A unified diff split on newlines only, marking a last line with none, as `diff -u` does."""

    def lines(text: str) -> list[str]:
        return re.findall(r"[^\n]*\n|[^\n]+$", text)

    out: list[str] = []
    for line in difflib.unified_diff(lines(current), lines(new), "current", "new"):
        out.append(line.removesuffix("\n"))
        if not line.endswith("\n"):
            out.append("\\ No newline at end of file")
    return out


def read_seed_entries(path: Path) -> list[RoutineSeedEntry]:
    """Refuse every malformed entry before opening a database transaction."""
    try:
        payload = cast(JsonValue, json.loads(path.read_text()))
    except (OSError, ValueError) as exc:
        raise UserFacingError(f"Cannot read seed JSON: {exc}") from exc
    if not isinstance(payload, list) or not payload:
        raise UserFacingError("Seed JSON must be a nonempty array of routine entries.")
    entries: list[RoutineSeedEntry] = []
    errors: list[str] = []
    for index, item in enumerate(payload):
        label = (
            item.get("source_routine_id", f"entry {index + 1}")
            if isinstance(item, dict)
            else f"entry {index + 1}"
        )
        try:
            entries.append(RoutineSeedEntry.model_validate(item))
        except ValidationError as exc:
            errors.append(
                f"{label}: "
                + "; ".join(
                    f"{'.'.join(map(str, error['loc']))}: {error['msg']}" for error in exc.errors()
                )
            )
    if errors:
        raise UserFacingError("\n".join(errors) + "\nNothing was changed.")
    return entries


@routines_app.command("link-source")
def link_source_command(
    tenant: Annotated[uuid.UUID, typer.Option("--tenant")],
    routine: Annotated[uuid.UUID, typer.Option("--routine", help="Daimon routine UUID.")],
    source_id: Annotated[
        uuid.UUID, typer.Option("--source-id", help="Routine UUID in the source system.")
    ],
    apply: Annotated[bool, typer.Option("--apply", help="Write the validated link.")] = False,
) -> None:
    """Operator only: link a paused, never-fired routine to its source system.

    Use before seed-first-run.
    """
    settings = load_settings()

    async def run() -> None:
        async with build_runtime(settings) as rt:
            await run_link_source(
                rt=rt,
                console=Console(highlight=False),
                tenant_id=tenant,
                routine_id=routine,
                source_id=source_id,
                apply=apply,
            )

    try:
        asyncio.run(run())
    except UserFacingError as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from None


async def run_link_source(
    *,
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    source_id: uuid.UUID,
    apply: bool,
) -> None:
    try:
        async with rt.sessionmaker.begin() as session:
            await link_source_routine(
                session,
                tenant_id=tenant_id,
                routine_id=routine_id,
                source_routine_id=source_id,
                apply=apply,
            )
    except StoreError as exc:
        raise UserFacingError(str(exc)) from exc
    console.print(f"{routine_id}: source_routine_id={source_id} tenant={tenant_id}", markup=False)
    console.print("Applied atomically." if apply else "Dry run: nothing written.")


@routines_app.command("seed-first-run")
def seed_first_run_command(
    file: Annotated[
        Path, typer.Option("--file", help="JSON array of source system routine entries.")
    ],
    tenant: Annotated[uuid.UUID, typer.Option("--tenant")],
    apply: Annotated[
        bool, typer.Option("--apply", help="Apply the entire validated batch.")
    ] = False,
) -> None:
    """Operator only: preview (default) or atomically seed paused, never-fired routines.

    Database credentials confer operator authority, as for sandbox-tools.
    Reads DAIMON_SCHEDULER__MAX_AGE_S for the scheduler preview.
    """
    entries = read_seed_entries(file)
    settings = load_settings()
    max_age = timedelta(seconds=RoutineFreshnessSettings().max_age_s)
    console = Console(highlight=False)

    async def run() -> None:
        async with build_runtime(settings, role="migrate") as rt:
            await run_seed_first_run(
                rt=rt,
                console=console,
                tenant_id=tenant,
                entries=entries,
                apply=apply,
                max_age=max_age,
            )

    asyncio.run(run())


async def run_seed_first_run(
    *,
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    entries: list[RoutineSeedEntry],
    apply: bool,
    max_age: timedelta,
    now: datetime | None = None,
) -> None:
    now = now or datetime.now(UTC)
    try:
        async with rt.sessionmaker.begin() as session:
            planned = await seed_routines(
                session, entries, tenant_id=tenant_id, now=now, apply=apply
            )
    except StoreError as exc:
        raise UserFacingError(str(exc)) from exc
    seeds = {entry.source_routine_id: entry.last_completed_slot for entry in entries}
    for row, slot in planned:
        assert row.source_routine_id is not None
        action = seed_scheduler_action(row, slot, now=now, max_age=max_age)
        console.print(
            f"{row.source_routine_id}: T={seeds[row.source_routine_id].isoformat()} "
            f"cron={row.cron_expr} "
            f"tz={row.timezone} first_slot={slot.isoformat()} policy={row.catch_up_policy} "
            f"freshness_seconds={max_age.total_seconds():g}: {action}",
            markup=False,
        )
    console.print("Applied atomically." if apply else "Dry run: nothing written.")


@routines_app.command("translate")
def translate_command(
    tenant: Annotated[uuid.UUID | None, typer.Option("--tenant")] = None,
    all_tenants: Annotated[bool, typer.Option("--all-tenants", help="Every tenant.")] = False,
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="Print each outcome; write nothing.")
    ] = False,
) -> None:
    """Operator only: move every routine onto an agent-step workflow, as an admin.

    Prints each routine's outcome; exits 1 when any routine stays.
    """
    if (tenant is None) != all_tenants:
        raise UserFacingError("Pass --tenant or --all-tenants.")
    settings = load_settings()

    async def run() -> int:
        async with build_runtime(settings, role="migrate") as rt:
            return await run_translate(
                rt=rt,
                console=Console(highlight=False),
                tenant_ids=None if tenant is None else [tenant],
                dry_run=dry_run,
            )

    if asyncio.run(run()):
        raise typer.Exit(code=1)


async def run_translate(
    *, rt: CliRuntime, console: Console, tenant_ids: list[uuid.UUID] | None, dry_run: bool
) -> int:
    """Each routine's move, applied or rolled back; returns how many stay."""
    async with rt.sessionmaker() as session:
        tenants = sorted(tenant_ids or await list_all_tenant_ids(session))
    stays = moved = 0
    for tenant_id in tenants:
        try:
            if not dry_run:
                await operator_env(rt, tenant_id)
        except UserFacingError as err:
            console.print(f"{tenant_id}: stays: {err}", markup=False)
            stays += 1
            continue
        async with rt.sessionmaker() as session:
            routines = await list_routines_for_tenant(session, tenant_id=tenant_id)
        for routine_id in sorted(r.id for r in routines):
            async with rt.sessionmaker() as session:
                try:
                    plan = await convert.move_routine(
                        session, tenant_id, routine_id, datetime.now(UTC)
                    )
                except WorkflowError as err:
                    console.print(f"{tenant_id} {routine_id}: stays: {err}", markup=False)
                    stays += 1
                    continue
                await (session.rollback() if dry_run else session.commit())
            notes = "".join(f", {n}" for n in plan.move.notes)
            console.print(f"{tenant_id} {routine_id}: {plan.move.outcome}{notes}", markup=False)
            moved += 1
    verb = "would move" if dry_run else "moved"
    console.print(f"{moved} {verb}, {stays} stay.")
    return stays


@routines_app.command("export-rollback")
def export_rollback_command(
    tenant: Annotated[uuid.UUID, typer.Option("--tenant")],
    source_ids: Annotated[
        list[uuid.UUID] | None, typer.Option("--id", help="Source routine id; may be repeated.")
    ] = None,
    ids_file: Annotated[
        Path | None, typer.Option("--ids-file", help="JSON array of source routine ids.")
    ] = None,
    output: Annotated[Path | None, typer.Option("--output")] = None,
) -> None:
    """Operator only: export a read-only rollback snapshot for one tenant.

    With no filters, includes every routine in the team. Pause routines and
    drain executions and deliveries before relying on final=true.
    """
    if ids_file is not None:
        if source_ids:
            raise UserFacingError("Use either --id or --ids-file.")
        source_ids = read_source_ids(ids_file)
    settings = load_settings()

    async def run() -> str:
        async with build_runtime(settings, role="migrate") as rt:
            try:
                async with rt.sessionmaker.begin() as session:
                    await session.execute(text("SET TRANSACTION READ ONLY"))
                    rows = await rollback_rows(
                        session, tenant_id=tenant, source_routine_ids=source_ids
                    )
                    moved = await moved_routines(session, rows)
            except StoreError as exc:
                raise UserFacingError(str(exc)) from exc
        document = routine_rollback_document(rows, exported_at=datetime.now(UTC), moved=moved)
        return json.dumps(document, indent=2)

    rendered = asyncio.run(run()) + "\n"
    if output is not None:
        output.write_text(rendered)
    else:
        typer.echo(rendered, nl=False)


def read_source_ids(path: Path) -> list[uuid.UUID]:
    try:
        payload = cast(JsonValue, json.loads(path.read_text()))
        if (
            not isinstance(payload, list)
            or not payload
            or not all(isinstance(item, str) for item in payload)
        ):
            raise ValueError("expected a nonempty JSON array of routine ids")
        ids = [uuid.UUID(item) for item in payload if isinstance(item, str)]
        if len(set(ids)) != len(ids):
            raise ValueError("duplicate routine id")
        return ids
    except (OSError, ValueError) as exc:
        raise UserFacingError(f"Cannot read routine ids: {exc}") from exc


@routines_app.command("pause-for-handback")
def pause_for_handback_command(
    tenant: Annotated[uuid.UUID, typer.Option("--tenant")],
    ids_file: Annotated[Path, typer.Option("--ids-file", help="JSON array of source routine ids.")],
    apply: Annotated[
        bool, typer.Option("--apply", help="Pause and capture the whole selection.")
    ] = False,
) -> None:
    """Operator only: capture the next run and pause routines for return to the source system."""
    ids = read_source_ids(ids_file)
    settings = load_settings()

    async def run() -> None:
        async with build_runtime(settings, role="migrate") as rt:
            await run_pause_for_handback(
                rt=rt,
                console=Console(highlight=False),
                tenant_id=tenant,
                source_ids=ids,
                apply=apply,
            )

    asyncio.run(run())


async def run_pause_for_handback(
    *,
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    source_ids: list[uuid.UUID],
    apply: bool,
    now: datetime | None = None,
) -> None:
    try:
        async with rt.sessionmaker.begin() as session:
            rows = await pause_for_handback(
                session,
                tenant_id=tenant_id,
                source_routine_ids=source_ids,
                now=now or datetime.now(UTC),
                apply=apply,
            )
    except StoreError as exc:
        raise UserFacingError(str(exc)) from exc
    for row in rows:
        recorded = row.handback_paused_at is not None
        enabled = row.handback_enabled if recorded else row.enabled
        next_run = row.handback_next_fire_at if recorded else row.next_fire_at
        console.print(
            f"{row.source_routine_id}: enabled={str(enabled).lower()} "
            f"expected_next_run={next_run.isoformat() if next_run else 'null'} "
            f"({'already captured; preserved' if recorded else 'pause and capture'})",
            markup=False,
        )
    console.print("Applied atomically." if apply else "Dry run: nothing written.")


@routines_app.command("check-roles")
def check_roles_command(tenant: Annotated[uuid.UUID, typer.Option("--tenant")]) -> None:
    """Read only: list enabled routines whose owner fails the agent's role check."""
    settings = load_settings()
    if settings.discord is None:
        raise UserFacingError("Discord bot credentials are required to read roles.")
    resolver = DiscordRestMembershipResolver(settings.discord.bot_token.get_secret_value())

    async def run() -> None:
        async with build_runtime(settings) as rt:
            await run_check_roles(
                rt=rt, console=Console(highlight=False), tenant_id=tenant, resolver=resolver
            )

    asyncio.run(run())


async def run_check_roles(
    *, rt: CliRuntime, console: Console, tenant_id: uuid.UUID, resolver: MembershipResolver
) -> None:
    """The run-time rule per owner: lacking a role pauses; unverified is refused."""
    async with rt.sessionmaker() as session:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None or tenant.archived_at is not None or tenant.platform != "discord":
            raise UserFacingError("Select an active Discord tenant.")
        policy = await load_access_policy(session, tenant_id=tenant_id)
        rows = await list_routines_for_tenant(session, tenant_id=tenant_id)
    # Every name the agent answers to, as a fire checks them: an alias can add a gate.
    names: dict[uuid.UUID, tuple[str | None, ...]] = {}
    gated: list[RoutineRow] = []
    for r in rows:
        if not r.enabled or r.created_by_user_id is None:
            continue
        names[r.id] = await _agent_names(rt, r)
        if agent_invoker_roles(policy, names[r.id]):
            gated.append(r)
    subjects: dict[str, Subject] = {}
    flagged = 0
    for row in sorted(gated, key=lambda r: str(r.id)):
        owner = cast("str", row.created_by_user_id)
        if owner not in subjects:
            subjects[owner] = await resolve_subject(
                rt.sessionmaker, resolver, tenant_id=tenant_id, user_id=owner, require_fresh=True
            )
        subject = subjects[owner]
        if subject.verified_membership is not True or not authorize(
            policy, subject=subject, action=Action.ACT_FOR_CREATOR, surface=Surface.ROUTINE
        ):
            # The scheduler retries an unreadable membership only when the saved
            # name itself is gated; any other unverified owner is refused.
            unreadable = subject.verified_membership is None and bool(
                agent_invoker_roles(policy, (row.agent_name,))
            )
            verdict = (
                "owner's membership could not be read: retried each run"
                if unreadable
                else "owner not a verified, allowed member: refused each run"
            )
        elif lapsed_role(policy, names[row.id], subject):
            verdict = "owner lacks a role: pauses at its next run"
        else:
            continue
        flagged += 1
        console.print(f"{row.id} owner={owner} agent={row.agent_name}: {verdict}", markup=False)
    console.print(f"{flagged} of {len(gated)} role-gated routines need attention.")


async def _agent_names(rt: CliRuntime, row: RoutineRow) -> tuple[str | None, ...]:
    """The names a fire of `row` checks: its saved name plus the agent's own."""
    agent = None
    try:
        agent = await retrieve_agent(
            rt.anthropic,
            row.agent_id,
            scope=resource_scope(tenant_id=str(row.tenant_id)),
            records=rt.sessionmaker,
        )
    except APIStatusError as err:
        if err.status_code != 404:
            raise
    if agent is None or agent.archived_at is not None:
        # A fire self-heals to the agent now carrying the saved name.
        agent = await find_agent_by_daimon_tag(
            rt.anthropic, tenant_id=row.tenant_id, name=row.agent_name, records=rt.sessionmaker
        )
    if agent is None:
        return (row.agent_name,)
    return build_agent_ref(agent.name, agent.metadata, row.agent_name).names
