"""daimon tenants ... sub-app."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from types import EllipsisType
from typing import Annotated, Literal

import httpx
import structlog
import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.flags import JSON_OPTION, YES_OPTION
from daimon.adapters.cli.output import emit_rows, render_json
from daimon.adapters.cli.prompt import confirm_or_abort
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core import allowance_limits, channel_backend, tenant_retirement, workspace_leave
from daimon.core.access_policy import (
    OPEN_ACCESS_POLICY,
    TenantAccessPolicy,
    is_discord_snowflake,
)
from daimon.core.billing import credit_note_slug, manual_credit
from daimon.core.config import load_settings
from daimon.core.db import read_only_snapshot
from daimon.core.db_transient import is_database_io_failure
from daimon.core.errors import SettlePending, StoreError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.native_admins import verify_backend_actor
from daimon.core.permissions import (
    ChannelReaders,
    ChannelRule,
    ChannelWriters,
    agent_permissions,
)
from daimon.core.stores import audience_facts as audience_store
from daimon.core.stores import tenant_ledger
from daimon.core.stores import tenant_retirement as tenant_retirement_store
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    clear_access_policy,
    load_access_policy,
    lock_access_policy,
    lock_policy_writes_exclusive,
    policy_write_transaction,
    selfhosted_allowlist,
    set_access_policy,
)
from daimon.core.stores.domain import Platform, TenantBackendPolicy, TenantDependentCounts
from daimon.core.stores.erasure_capture import capture_workspace
from daimon.core.stores.tenant_erasure import (
    OperatorReview,
    Retirement,
    TenantDependentsError,
    TenantMissingError,
    has_preserved_receiver_work,
    is_completed,
    matches_retirement,
)
from daimon.core.stores.tenants import (
    get_tenant,
    get_tenant_dependent_counts,
    list_tenants_by_platform,
    read_tenant_target,
    set_funding_mode,
    set_provision_status,
    set_turn_cap,
)
from daimon.core.workspace_admission import AllowedWorkspaces
from daimon.core.workspace_settings import SettingRefused, parse_invokers
from mux.contracts.ids import Provider
from pydantic import BaseModel, Field, TypeAdapter, ValidationError
from rich.console import Console
from rich.markup import escape
from rich.table import Table

log = structlog.get_logger(__name__)

tenants_app = typer.Typer(help="Tenants: list, credit, caps, funding and access policy, delete.")
access_policy_app = typer.Typer(
    help=("A tenant's access policy: who may invoke the agent, and its channel and agent rules.")
)
tenants_app.add_typer(access_policy_app, name="access-policy")


class TenantPolicySnapshot(TenantBackendPolicy):
    """Policy data for an explicit compare-and-set; never saved authorization."""

    platform: str
    external_id: str
    revision: str = Field(pattern=r"^[0-9a-f]{64}$")


@tenants_app.command("backend-policy")
def tenants_backend_policy_command(
    operation: str,
    platform: str,
    external_id: str,
    actor_user: Annotated[
        str, typer.Option("--actor-user", help="Current platform admin user ID.")
    ],
    snapshot: Annotated[Path | None, typer.Option("--snapshot")] = None,
    output: Annotated[Path | None, typer.Option("--output")] = None,
    backends: Annotated[
        str | None,
        typer.Option(
            "--backends",
            help=(
                "Comma-separated providers, or 'default' for the deployment default "
                "(Anthropic and the keyed providers)."
            ),
        ),
    ] = None,
    selfhosted_models: Annotated[
        str | None,
        typer.Option(
            "--selfhosted-models",
            help="Comma-separated self-hosted model ids ('*' matches any part), or 'all'.",
        ),
    ] = None,
    expected_revision: Annotated[str | None, typer.Option("--expected-revision")] = None,
    dry_run: Annotated[bool, typer.Option("--dry-run")] = False,
    yes: Annotated[bool, YES_OPTION] = False,
) -> None:
    """Snapshot, apply or revert a tenant backend allowlist with fresh admin verification."""
    settings, console = load_settings(), Console(highlight=False)

    async def run() -> None:
        async with build_runtime(settings) as rt:
            await tenants_backend_policy(
                rt=rt,
                console=console,
                operation=operation,
                platform=platform,
                external_id=external_id,
                actor_user=actor_user,
                snapshot=snapshot,
                output=output,
                backends=backends,
                selfhosted_models=selfhosted_models,
                expected_revision=expected_revision,
                dry_run=dry_run,
                yes=yes,
            )

    run_cli(run(), console=console)


async def tenants_backend_policy(
    *,
    rt: CliRuntime,
    console: Console,
    operation: str,
    platform: str,
    external_id: str,
    actor_user: str,
    snapshot: Path | None = None,
    output: Path | None = None,
    backends: str | None = None,
    selfhosted_models: str | None = None,
    expected_revision: str | None = None,
    dry_run: bool = False,
    yes: bool = False,
    http_client: httpx.AsyncClient | None = None,
) -> None:
    """Use the shared attestation and policy owners, including for preview and rollback."""
    if operation not in ("snapshot", "apply", "revert") or not actor_user.strip():
        raise typer.BadParameter("choose snapshot, apply or revert and a current admin user")
    if operation == "snapshot":
        if (
            output is None
            or snapshot is not None
            or backends is not None
            or selfhosted_models is not None
            or expected_revision is not None
        ):
            raise typer.BadParameter("snapshot requires only --output and --actor-user")
    elif snapshot is None or output is not None:
        raise typer.BadParameter("apply/revert require --snapshot; --output is snapshot-only")
    elif (
        operation == "apply"
        and (backends is None and selfhosted_models is None or expected_revision is not None)
    ) or (
        operation == "revert"
        and (backends is not None or selfhosted_models is not None or not expected_revision)
    ):
        raise typer.BadParameter(
            "apply requires --backends or --selfhosted-models; revert requires --expected-revision"
        )
    tenant_id = await _existing_tenant_id(rt, platform=platform, external_id=external_id)
    saved = None
    if snapshot is not None:
        try:
            with snapshot.open("rb") as file:
                content = file.read(65_537)
            if len(content) > 65_536:
                raise ValueError("snapshot too large")
            saved = TenantPolicySnapshot.model_validate_json(content)
        except (OSError, ValueError) as exc:
            raise typer.BadParameter("invalid policy snapshot") from exc
        if (saved.tenant_id, saved.platform, saved.external_id) != (
            tenant_id,
            platform,
            external_id,
        ):
            raise typer.BadParameter("policy snapshot belongs to another tenant or workspace")
    service = channel_backend.make_backend_service(
        rt.sessionmaker,
        rt.settings.turn,
        capture_source=channel_backend.NO_CAPTURE,
        deployment=rt.settings,
    )

    async def actor() -> channel_backend.BackendActor:
        return await verify_backend_actor(
            rt.sessionmaker,
            tenant_id=tenant_id,
            platform_user_id=actor_user,
            settings=rt.settings,
            http_client=http_client,
        )

    verified = await actor()
    before = await service.tenant_policy(tenant_id)
    if operation == "snapshot":
        captured = TenantPolicySnapshot(
            **before.model_dump(), platform=platform, external_id=external_id
        )
        if not dry_run:
            assert output is not None
            try:
                with output.open("x", encoding="utf-8") as file:
                    file.write(captured.model_dump_json() + "\n")
            except OSError as exc:
                raise StoreError("could not create policy snapshot; no policy was changed") from exc
        console.print(captured.model_dump_json(), markup=False)
        return
    assert saved is not None
    revision = saved.revision if operation == "apply" else expected_revision
    assert revision is not None
    try:
        # `--backends default` and a snapshot taken while defaulted both go back to
        # following the deployment default.
        proposed: tuple[Provider, ...] | None = None
        change_backends = operation == "revert" or backends is not None
        if operation == "apply" and change_backends:
            proposed = (
                None
                if (backends or "").strip() == "default"
                else TypeAdapter(tuple[Provider, ...]).validate_python(
                    tuple((backends or "").split(","))
                )
            )
        elif operation == "revert":
            proposed = saved.enabled_backends if saved.explicit else None
        # `--selfhosted-models all` offers every model; a revert restores the snapshot's list.
        # Both lists are saved in one write, so a refusal keeps both as they were.
        listed: tuple[str, ...] | None | EllipsisType = ...
        if operation == "revert" and saved.selfhosted_models != before.selfhosted_models:
            listed = saved.selfhosted_models
        elif operation == "apply" and selfhosted_models is not None:
            text = selfhosted_models.strip()
            listed = None if text == "all" else tuple(text.split(","))
        if not dry_run:
            confirm_or_abort(
                console, f"{operation} backend policy for {platform}:{external_id}?", yes=yes
            )
            verified = await actor()
        result = before
        if change_backends:
            result = await service.set_tenant_allowlist(
                tenant_id, proposed, revision, verified, selfhosted_models=listed, dry_run=dry_run
            )
        elif listed is not ...:
            result = await service.set_selfhosted_models(
                tenant_id, listed, revision, verified, dry_run=dry_run
            )
    except ValidationError as exc:
        raise typer.BadParameter("invalid backend allowlist") from exc
    readback = None
    try:
        readback = await service.tenant_policy(tenant_id)
    finally:
        console.print_json(
            data={
                "operation": operation,
                "dry_run": dry_run,
                "expected_revision": revision,
                "before": before.model_dump(mode="json"),
                "result": result.model_dump(mode="json"),
                "readback": readback.model_dump(mode="json") if readback is not None else None,
            }
        )
    if (not dry_run and readback != result) or (dry_run and readback != before):
        raise StoreError("policy changed during independent readback; CAS result is in the receipt")


_VALID_PLATFORMS = ("discord", "cli", "slack", "teams")
# A Teams channel thread is its channel id plus ";messageid=<root post>".
_TEAMS_CHANNEL_ID = r"19:[^\s;]+@thread\.[a-z0-9]+(?:;messageid=[0-9]+)?"
# What a pin or isolation names: a whole team channel, never a thread or group chat.
_TEAMS_WHOLE_CHANNEL_ID = r"19:[^\s;]+@thread\.(?:tacv2|skype)"


def _validate_platform(value: str) -> Platform:
    if value in _VALID_PLATFORMS:
        return value  # type: ignore[return-value]
    raise typer.BadParameter(
        f"unsupported platform {value!r}; valid: {', '.join(_VALID_PLATFORMS)}"
    )


@tenants_app.command("list")
def tenants_list_command(
    platform: str | None = typer.Option(default=None, help="Filter by platform."),
    as_json: Annotated[bool, JSON_OPTION] = False,
) -> None:
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await tenants_list(rt=rt, console=console, platform=platform, as_json=as_json)

    run_cli(_with_defaults(), console=console)


async def tenants_list(
    *,
    rt: CliRuntime,
    console: Console,
    platform: str | None,
    as_json: bool,
) -> None:
    validated_platform: Platform | None = None
    if platform is not None:
        validated_platform = _validate_platform(platform)
    rows = await list_tenants_by_platform(rt.sessionmaker, platform=validated_platform)
    # Sort by (platform, external_id) for stable operator-readable output.
    rows = sorted(rows, key=lambda r: (r.platform, r.external_id))
    emit_rows(
        console,
        rows,
        columns=(
            "platform",
            "external_id",
            "funding_mode",
            "provision_status",
            "registered_at",
            "archived_at",
        ),
        as_json=as_json,
    )


FORCE_OPTION = typer.Option(
    "--force", help="Retire even while usage is still settling; that usage goes unbilled."
)


@tenants_app.command("delete")
def tenants_delete_command(
    platform: str,
    external_id: str,
    cascade: Annotated[
        bool, typer.Option("--cascade", help="Delete even when dependents exist.")
    ] = False,
    force: Annotated[bool, FORCE_OPTION] = False,
    yes: Annotated[bool, YES_OPTION] = False,
) -> None:
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_defaults() -> None:
        async with build_runtime(settings, role="migrate") as rt:
            await tenants_delete(
                rt=rt,
                console=console,
                platform=platform,
                external_id=external_id,
                cascade=cascade,
                yes=yes,
                force=force,
            )

    run_cli(_with_defaults(), console=console)


async def tenants_delete(
    *,
    rt: CliRuntime,
    console: Console,
    platform: str,
    external_id: str,
    cascade: bool,
    yes: bool,
    force: bool = False,
) -> None:
    validated_platform = _validate_platform(platform)
    tenant_id = derive_tenant_uuid(platform=validated_platform, workspace_id=external_id)
    review = await _warn_before_retiring(
        rt,
        console,
        tenant_id,
        platform=platform,
        external_id=external_id,
        force=force,
        kept=False,
        cascade=cascade,
    )
    confirm_or_abort(console, f"Delete tenant {platform}:{external_id}?", yes=yes)
    retirement, left = await _retire_and_clean(rt, review)
    try:
        await tenant_retirement.delete_after_retirement(
            rt.sessionmaker,
            retirement=retirement,
            review=review,
            doors=rt.settings.mcp_identity.doors,
        )
    except tenant_retirement.TenantCommitUncertainError:
        raise
    except StoreError as error:
        console.print("Retirement finished. The tenant was not deleted by this step.", markup=False)
        if isinstance(error, TenantDependentsError):
            raise StoreError(
                f"tenant has dependents (use --cascade to force): {_count_string(error.counts)}"
            ) from error
        raise

    console.print(f"✓ deleted tenant {platform}:{external_id}", style="green", markup=False)
    _report_left(console, left)
    await _report_erasure(rt, console, workspace=retirement.workspace)


def _count_string(counts: TenantDependentCounts) -> str:
    return (
        f"routines={counts.routines}, "
        f"usage_events={counts.usage_events}, "
        f"payment_events={counts.payment_events}, "
        f"tenant_ledger={counts.tenant_ledger}, "
        f"tenant_user_caps={counts.tenant_user_caps}, "
        f"agent_files={counts.agent_files}, "
        f"agent_github_grants={counts.agent_github_grants}, "
        f"tenant_config={counts.tenant_config}, "
        f"channel_config={counts.channel_config}"
    )


async def _warn_before_retiring(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    *,
    platform: str,
    external_id: str,
    force: bool,
    kept: bool,
    cascade: bool,
) -> OperatorReview:
    try:
        async with read_only_snapshot(rt.sessionmaker) as session:
            target = await read_tenant_target(session, tenant_id=tenant_id)
            if target is None:
                raise TenantMissingError(f"tenant {tenant_id} not found")
            if target.platform != platform or target.external_id != external_id:
                raise StoreError("I couldn't verify this tenant. Nothing was changed.")
            capture_workspace(target.platform, target.external_id)
            settling = await tenant_retirement_store.has_pending_settle(
                session, tenant_id=tenant_id
            )
            balance = await tenant_ledger.get_balance(session, tenant_id=tenant_id)
            counts = (
                None if kept else await get_tenant_dependent_counts(session, tenant_id=tenant_id)
            )
    except TenantMissingError:
        raise
    except Exception as error:
        if not isinstance(error, StoreError) and not is_database_io_failure(error):
            raise
        raise StoreError("I couldn't verify this tenant. Nothing was changed.") from error

    if counts is not None and counts.total:
        count_string = _count_string(counts)
        if not cascade:
            raise StoreError(f"tenant has dependents (use --cascade to force): {count_string}")
        console.print(f"blast radius for {platform}:{external_id}:", style="yellow", markup=False)
        console.print(f"  {count_string}", markup=False)
    if settling and not force:
        raise SettlePending(
            f"tenant {tenant_id} has usage waiting to settle; retry once it settles, "
            "or pass --force to go ahead and leave it unbilled"
        )
    if settling:
        console.print("usage still settling will go unbilled", style="yellow", markup=False)
    if balance:
        fate = "is kept with the retired tenant" if kept else "is lost with the tenant"
        console.print(f"balance ${balance:.2f} {fate}", style="yellow", markup=False)

    console.print(
        "This deletes the tenant's data in steps. Billing records and the balance stay."
        if kept
        else "This deletes the tenant and its data, including billing records and the balance.",
        style="yellow",
        markup=False,
    )
    warn = any(server.door.erasure is True for server in rt.settings.mcp_identity.doors)
    if not warn:
        try:
            async with read_only_snapshot(rt.sessionmaker) as session:
                warn = await has_preserved_receiver_work(session, target=target)
        except Exception:
            warn = True
    if warn:
        console.print(
            "Connected servers may also delete records belonging to the accounts removed.",
            style="yellow",
            markup=False,
        )
    return OperatorReview(
        target=target, balance=balance, counts=counts, cascade=cascade, force=force
    )


async def _retire_and_clean(
    rt: CliRuntime, review: OperatorReview
) -> tuple[Retirement, int | None]:
    tenant_id = review.target.tenant_id
    try:
        retirement = await tenant_retirement.retire_with_result(
            rt.sessionmaker,
            tenant_id=tenant_id,
            doors=rt.settings.mcp_identity.doors,
            force=review.force,
            expected=review,
        )
    except TenantDependentsError as error:
        raise StoreError(
            f"tenant has dependents (use --cascade to force): {_count_string(error.counts)}"
        ) from error
    if retirement is None:
        raise StoreError("This tenant changed during cleanup. This command stopped.")

    try:
        async with rt.sessionmaker() as session, session.begin():
            batch = await tenant_retirement_store.read_provider_batch(
                session,
                tenant_id=tenant_id,
                expected=retirement,
            )
        async with httpx.AsyncClient() as http:
            deleters = tenant_retirement.deleters(
                rt.anthropic, rt.settings, http, tenant_id, legacy_anthropic=rt.legacy_anthropic
            )
            await tenant_retirement.clean_upstream(
                rt.sessionmaker,
                tenant_id=tenant_id,
                deleters=deleters,
                expected=retirement,
                batch=batch,
            )
        async with rt.sessionmaker() as session, session.begin():
            left = await tenant_retirement_store.provider_count(
                session, expected=retirement, batch=batch
            )
    except Exception as error:
        log.warning(
            "tenant_retirement.provider_status_unavailable",
            phase="provider_cleanup",
            error_type=type(error).__name__,
        )
        return retirement, None
    return retirement, left


def _report_left(console: Console, left: int | None) -> None:
    if left is None:
        console.print(
            "I couldn't check provider cleanup. Check the tenant's cleanup queue.",
            style="yellow",
            markup=False,
        )
    elif left:
        console.print(
            f"{left} provider or host resources are still to delete; the scheduler retries them.",
            style="yellow",
            markup=False,
        )


async def _report_erasure(rt: CliRuntime, console: Console, *, workspace: str | None) -> None:
    pending = await tenant_retirement.outstanding_erasure(rt.sessionmaker, workspace=workspace)
    if pending is None:
        console.print(
            "I couldn't check connected-server deletions. "
            "Run `daimon mcp identity-erasure-pending` to review them.",
            style="yellow",
            markup=False,
        )
    elif pending:
        console.print(
            "Connected servers still owe account deletions. "
            "Run `daimon mcp identity-erasure-pending` to review them.",
            style="yellow",
            markup=False,
        )


@tenants_app.command("retire")
def tenants_retire_command(
    platform: str,
    external_id: str,
    force: Annotated[bool, FORCE_OPTION] = False,
    yes: Annotated[bool, YES_OPTION] = False,
) -> None:
    """Delete a tenant's data and keep its billing records and balance."""
    settings = load_settings()
    console = Console(highlight=False)

    async def _run() -> None:
        async with build_runtime(settings, role="migrate") as rt:
            await tenants_retire(
                rt=rt,
                console=console,
                platform=platform,
                external_id=external_id,
                yes=yes,
                force=force,
            )

    run_cli(_run(), console=console)


async def tenants_retire(
    *,
    rt: CliRuntime,
    console: Console,
    platform: str,
    external_id: str,
    yes: bool,
    force: bool = False,
) -> None:
    tenant_id = derive_tenant_uuid(platform=_validate_platform(platform), workspace_id=external_id)
    review = await _warn_before_retiring(
        rt,
        console,
        tenant_id,
        platform=platform,
        external_id=external_id,
        force=force,
        kept=True,
        cascade=False,
    )
    confirm_or_abort(console, f"Retire tenant {platform}:{external_id}?", yes=yes)
    retirement, left = await _retire_and_clean(rt, review)
    label = f"{platform}:{external_id}"
    if is_completed(review.target) and matches_retirement(review.target, retirement):
        console.print(f"✓ tenant {label} is already retired", style="green", markup=False)
    else:
        console.print(f"✓ retired tenant {label}", style="green", markup=False)
    _report_left(console, left)
    await _report_erasure(rt, console, workspace=retirement.workspace)


@tenants_app.command("leave")
def tenants_leave_command(
    platform: str,
    external_id: str,
    confirm_id: Annotated[
        str | None,
        typer.Option("--confirm-id", help="The server's id again, to confirm without being asked."),
    ] = None,
) -> None:
    """Make the bot leave a Discord server that is not on the allowed list, and archive it."""
    settings = load_settings()
    console = Console(highlight=False)

    async def _run() -> None:
        async with build_runtime(settings) as rt:
            await tenants_leave(
                rt=rt,
                console=console,
                platform=platform,
                external_id=external_id,
                confirm_id=confirm_id,
            )

    run_cli(_run(), console=console)


async def tenants_leave(
    *,
    rt: CliRuntime,
    console: Console,
    platform: str,
    external_id: str,
    confirm_id: str | None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> None:
    """Remove the bot from the server `external_id` and archive its workspace.

    Works by id. Refuses a server on the allowed list. Archives the workspace even when
    Discord says the bot is no longer in the server.
    """
    if platform != "discord":
        raise typer.BadParameter("only a Discord server can be left")
    if not is_discord_snowflake(external_id):
        raise typer.BadParameter("pass the server's id (digits), not its name")
    workspace_leave.refuse_if_allowed(AllowedWorkspaces.of(rt.settings), guild_id=external_id)
    discord_settings = rt.settings.discord
    if discord_settings is None:
        raise StoreError("DAIMON_DISCORD__BOT_TOKEN is not set. Nothing was changed.")
    token = discord_settings.bot_token
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=external_id)
    name = await workspace_leave.server_name(token, external_id, transport=transport)
    async with read_only_snapshot(rt.sessionmaker) as session:
        review = await workspace_leave.review_workspace(
            session, tenant_id=tenant_id, external_id=external_id, name=name
        )
    console.print(f"Server: {name or '(name not available)'}", markup=False)
    console.print(f"Id: {external_id}", markup=False)
    if review is None:
        console.print("Workspace record: none", markup=False)
    else:
        console.print(f"Balance: ${review.balance:.2f}", markup=False)
        console.print(f"Routines: {review.routines}", markup=False)
        last = review.last_use.strftime("%Y-%m-%d %H:%M UTC") if review.last_use else "never"
        console.print(f"Last use: {last}", markup=False)
        console.print(f"Archived: {'yes' if review.archived else 'no'}", markup=False)
    typed = confirm_id
    if typed is None:
        typed = typer.prompt("Type the server's id to confirm", default="", show_default=False)
    if typed.strip() != external_id:
        console.print("The id does not match. Nothing was changed.", markup=False)
        raise typer.Exit(code=1)
    outcome = await workspace_leave.leave_server(token, external_id, transport=transport)
    if review is not None and not review.archived:
        await set_provision_status(
            rt.sessionmaker,
            tenant_id=tenant_id,
            archive=True,
            allowed=AllowedWorkspaces.of(rt.settings),
        )
    left = "the bot left the server" if outcome == "left" else "the bot was not in the server"
    archived = "; its workspace is archived" if review is not None else ""
    console.print(f"✓ {left}{archived}", style="green", markup=False)


@tenants_app.command("funding-mode")
def tenants_funding_mode_command(platform: str, external_id: str, mode: str) -> None:
    """Set a tenant to prepaid or operator_funded; retain usage and caps."""
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings) as rt:
            await tenants_funding_mode(
                rt=rt, console=console, platform=platform, external_id=external_id, mode=mode
            )

    run_cli(_with_runtime(), console=console)


async def tenants_funding_mode(
    *, rt: CliRuntime, console: Console, platform: str, external_id: str, mode: str
) -> None:
    validated_platform = _validate_platform(platform)
    if mode not in ("prepaid", "operator_funded"):
        raise typer.BadParameter("mode must be prepaid or operator_funded")
    tenant_id = derive_tenant_uuid(platform=validated_platform, workspace_id=external_id)
    async with rt.sessionmaker() as session, session.begin():
        row = await set_funding_mode(session, tenant_id=tenant_id, funding_mode=mode)
    console.print(f"{platform}:{external_id} funding mode: {row.funding_mode}")


@tenants_app.command("turn-cap")
def tenants_turn_cap_command(platform: str, workspace_id: str, value: str) -> None:
    """Set a tenant's concurrent-turn cap, or restore the deployment default."""
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings) as rt:
            await tenants_turn_cap(
                rt=rt, console=console, platform=platform, workspace_id=workspace_id, value=value
            )

    run_cli(_with_runtime(), console=console)


async def tenants_turn_cap(
    *, rt: CliRuntime, console: Console, platform: str, workspace_id: str, value: str
) -> None:
    if value == "default":
        cap = None
    else:
        try:
            cap = int(value)
        except ValueError as exc:
            raise typer.BadParameter("turn cap must be a positive integer or default") from exc
        if cap < 1 or str(cap) != value:
            raise typer.BadParameter("turn cap must be a positive integer or default")
    tenant_id = derive_tenant_uuid(platform=_validate_platform(platform), workspace_id=workspace_id)
    async with rt.sessionmaker() as session, session.begin():
        row = await set_turn_cap(session, tenant_id=tenant_id, cap=cap)
    console.print(f"{platform}:{workspace_id} turn cap: {row.turn_cap or 'default'}")


async def _existing_tenant_id(rt: CliRuntime, *, platform: str, external_id: str) -> uuid.UUID:
    tenant_id = derive_tenant_uuid(platform=_validate_platform(platform), workspace_id=external_id)
    async with rt.sessionmaker() as session:
        if await get_tenant(session, tenant_id) is None:
            raise StoreError(f"no tenant {platform}:{external_id}")
    return tenant_id


def _usd(value: str, *, positive: bool) -> Decimal:
    try:
        amount = Decimal(value)
    except (InvalidOperation, ValueError) as exc:
        raise typer.BadParameter("usd must be a dollar amount") from exc
    if not amount.is_finite() or amount < 0 or (positive and amount == 0):
        raise typer.BadParameter(
            "usd must be a positive dollar amount" if positive else "usd must be nonnegative"
        )
    exponent = amount.as_tuple().exponent
    if isinstance(exponent, int) and exponent < -2:
        raise typer.BadParameter("usd must have at most two decimal places")
    return amount


@tenants_app.command("credit")
def tenants_credit_command(
    platform: str,
    workspace_id: str,
    usd: str,
    note: Annotated[str, typer.Option("--note", help="Operator note for this credit.")],
    request_id: Annotated[
        str | None, typer.Option("--id", help="Reuse this id to safely retry the credit.")
    ] = None,
) -> None:
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings) as rt:
            await tenants_credit(
                rt=rt,
                console=console,
                platform=platform,
                workspace_id=workspace_id,
                usd=usd,
                note=note,
                request_id=request_id,
            )

    run_cli(_with_runtime(), console=console)


async def tenants_credit(
    *,
    rt: CliRuntime,
    console: Console,
    platform: str,
    workspace_id: str,
    usd: str,
    note: str,
    request_id: str | None,
) -> None:
    amount = _usd(usd, positive=True)
    try:
        credit_note_slug(note)
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    tenant_id = await _existing_tenant_id(rt, platform=platform, external_id=workspace_id)
    async with rt.sessionmaker() as session, session.begin():
        credit = await manual_credit(
            session, tenant_id=tenant_id, amount=amount, note=note, request_id=request_id
        )
        balance = await tenant_ledger.get_balance(session, tenant_id=tenant_id)
    inserted, request_id, key = credit.inserted, credit.request_id, credit.key
    status = "credited" if inserted else "already credited"
    console.print(f"{platform}:{workspace_id} balance: ${balance:.2f} ({status})")
    console.print(f"credit id: {request_id}")
    console.print(f"idempotency key: {key}")


@tenants_app.command("cap")
def tenants_cap_command(
    platform: str,
    workspace_id: str,
    usd: str,
    user: Annotated[str | None, typer.Option("--user", help="Platform user id override.")] = None,
) -> None:
    """Set the monthly limit per member, or one person's own with --user.

    It is stored as a cap in the allowance table, so it appears under Credits.
    """
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings) as rt:
            await tenants_cap(
                rt=rt,
                console=console,
                platform=platform,
                workspace_id=workspace_id,
                usd=usd,
                user=user,
            )

    run_cli(_with_runtime(), console=console)


async def tenants_cap(
    *,
    rt: CliRuntime,
    console: Console,
    platform: str,
    workspace_id: str,
    usd: str,
    user: str | None,
) -> None:
    amount = _usd(usd, positive=False)
    tenant_id = await _existing_tenant_id(rt, platform=platform, external_id=workspace_id)
    if user == "":
        raise typer.BadParameter("user must not be empty")
    now = datetime.now(UTC)
    async with rt.sessionmaker() as session, session.begin():
        if user is None:
            await allowance_limits.set_default_limit(
                session, tenant_id=tenant_id, amount=amount, now=now
            )
        else:
            await allowance_limits.set_person_limit(
                session, tenant_id=tenant_id, platform_user_id=user, amount=amount, now=now
            )
    console.print(
        f"{platform}:{workspace_id} monthly limit for {user or 'default'}: ${amount:.2f} "
        "(a cap, also shown in the web app under Credits)"
    )


def _print_policy(
    console: Console, *, label: str, policy: TenantAccessPolicy, as_json: bool
) -> None:
    if as_json:
        exclude = (
            {"enabled_backends"}
            if policy.enabled_backends == OPEN_ACCESS_POLICY.enabled_backends
            else None
        )
        console.print_json(policy.model_dump_json(exclude=exclude))
        return
    if policy == OPEN_ACCESS_POLICY:
        console.print(f"{label} access policy: open (anyone may invoke; no rules)")
        console.print("  invoker_admin_bypass: true")
        return
    console.print(f"{label} access policy:")
    console.print(f"  internal_role_ids: {', '.join(policy.internal_role_ids) or '-'}")
    console.print(f"  team_role_ids: {', '.join(policy.team_role_ids) or '-'}")
    console.print(f"  team_room_ids: {', '.join(policy.team_room_ids) or '-'}")
    console.print(f"  invoker_role_ids: {', '.join(policy.invoker_role_ids) or '-'}")
    console.print(f"  invoker_user_ids: {', '.join(policy.invoker_user_ids) or '-'}")
    console.print(f"  invoker_admin_bypass: {str(policy.invoker_admin_bypass).lower()}")
    rules = len(policy.channel_rules) + len(policy.category_rules) + len(policy.agent_rules)
    console.print(f"  rules: {rules or '-'} (see access-policy rules)")


@tenants_app.command("audience-report")
def tenants_audience_report_command(
    platform: str,
    external_id: str,
    as_json: Annotated[bool, JSON_OPTION] = False,
) -> None:
    """Show a Discord server's stored room facts: counts and a table of rooms.

    Contained rooms are ones a person with no internal role can see (or "client" is in
    the name), unless an admin marked the room as a team room ("team by mark"); narrow
    rooms shut out three team members or more. Facts that are missing,
    incomplete or past their freshness are unknown, and unknown counts as both.
    """
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings) as rt:
            await tenants_audience_report(
                rt=rt, console=console, platform=platform, external_id=external_id, as_json=as_json
            )

    run_cli(_with_runtime(), console=console)


async def tenants_audience_report(
    *,
    rt: CliRuntime,
    console: Console,
    platform: str,
    external_id: str,
    as_json: bool,
    now: datetime | None = None,
) -> None:
    if _validate_platform(platform) != "discord":
        raise typer.BadParameter("room facts exist only for Discord")
    tenant_id = await _existing_tenant_id(rt, platform=platform, external_id=external_id)
    async with rt.sessionmaker() as session:
        status = await audience_store.read_status(
            session, tenant_id=tenant_id, now=now or datetime.now(UTC)
        )
        rooms = (
            await audience_store.list_channel_facts(session, tenant_id=tenant_id)
            if status is not None and status.usable
            else []
        )
    counts = {
        "contained": sum(room.contained for room in rooms),
        "team_by_mark": sum(room.team_by_mark for room in rooms),
        "narrow_only": sum(room.narrow and not room.contained for room in rooms),
        "open": sum(not room.contained and not room.narrow for room in rooms),
    }
    state = (
        "no facts"
        if status is None
        else "unknown (reload in progress, gateway lost or expired)"
        if not status.usable
        else "complete"
    )
    if as_json:
        console.print_json(
            data={
                "state": state,
                "generation": None if status is None else status.generation,
                **counts,
                "unknown": not (status and status.usable),
                "rooms": [
                    {
                        "channel_id": room.channel_id,
                        "parent_id": room.parent_id,
                        "contained": room.contained,
                        "narrow": room.narrow,
                        "team_by_mark": room.team_by_mark,
                    }
                    for room in rooms
                ],
            }
        )
        return
    console.print(f"{platform}:{external_id} room facts: {state}")
    if status is None or not status.usable:
        console.print("  every room is unknown: contained and narrow")
        return
    console.print(f"  generation: {status.generation}, fresh until {status.fresh_until}")
    console.print(f"  contained: {counts['contained']}")
    console.print(f"  team by mark: {counts['team_by_mark']}")
    console.print(f"  narrow only: {counts['narrow_only']}")
    console.print(f"  open: {counts['open']}")
    table = Table("channel", "parent", "contained", "narrow", "team by mark")
    for room in rooms:
        table.add_row(
            room.channel_id,
            room.parent_id or "-",
            "yes" if room.contained else "no",
            "yes" if room.narrow else "no",
            "yes" if room.team_by_mark else "no",
        )
    console.print(table)


@access_policy_app.command("get")
def tenants_access_policy_get_command(
    platform: str, external_id: str, as_json: Annotated[bool, JSON_OPTION] = False
) -> None:
    """Show a tenant's access policy. A tenant with none is open."""
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings) as rt:
            await tenants_access_policy_get(
                rt=rt, console=console, platform=platform, external_id=external_id, as_json=as_json
            )

    run_cli(_with_runtime(), console=console)


async def tenants_access_policy_get(
    *, rt: CliRuntime, console: Console, platform: str, external_id: str, as_json: bool
) -> None:
    tenant_id = await _existing_tenant_id(rt, platform=platform, external_id=external_id)
    async with rt.sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
    _print_policy(console, label=f"{platform}:{external_id}", policy=policy, as_json=as_json)


class PermissionRuleRow(BaseModel):
    """One channel, category or agent rule of a tenant's access policy."""

    kind: Literal["channel", "category", "agent"]
    id: str
    readers: ChannelReaders | None
    writers: ChannelWriters | None
    runs_in: list[str] | None
    invoker_role_ids: list[str] = Field(default_factory=list, exclude_if=lambda value: not value)
    home: str | None
    """For an agent: the channel kept to its own agents it is one of."""


def permission_rule_rows(policy: TenantAccessPolicy) -> list[PermissionRuleRow]:
    """The policy's rules, channels first (`daimon.core.permissions`)."""
    places: list[tuple[Literal["channel", "category"], dict[str, ChannelRule]]] = [
        ("channel", policy.channel_rules),
        ("category", policy.category_rules),
    ]
    rows = [
        PermissionRuleRow(
            kind=kind,
            id=place_id,
            readers=rule.readers,
            writers=rule.writers,
            runs_in=None,
            home=None,
        )
        for kind, rules in places
        for place_id, rule in sorted(rules.items())
    ]
    rows += [
        PermissionRuleRow(
            kind="agent",
            id=name,
            readers=None,
            writers=None,
            runs_in=None if rule.runs_in is None else list(rule.runs_in),
            home=agent_permissions(policy, (name,)).home,
            invoker_role_ids=list(rule.invoker_role_ids),
        )
        for name, rule in sorted(policy.agent_rules.items())
    ]
    return rows


def _print_rule_rows(console: Console, rows: list[PermissionRuleRow]) -> None:
    table = Table(show_header=True, header_style="bold")
    for column in PermissionRuleRow.model_fields:
        table.add_column(column)
    for row in rows:
        runs_in = "-" if row.runs_in is None else ", ".join(row.runs_in) or "nowhere"
        cells = (
            row.kind,
            row.id,
            row.readers,
            row.writers,
            runs_in,
            ", ".join(row.invoker_role_ids),
            row.home,
        )
        table.add_row(*(escape(cell or "-") for cell in cells))
    console.print(table)


@access_policy_app.command("rules")
def tenants_access_policy_rules_command(
    platform: str, external_id: str, as_json: Annotated[bool, JSON_OPTION] = False
) -> None:
    """Show a tenant's channel, category and agent rules.

    A channel rule says who reads it (any, inside, own) and who posts there
    (any, own, none); an agent rule says where it runs. An agent whose rule
    names a channel kept to its own agents alone is one of them: that is its
    home. Change them with `daimon channels rule set` and `daimon agents rule set`.
    """
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings) as rt:
            await tenants_access_policy_rules(
                rt=rt, console=console, platform=platform, external_id=external_id, as_json=as_json
            )

    run_cli(_with_runtime(), console=console)


async def tenants_access_policy_rules(
    *, rt: CliRuntime, console: Console, platform: str, external_id: str, as_json: bool
) -> None:
    tenant_id = await _existing_tenant_id(rt, platform=platform, external_id=external_id)
    async with rt.sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
    rows = permission_rule_rows(policy)
    if not rows and not as_json:
        console.print(f"{platform}:{external_id}: no rules; every channel and agent open")
        return
    if as_json:
        render_json(console, rows)
    else:
        _print_rule_rows(console, rows)


@access_policy_app.command("set")
def tenants_access_policy_set_command(
    platform: str,
    external_id: str,
    invoker: Annotated[
        list[str] | None,
        typer.Option(
            help=(
                "Platform user id allowed to start turns (repeatable). "
                "Admins bypass the lists only while invoker_admin_bypass is on."
            )
        ),
    ] = None,
    invoker_role: Annotated[
        list[str] | None,
        typer.Option(
            help="Discord role id allowed to start turns (repeatable). Replaces the role list."
        ),
    ] = None,
    internal_role: Annotated[
        list[str] | None,
        typer.Option(
            help=(
                "Operator-only: internal Discord role id (repeatable). "
                "Replaces internal roles for outsider visibility checks."
            )
        ),
    ] = None,
    clear_internal_roles: Annotated[
        bool,
        typer.Option(
            help="Operator-only: clear internal roles; outsider checks then ask you to name them."
        ),
    ] = False,
    team_role: Annotated[
        list[str] | None,
        typer.Option(
            help=(
                "Operator-only: team Discord role id (repeatable), each also an internal role. "
                "Replaces team roles. A room that shuts out three team members is narrow."
            )
        ),
    ] = None,
    clear_team_roles: Annotated[
        bool, typer.Option(help="Operator-only: clear team roles.")
    ] = False,
    clear_invoker_roles: Annotated[
        bool, typer.Option("--clear-invoker-roles", help="Clear the Discord invoker role list.")
    ] = False,
    invoker_admin_bypass: Annotated[
        bool | None,
        typer.Option(
            "--invoker-admin-bypass/--no-invoker-admin-bypass",
            help="Allow server admins to bypass the invoker user/role lists.",
        ),
    ] = None,
    drop_agent_rules: Annotated[
        bool,
        typer.Option(
            "--drop-agent-rules",
            help="Let --clear drop agent rules too, leaving those agents running anywhere.",
        ),
    ] = False,
    drop_selfhosted_models: Annotated[
        bool,
        typer.Option(
            "--drop-selfhosted-models",
            help="Let --clear drop the self-hosted model allowlist too, allowing every model.",
        ),
    ] = False,
    clear: Annotated[
        bool,
        typer.Option(
            "--clear",
            help="Operator-only: remove the whole policy, including internal roles and every rule.",
        ),
    ] = False,
    as_json: Annotated[bool, JSON_OPTION] = False,
) -> None:
    """Deployment-operator command: set access policy using deployment DB/config access.

    All flags, including --internal-role, --clear-internal-roles and --clear,
    use the operator trust boundary; no Discord identity or platform-admin
    attestation is checked. Server admins use the in-product Permissions panel.

    --invoker replaces the stored list.
    Rules are set with `daimon channels rule set` and `daimon agents rule set`.
    --clear drops the whole policy, rules included; with agent rules stored it
    needs --drop-agent-rules, since those agents would then run anywhere, and with
    a self-hosted model allowlist --drop-selfhosted-models, since every model is
    then allowed.
    """
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings) as rt:
            await tenants_access_policy_set(
                rt=rt,
                console=console,
                platform=platform,
                external_id=external_id,
                invoker=invoker,
                invoker_role=invoker_role,
                internal_role=internal_role,
                clear_internal_roles=clear_internal_roles,
                team_role=team_role,
                clear_team_roles=clear_team_roles,
                clear_invoker_roles=clear_invoker_roles,
                invoker_admin_bypass=invoker_admin_bypass,
                drop_agent_rules=drop_agent_rules,
                drop_selfhosted_models=drop_selfhosted_models,
                clear=clear,
                as_json=as_json,
            )

    run_cli(_with_runtime(), console=console)


def _parse_invokers(values: list[str], *, platform: str) -> tuple[str, ...]:
    if not values:
        raise typer.BadParameter("invoker_user_ids: pass at least one non-empty id")
    try:
        return parse_invokers(values, platform=platform)
    except SettingRefused as exc:
        raise typer.BadParameter(f"invoker_user_ids: {exc}") from exc


async def tenants_access_policy_set(
    *,
    rt: CliRuntime,
    console: Console,
    platform: str,
    external_id: str,
    invoker: list[str] | None = None,
    invoker_role: list[str] | None = None,
    clear_invoker_roles: bool = False,
    internal_role: list[str] | None = None,
    clear_internal_roles: bool = False,
    team_role: list[str] | None = None,
    clear_team_roles: bool = False,
    invoker_admin_bypass: bool | None = None,
    drop_agent_rules: bool = False,
    drop_selfhosted_models: bool = False,
    clear: bool = False,
    as_json: bool = False,
) -> None:
    validated_platform = _validate_platform(platform)
    changes: dict[str, object] = {}
    if internal_role is not None and clear_internal_roles:
        raise typer.BadParameter("--internal-role cannot be combined with --clear-internal-roles")
    if internal_role is not None or clear_internal_roles:
        if validated_platform != "discord":
            raise typer.BadParameter("internal_role_ids are supported only for Discord")
        roles = tuple(value.strip() for value in (internal_role or []))
        if any(not is_discord_snowflake(value) or value == external_id for value in roles):
            raise typer.BadParameter(
                "internal_role_ids: expected Discord snowflakes excluding @everyone (guild id)"
            )
        changes["internal_role_ids"] = tuple(dict.fromkeys(roles))
    if team_role is not None and clear_team_roles:
        raise typer.BadParameter("--team-role cannot be combined with --clear-team-roles")
    if team_role is not None or clear_team_roles:
        if validated_platform != "discord":
            raise typer.BadParameter("team_role_ids are supported only for Discord")
        team = tuple(value.strip() for value in (team_role or []))
        if any(not is_discord_snowflake(value) or value == external_id for value in team):
            raise typer.BadParameter(
                "team_role_ids: expected Discord snowflakes excluding @everyone (guild id)"
            )
        changes["team_role_ids"] = tuple(dict.fromkeys(team))
    if invoker_role is not None and clear_invoker_roles:
        raise typer.BadParameter("--invoker-role cannot be combined with --clear-invoker-roles")
    if invoker_role is not None:
        if validated_platform != "discord":
            raise typer.BadParameter("invoker_role_ids are supported only for Discord")
        roles = tuple(value.strip() for value in invoker_role)
        if any(not is_discord_snowflake(value) or value == external_id for value in roles):
            raise typer.BadParameter(
                "invoker_role_ids: expected Discord snowflakes excluding @everyone (guild id)"
            )
        changes["invoker_role_ids"] = tuple(dict.fromkeys(roles))
    if clear_invoker_roles:
        changes["invoker_role_ids"] = ()
    if invoker is not None:
        changes["invoker_user_ids"] = _parse_invokers(invoker, platform=validated_platform)
    if invoker_admin_bypass is not None:
        changes["invoker_admin_bypass"] = invoker_admin_bypass
    if drop_agent_rules and not clear:
        raise typer.BadParameter("--drop-agent-rules only applies to --clear")
    if drop_selfhosted_models and not clear:
        raise typer.BadParameter("--drop-selfhosted-models only applies to --clear")
    if clear and changes:
        raise typer.BadParameter("--clear can't be combined with other policy flags")
    if not clear and not changes:
        raise typer.BadParameter("nothing to set: pass a policy flag or --clear")

    label = f"{platform}:{external_id}"
    tenant_id = await _existing_tenant_id(rt, platform=platform, external_id=external_id)
    dropped: list[str] = []
    lifted = False
    async with policy_write_transaction(rt.sessionmaker, tenant_id=tenant_id) as session:
        await lock_policy_writes_exclusive(session, tenant_id=tenant_id)
        await lock_access_policy(session, tenant_id=tenant_id)
        if clear:
            try:
                current = await load_access_policy(session, tenant_id=tenant_id)
                if (
                    current.approvals != "inherit"
                    or current.agent_approvals
                    or any(rule.approvals != "inherit" for rule in current.channel_rules.values())
                ):
                    raise typer.BadParameter(
                        "clear approval overrides first with `daimon features set approvals "
                        "default --reason ...` (add --agent NAME, --channel ID or --thread ID "
                        "for those levels; a deleted agent is cleared by its id); each change "
                        "is audited. Nothing was changed."
                    )
                if current.team_room_ids:
                    raise typer.BadParameter(
                        "clear the team rooms first with `daimon channels team-room clear "
                        f"{external_id} --all`; each change is recorded. Nothing was changed."
                    )
                dropped = sorted(current.agent_rules)
            except AccessPolicyUnreadable:
                # --clear is the way out of an unreadable row, but the row may
                # hold agent rules nobody can list: ask all the same.
                if not drop_agent_rules:
                    raise typer.BadParameter(
                        "the stored policy can't be read, so its agent rules can't be listed; "
                        "pass --drop-agent-rules with --clear to drop it anyway. Nothing was "
                        "changed."
                    ) from None
            if dropped and not drop_agent_rules:
                raise typer.BadParameter(
                    f"--clear would drop every agent rule and leave {', '.join(dropped)} "
                    "running anywhere. Pass --drop-agent-rules to clear them too. Nothing "
                    "was changed."
                )
            allowlist = await selfhosted_allowlist(session, tenant_id=tenant_id)
            if allowlist is not None and not drop_selfhosted_models:
                raise typer.BadParameter(
                    "--clear would drop the self-hosted model allowlist "
                    f"({', '.join(allowlist) or 'no models'}) and allow every model. Pass "
                    "--drop-selfhosted-models to clear it too. Nothing was changed."
                )
            try:
                lifted = (await load_access_policy(session, tenant_id=tenant_id)).backends_explicit
            except AccessPolicyUnreadable:
                lifted = False  # --clear is the way out of an unreadable row
            await clear_access_policy(session, tenant_id=tenant_id)
            policy = OPEN_ACCESS_POLICY
        else:
            # An unreadable stored row raises here rather than being overwritten
            # blind; --clear is the way out of that state.
            current = await load_access_policy(session, tenant_id=tenant_id)
            try:
                policy = TenantAccessPolicy.model_validate(current.model_dump() | changes)
            except ValidationError as exc:
                message = "; ".join(str(error["msg"]) for error in exc.errors())
                raise typer.BadParameter(f"{message}. Nothing was changed.") from None
            await set_access_policy(session, tenant_id=tenant_id, policy=policy)
    _print_policy(console, label=label, policy=policy, as_json=as_json)
    if not as_json:
        if lifted:
            console.print(
                "  its saved provider list was cleared too: it now uses every provider "
                "this install has a key for"
            )
        for name in dropped:
            console.print(f"  {name} has no rule now (runs anywhere)")
