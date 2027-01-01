from __future__ import annotations

import asyncio
import dataclasses
import json
from pathlib import Path
from typing import Annotated

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.flags import JSON_OPTION
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.config import load_settings
from daimon.core.defaults.apply import apply_defaults, rename_selfhosted_defaults
from daimon.core.defaults.owned import NoKeyedProvider, keyless_model
from daimon.core.defaults.provisioning import verify_tenant_defaults
from daimon.core.defaults.report import ApplyReport, ResourceOutcome, classify_verification
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.tenants import list_tenants_by_platform
from rich.console import Console
from rich.table import Table
from rich.text import Text

defaults_app = typer.Typer(help="System defaults reconciliation.")


def _outcome_dict(o: ResourceOutcome) -> dict[str, str | None]:
    d = dataclasses.asdict(o)
    d["action"] = o.action.value
    # Only skill imports set `refusal`; keep the operator JSON as it was.
    if d["refusal"] is None:
        del d["refusal"]
    return d


def _format_report_json(console: Console, report: ApplyReport) -> None:
    payload = {
        "agents": [_outcome_dict(o) for o in report.agents],
        "environments": [_outcome_dict(o) for o in report.environments],
        "skills": [_outcome_dict(o) for o in report.skills],
        "system_config": [_outcome_dict(o) for o in report.system_config],
    }
    console.print(json.dumps(payload), soft_wrap=True, highlight=False, markup=False)


def _format_report_table(console: Console, report: ApplyReport) -> None:
    table = Table(show_header=True, header_style="bold")
    for column in ("kind", "name", "action", "anthropic_id", "error"):
        table.add_column(column)
    for bucket in (report.agents, report.environments, report.skills, report.system_config):
        for o in bucket:
            table.add_row(
                o.kind, Text(o.name), o.action.value, o.anthropic_id or "", Text(o.error or "")
            )
    console.print(table)
    counts: dict[str, int] = {}
    for o in (
        *report.agents,
        *report.environments,
        *report.skills,
        *report.system_config,
    ):
        counts[o.action.value] = counts.get(o.action.value, 0) + 1
    console.print("  ".join(f"{n} {k}" for k, n in sorted(counts.items())))


@defaults_app.command("apply")
def defaults_apply_command(
    dry_run: Annotated[bool, typer.Option("--dry-run")] = False,
    as_json: Annotated[bool, JSON_OPTION] = False,
    defaults_root: Annotated[Path, typer.Option("--defaults-root")] = Path("defaults"),
) -> None:
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await defaults_apply(
                rt=rt,
                console=console,
                dry_run=dry_run,
                as_json=as_json,
                defaults_root=defaults_root,
            )

    asyncio.run(_with_defaults())


async def defaults_apply(
    *,
    rt: CliRuntime,
    console: Console,
    dry_run: bool,
    as_json: bool,
    defaults_root: Path,
) -> None:
    client = None if rt.settings.anthropic.api_key is None else rt.anthropic
    local = {derive_tenant_uuid(platform="cli", workspace_id="local")}
    nothing_runs = None
    if client is None:
        try:
            await keyless_model(rt.sessionmaker, next(iter(local)))
        except NoKeyedProvider as error:
            nothing_runs = str(error)
    if nothing_runs is not None:
        console.print(f"defaults apply: skipped. {nothing_runs}")
        # Self-hosted records need only Postgres, so they still move.
        report = await rename_selfhosted_defaults(
            rt.sessionmaker, None, defaults_root, dry_run=dry_run, only_tenant_ids=local
        )
    else:
        public_url = (
            str(rt.settings.mcp.public_url) if rt.settings.mcp.public_url is not None else None
        )
        # Apply goes first: it renames cli:local itself, after its pre-flight and
        # spec checks, so a failure there leaves every self-hosted record untouched.
        report = await apply_defaults(
            rt.sessionmaker,
            rt.anthropic,
            defaults_root,
            dry_run=dry_run,
            public_url=public_url,
            settings=rt.settings,
        )
    # Other tenants' renames are reported but never fail the boot: one tenant's
    # error must not stop every container from starting.
    failed = report.is_failure()
    others = await rename_selfhosted_defaults(
        rt.sessionmaker, client, defaults_root, dry_run=dry_run, skip_tenant_ids=local
    )
    for outcome in others.agents:
        report.add(outcome)
    if as_json:
        _format_report_json(console, report)
    else:
        _format_report_table(console, report)
    if failed:
        raise typer.Exit(code=1)


@dataclasses.dataclass(frozen=True)
class _TenantVerification:
    """One tenant's classification from a dry-run verify pass."""

    platform: str
    external_id: str
    status: str
    changed: tuple[dict[str, str], ...]
    warning: bool = False


def _tenant_label(*, platform: str, external_id: str) -> str:
    return f"{platform}:{external_id}"


def _format_verify_table(
    console: Console, results: list[_TenantVerification], *, awaiting_reseed: int
) -> None:
    for v in results:
        label = _tenant_label(platform=v.platform, external_id=v.external_id)
        if v.status == "in_sync":
            console.print(f"{label}: in sync", markup=False)
        elif v.status == "diverged":
            names = ", ".join(f"{c['kind']}:{c['name']}" for c in v.changed)
            suffix = " [warning: designated QA tenant]" if v.warning else ""
            console.print(f"{label}: diverged ({names}){suffix}", markup=False)
        else:
            suffix = " [warning: designated QA tenant]" if v.warning else ""
            console.print(
                f"{label}: unverifiable — could not compare against the shipped spec{suffix}",
                markup=False,
            )
    console.print(
        f"{awaiting_reseed} tenant(s) skipped as awaiting re-seed (pending or failed "
        "provisioning, not a spec divergence)"
    )


def _format_verify_json(
    console: Console, results: list[_TenantVerification], *, awaiting_reseed: int
) -> None:
    payload = {
        "tenants": [
            {
                "platform": v.platform,
                "external_id": v.external_id,
                "status": v.status,
                "changed": list(v.changed),
                "warning": v.warning,
            }
            for v in results
        ],
        "awaiting_reseed": awaiting_reseed,
        "ok": all(v.status == "in_sync" or v.warning for v in results),
    }
    console.print(json.dumps(payload), soft_wrap=True, highlight=False, markup=False)


@defaults_app.command(
    "verify",
    help="Verify every ready install's live resources match the shipped defaults.",
)
def defaults_verify_command(
    as_json: Annotated[bool, JSON_OPTION] = False,
    defaults_root: Annotated[Path, typer.Option("--defaults-root")] = Path("defaults"),
    warn_tenant: Annotated[
        list[str] | None,
        typer.Option(
            "--warn-tenant",
            help="Warn on this QA tenant's drift or unreadable comparison (platform:external_id).",
        ),
    ] = None,
) -> None:
    """Walk every ready install and confirm its live resources already match the
    shipped defaults tree, without writing anything.

    Each tenant is dry-run reconciled against `defaults_root`; an all-skipped
    result means that tenant's resources already match what would be seeded,
    exactly as a real reconcile would report. Exits nonzero if any tenant has
    drifted from the shipped spec, or if any tenant's comparison could not be
    made at all, except explicitly selected QA tenants whose failures are
    reported as warnings.
    """
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await defaults_verify(
                rt=rt,
                console=console,
                as_json=as_json,
                defaults_root=defaults_root,
                warn_tenants=warn_tenant,
            )

    run_cli(_with_defaults(), console=console)


async def defaults_verify(
    *,
    rt: CliRuntime,
    console: Console,
    as_json: bool,
    defaults_root: Path,
    warn_tenants: list[str] | None = None,
) -> None:
    public_url = str(rt.settings.mcp.public_url) if rt.settings.mcp.public_url is not None else None
    tenants = await list_tenants_by_platform(rt.sessionmaker)
    ready_tenants = {
        _tenant_label(platform=t.platform, external_id=t.external_id)
        for t in tenants
        if t.archived_at is None and t.platform != "cli" and t.provision_status == "ready"
    }
    selected = set(warn_tenants or ())
    invalid = selected - ready_tenants
    if invalid:
        console.print(f"Invalid --warn-tenant (not a ready install): {', '.join(sorted(invalid))}")
        raise typer.Exit(code=2)

    results: list[_TenantVerification] = []
    awaiting_reseed = 0
    for tenant in tenants:
        if tenant.archived_at is not None:
            continue
        if tenant.platform == "cli":
            # cli:local is reconciled by `defaults apply` with account_id=None;
            # verify_tenant_defaults always derives a non-None account id from
            # the tenant, so its fingerprint can never match. It is not a real
            # install, just the local bootstrap row every deployment creates.
            continue
        if tenant.provision_status != "ready":
            # Pending/failed tenants are the boot sweep's job to re-seed, not a
            # propagation bug — counting them as diverged would make an unrelated
            # provisioning problem look like a shipped-spec/live-state mismatch.
            awaiting_reseed += 1
            continue
        # Sequential, deliberately: this runs in a deploy step against a provider
        # with rate limits, and the ready-tenant count here is small enough that
        # parallelizing would only add provider-side contention risk for no gain.
        report = await verify_tenant_defaults(
            rt.anthropic,
            rt.sessionmaker,
            defaults_root,
            tenant_id=tenant.id,
            public_url=public_url,
            settings=rt.settings,
        )
        outcome = classify_verification(report)
        results.append(
            _TenantVerification(
                platform=tenant.platform,
                external_id=tenant.external_id,
                status=outcome.status,
                changed=tuple({"kind": c.kind, "name": c.name} for c in outcome.changed),
                warning=(
                    outcome.status != "in_sync"
                    and _tenant_label(platform=tenant.platform, external_id=tenant.external_id)
                    in selected
                ),
            )
        )

    if as_json:
        _format_verify_json(console, results, awaiting_reseed=awaiting_reseed)
    else:
        _format_verify_table(console, results, awaiting_reseed=awaiting_reseed)

    failing = [v for v in results if v.status != "in_sync" and not v.warning]
    warnings = sum(v.warning for v in results)
    if not as_json:
        if failing:
            console.print(
                f"verify: FAILED — {len(failing)}/{len(results)} ready tenant(s) diverged "
                "or unverifiable"
            )
        else:
            console.print(
                f"verify: OK — {len(results)} ready tenant(s) checked, "
                f"{warnings} QA warning(s), {awaiting_reseed} awaiting re-seed"
            )
    if failing:
        raise typer.Exit(code=1)
