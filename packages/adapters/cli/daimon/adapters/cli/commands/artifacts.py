"""Operator tools for artifact pages: bring in pages exported by another system, and lock
a page for its named readers."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

import typer
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.artifact_pages import access
from daimon.core.artifact_pages.importing import Bundle, LockReaderIn
from daimon.core.artifact_pages.model import ArtifactError
from daimon.core.config import load_settings
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.features.deployment import in_workspace
from daimon.core.features.registry import FEATURES
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.stores import artifact_pages, workflows
from daimon.core.stores.artifact_import import ImportTarget, PageReport, import_page
from daimon.core.stores.domain import LockReader, LockWriter, PageLock
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.tenants import get_tenant
from pydantic import TypeAdapter, ValidationError

artifacts_app = typer.Typer(help="Operator tools for artifact pages.", no_args_is_help=True)

# One page with twenty full versions is about 40 MB of HTML.
_MAX_FILE_BYTES = 64 * 1024 * 1024


def _files(directory: Path) -> list[Path]:
    found = sorted(directory.glob("*.json"))
    if not found:
        raise typer.BadParameter(f"No .json page files in {directory}")
    return found


def _read(path: Path) -> Bundle:
    if path.stat().st_size > _MAX_FILE_BYTES:
        raise typer.BadParameter(f"{path.name} is over {_MAX_FILE_BYTES >> 20} MiB")
    try:
        return Bundle.model_validate_json(path.read_bytes())
    except ValidationError as exc:
        # Locations and messages only: an error never repeats the file's content.
        problems = "; ".join(
            f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}" for e in exc.errors()[:5]
        )
        raise typer.BadParameter(f"{path.name}: {problems}") from exc


def _line(report: PageReport) -> list[str]:
    lines = [report.slug.ljust(40) + f" {report.action}"]
    if report.action in ("create", "replace"):
        lines[0] += (
            f" members={report.members} visitors={report.visitors} dropped={report.dropped}"
            f" watches={report.watches} orphans_ended={report.orphans_ended}"
        )
    lines += [f"  warning: {w}" for w in report.warnings]
    lines += [f"  refused: {p}" for p in report.problems]
    return lines


@artifacts_app.command("import")
def import_command(
    directory: Annotated[Path, typer.Argument(help="Folder of page files, one JSON file each")],
    tenant: Annotated[uuid.UUID, typer.Option("--tenant", help="The workspace to import into")],
    agent: Annotated[str, typer.Option("--agent", help="Name of the agent the pages belong to")],
    apply: Annotated[
        bool, typer.Option("--apply", help="Write the pages; without it nothing is kept")
    ] = False,
) -> None:
    """Import pages exported as version 1 bundles ("Import pages" in the imports guide).

    Without --apply, the same work runs in a transaction that is rolled back, and prints
    for each page what would happen and what would not work here. Each page commits on its
    own with --apply. A rerun replaces a page imported from the same address in place and
    refuses any other name or id that is taken. Prints counts, never HTML, data or links.
    """
    # Each file is read once: what was checked here is what is imported.
    bundles = {path: _read(path) for path in _files(directory)}
    for path, bundle in bundles.items():
        if apply and bundle.provisional:
            typer.echo(f"{path.name} is provisional: re-export with --apply first", err=True)
            raise typer.Exit(1)
    slugs = frozenset(b.page.slug for b in bundles.values())
    guilds = {b.guild_id for b in bundles.values()}

    async def run() -> int:
        async with build_runtime(load_settings(), role="migrate") as runtime:
            target = await _target(runtime, tenant, agent, guilds, slugs)
            now = datetime.now(UTC)
            reports: list[PageReport] = []
            if apply:
                for bundle in bundles.values():
                    async with runtime.sessionmaker.begin() as db:
                        reports.append(await import_page(db, bundle.page, target, now=now))
            else:
                async with runtime.sessionmaker() as db, db.begin() as transaction:
                    for bundle in bundles.values():
                        async with db.begin_nested():
                            reports.append(await import_page(db, bundle.page, target, now=now))
                    await transaction.rollback()
        for report in reports:
            for line in _line(report):
                typer.echo(line)
        counts = {k: sum(1 for r in reports if r.action == k) for k in _ACTIONS}
        typer.echo("pages " + " ".join(f"{k}={n}" for k, n in counts.items()))
        if not apply:
            typer.echo("Dry run: nothing was written. Add --apply to import.")
        return 1 if counts["refused"] else 0

    raise typer.Exit(asyncio.run(run()))


_ACTIONS = ("create", "replace", "refused")


def _writer(value: str | None) -> LockWriter | None:
    if value is None or value == "none":
        return None
    workflow, _, version = value.partition("@")
    try:
        return LockWriter(workflow_id=uuid.UUID(workflow), version=int(version))
    except ValueError as exc:
        raise typer.BadParameter("--writer is <workflow id>@<version> or none") from exc


@artifacts_app.command("lock")
def lock_command(
    slug: Annotated[str, typer.Argument(help="The page's name")],
    tenant: Annotated[uuid.UUID, typer.Option("--tenant", help="The page's workspace")],
    readers: Annotated[
        Path, typer.Option("--readers", help="JSON file: [{email, google_sub, discord_id}]")
    ],
    until: Annotated[
        str,
        typer.Option(
            "--until",
            help="When the page expires and its writer stops (ISO 8601; UTC if no offset)",
        ),
    ],
    writer: Annotated[
        str | None,
        typer.Option("--writer", help="<workflow id>@<version> whose live runs write, or none"),
    ] = None,
) -> None:
    """Lock a page for its named readers ("Lock a page" in the imports guide).

    Locking again replaces the lock; without --writer it keeps the writer it had.
    """
    try:
        named = TypeAdapter(list[LockReaderIn]).validate_json(readers.read_bytes())
    except ValidationError as exc:
        raise typer.BadParameter(f"{readers.name}: {exc.errors()[0]['msg']}") from exc
    try:
        stamp = datetime.fromisoformat(until)
    except ValueError as exc:
        raise typer.BadParameter(f"--until {until!r} is not an ISO 8601 date and time") from exc
    ends = stamp if stamp.tzinfo is not None else stamp.replace(tzinfo=UTC)

    async def run() -> None:
        async with build_runtime(load_settings()) as runtime, runtime.sessionmaker.begin() as db:
            row = await get_tenant(db, tenant)
            if row is None or row.platform != "discord":
                raise typer.BadParameter(f"{tenant} is not a Discord server")
            page = await artifact_pages.get_by_slug(
                db, tenant_id=tenant, slug=slug, for_update=True
            )
            if page is None:
                raise typer.BadParameter(f"No page {slug!r} in {tenant}")
            pinned = page.lock.writer if writer is None and page.lock else _writer(writer)
            if pinned is not None:
                version = await workflows.get_version(
                    db, tenant_id=tenant, workflow_id=pinned.workflow_id, number=pinned.version
                )
                if version is None or not access.sealed_private(version.spec):
                    raise typer.BadParameter(
                        "The writer is a published version, sealed and private"
                    )
            accounts = [
                await get_or_create_platform_principal(
                    db, tenant_id=tenant, platform="discord", external_id=r.discord_id
                )
                for r in named
            ]
            if pinned is not None:
                flow = await workflows.get_workflow(
                    db, tenant_id=tenant, workflow_id=pinned.workflow_id
                )
                managers = {page.owner_account_id, *page.editors}
                if flow is None or flow.owner_account_id not in managers & {
                    a.account_id for a in accounts
                }:
                    raise typer.BadParameter(
                        "The writer's owner must be a reader who owns or edits the page"
                    )
            lock = PageLock(
                readers=tuple(
                    LockReader(
                        email=r.email.lower(),
                        google_sub=r.google_sub,
                        discord_id=r.discord_id,
                        account_id=a.account_id,
                    )
                    for r, a in zip(named, accounts, strict=True)
                ),
                until=ends,
                version=page.current_version,
                writer=pinned,
            )
            try:
                await artifact_pages.set_lock(db, page, lock, now=datetime.now(UTC))
            except ArtifactError as exc:
                raise typer.BadParameter(str(exc)) from exc
        typer.echo(f"Locked {slug} for {len(named)} readers until {ends.isoformat()}")

    asyncio.run(run())


@artifacts_app.command("unlock")
def unlock_command(
    slug: Annotated[str, typer.Argument(help="The page's name")],
    tenant: Annotated[uuid.UUID, typer.Option("--tenant", help="The page's workspace")],
) -> None:
    """Remove a page's lock; it keeps its expiry, people and data."""

    async def run() -> None:
        async with build_runtime(load_settings()) as runtime, runtime.sessionmaker.begin() as db:
            page = await artifact_pages.get_by_slug(
                db, tenant_id=tenant, slug=slug, for_update=True
            )
            if page is None or page.lock is None:
                raise typer.BadParameter(f"No locked page {slug!r} in {tenant}")
            await artifact_pages.set_lock(db, page, None, now=datetime.now(UTC))
        typer.echo(f"Unlocked {slug}")

    asyncio.run(run())


async def _target(
    runtime: CliRuntime,
    tenant_id: uuid.UUID,
    agent_name: str,
    guilds: set[str],
    slugs: frozenset[str],
) -> ImportTarget:
    """The tenant, its agent and the deployment's page rules; each must match the files."""
    async with runtime.sessionmaker() as db:
        tenant = await get_tenant(db, tenant_id)
    if tenant is None or tenant.platform != "discord" or tenant.archived_at is not None:
        raise typer.BadParameter(f"{tenant_id} is not a live Discord server")
    if not in_workspace(FEATURES["artifacts"], runtime.settings, tenant_id):
        raise typer.BadParameter(
            f"{tenant_id} has no artifacts: DAIMON_ARTIFACT_PAGES__WORKSPACES leaves it out"
        )
    if guilds != {tenant.external_id}:
        raise typer.BadParameter(
            f"The files are for server {', '.join(sorted(guilds))}, not {tenant.external_id}"
        )
    agent = await find_agent_by_daimon_tag(
        runtime.anthropic, tenant_id=tenant_id, name=agent_name, records=runtime.sessionmaker
    )
    if agent is None:
        raise typer.BadParameter(f"No agent {agent_name!r} in this workspace")
    # Off, the agent's pages would be offline and its page watches never fire.
    place = FeaturePlace(tenant_id, "web", agent_id=agent.id)
    found = await resolve_features(
        runtime.sessionmaker, runtime.settings, place, keys=("artifacts",), server_setup=False
    )
    if not found.get("artifacts").on:
        raise typer.BadParameter(
            f"Artifacts are off for {agent_name!r}. Turn them on first: daimon features set "
            f"artifacts on --agent {agent_name} --tenant {tenant_id}"
        )
    settings = runtime.settings
    web = settings.web
    return ImportTarget(
        tenant_id=tenant_id,
        agent_id=agent.id,
        agent_name=agent_name,
        limits=settings.artifact_pages,
        crypto_keys=tuple(k.get_secret_value() for k in settings.crypto.keys),
        asset_hosts=() if web is None else web.artifact_asset_hosts,
        content_host=web is not None and web.artifact_content_url is not None,
        known_slugs=slugs,
    )
