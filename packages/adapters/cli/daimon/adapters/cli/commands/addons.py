"""Operator commands for add-ons: which families this image declares, and each workspace's
bindings of a family's connection to its endpoint.

An add-on is product code, installed by the operator when the image is built. `check` lists
what the image declares and every add-on the loader refuses, with its reason. It cannot say
which families the MCP server offers: the server also leaves out a family whose tool takes a
name it has registered (`daimon.core.features.addon_catalogue.accepted`), and this command
has no server's names. `bind` checks the family is declared and its settings pass the
family's model before it writes; a binding holds no secret.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Annotated

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.core.config import load_settings
from daimon.core.db import build_engine, build_session_factory
from daimon.core.errors import DaimonError
from daimon.core.extend import FamilyDecl, Loaded, installed
from daimon.core.ids import Platform, TenantId
from daimon.core.stores.addon_bindings import (
    OperatorBinding,
    binding_settings,
    list_bindings,
    remove_binding,
    set_binding,
    setting_names,
    settings_row,
)
from daimon.core.stores.tenants import find_tenant
from pydantic import JsonValue
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

addons_app = typer.Typer(help="Add-ons this image declares, and each workspace's bindings of them.")

_PlatformArg = Annotated[Platform, typer.Argument(help="discord, slack, teams, web or cli.")]
_ExternalArg = Annotated[
    str, typer.Argument(help="The chat app's id of the workspace, such as a Discord server id.")
]
_ConnectionArg = Annotated[
    str, typer.Argument(help="The connection the workspace's file names for the family.")
]


class AddonCommandRefused(DaimonError):
    """An add-on command that cannot act; the message says why and what to do."""


@dataclass(frozen=True, slots=True)
class BindRequest:
    """One `daimon addons bind`."""

    family: str
    platform: Platform
    external_id: str
    connection: str
    settings: Sequence[str] = ()
    """`key=value`, as typed."""


@dataclass(frozen=True, slots=True)
class CheckedBind:
    """A bind request the installed family accepted, ready to write."""

    request: BindRequest
    family: str
    """The family's key."""
    settings: dict[str, JsonValue]
    """The values the family's model read."""


@dataclass(frozen=True, slots=True)
class Workspace:
    """A workspace named on the command line."""

    platform: Platform
    external_id: str


#: Said under the families: what `check` cannot see.
SERVER_DECIDES = (
    "The server leaves out a family whose tool takes a name Daimon has, and logs it as "
    "addon_family_refused."
)


def _check_lines(loaded: Loaded) -> list[str]:
    """What `daimon addons check` prints: each family declared, then each refusal."""
    if not loaded.families:
        lines = ["No add-on families declared."]
    else:
        lines = ["Declared add-on families:"]
        lines += [f"  {_family_line(family)}" for family in loaded.families]
        lines.append(SERVER_DECIDES)
    if loaded.refusals:
        lines.append("Refused add-ons:")
        lines += [f"  {refusal.source}: {refusal.why}" for refusal in loaded.refusals]
    return lines


def _family_line(family: FamilyDecl) -> str:
    tools = ", ".join(tool.name for tool in family.tools)
    return f"{family.key} ({family.title}, provider {family.provider}): {tools}"


def checked(request: BindRequest, loaded: Loaded) -> CheckedBind:
    """The request with the installed family and the values its model read; refused otherwise.

    It reads no setting and no database, so a mistyped command fails first.
    """
    family = next((f for f in loaded.families if f.key == request.family), None)
    if family is None:
        have = ", ".join(f.key for f in loaded.families) or "none"
        raise AddonCommandRefused(
            f"{request.family} is not an installed add-on family (installed: {have}). "
            "Run: daimon addons check",
        )
    if not request.connection.strip():
        raise AddonCommandRefused("name the connection to bind")
    settings = settings_row(binding_settings(family, _settings(request.settings)))
    return CheckedBind(request, family.key, settings)


async def bind(
    sessions: async_sessionmaker[AsyncSession], ready: CheckedBind, *, set_by: str
) -> OperatorBinding:
    """Write the checked binding in the request's workspace, replacing the one it had."""
    request = ready.request
    async with sessions.begin() as session:
        tenant_id = await _tenant(session, request.platform, request.external_id)
        binding = OperatorBinding(tenant_id, request.connection, ready.family, ready.settings)
        await set_binding(session, binding, set_by=set_by)
    return binding


async def unbind(
    sessions: async_sessionmaker[AsyncSession], workspace: Workspace, connection: str
) -> bool:
    """Remove the workspace's binding of the connection; False when it had none."""
    async with sessions.begin() as session:
        tenant_id = await _tenant(session, workspace.platform, workspace.external_id)
        return await remove_binding(session, tenant_id, connection)


async def binding_lines(
    sessions: async_sessionmaker[AsyncSession], workspace: Workspace, loaded: Loaded
) -> list[str]:
    """What `daimon addons bindings` prints."""
    async with sessions() as session:
        tenant_id = await _tenant(session, workspace.platform, workspace.external_id)
        bindings = await list_bindings(session, tenant_id)
    if not bindings:
        return ["No add-on bindings in this workspace."]
    families = {family.key: family for family in loaded.families}
    return [_binding_line(binding, families.get(binding.family)) for binding in bindings]


def _binding_line(binding: OperatorBinding, family: FamilyDecl | None) -> str:
    """A setting's value is shown only when the installed family's model declares it."""
    names = sorted(binding.settings)
    if family is None:
        listed = f" settings {', '.join(names)}" if names else ""
        return f"{binding.connection}: {binding.family} (family not installed){listed}"
    declared = setting_names(family)
    shown = [
        f"{name}={_shown(binding.settings[name])}" if name in declared else name for name in names
    ]
    return " ".join([f"{binding.connection}: {binding.family}", *shown])


def _shown(value: JsonValue) -> str:
    return value if isinstance(value, str) else json.dumps(value)


def _settings(pairs: Sequence[str]) -> dict[str, str]:
    settings: dict[str, str] = {}
    for pair in pairs:
        key, sep, value = pair.partition("=")
        if not sep or not key.strip():
            raise AddonCommandRefused(
                f"--set takes a setting's name, '=' and its value, not {pair!r}"
            )
        if key.strip() in settings:
            raise AddonCommandRefused(f"--set {key.strip()} is given twice")
        settings[key.strip()] = value
    return settings


async def _tenant(session: AsyncSession, platform: Platform, external_id: str) -> TenantId:
    tenant = await find_tenant(session, platform, external_id)
    if tenant is None:
        raise AddonCommandRefused(
            f"no {platform} workspace {external_id} here. Run: daimon tenants list",
        )
    return TenantId(tenant.id)


@asynccontextmanager
async def _database() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    settings = load_settings()
    engine = build_engine(str(settings.database.url))
    try:
        yield build_session_factory(engine)
    finally:
        await engine.dispose()


@addons_app.command("check")
def check_command() -> None:
    """List the add-on families this image declares, and every refusal with its reason.

    Exits 1 when any add-on is refused.
    """
    raise typer.Exit(code=check(installed()))


def check(loaded: Loaded) -> int:
    """Print what `check` reports; 1 when any add-on is refused, else 0."""
    for line in _check_lines(loaded):
        typer.echo(line)
    return 1 if loaded.refusals else 0


@addons_app.command("bind")
def bind_command(
    family: Annotated[str, typer.Argument(help="The family's key, as `check` lists it.")],
    platform: _PlatformArg,
    external_id: _ExternalArg,
    connection: _ConnectionArg,
    settings: Annotated[
        list[str] | None,
        typer.Option("--set", help="A setting the family takes, as key=value; repeat for more."),
    ] = None,
) -> None:
    """Bind a workspace's connection to an installed family, replacing its binding."""
    request = BindRequest(family, platform, external_id, connection, tuple(settings or ()))

    async def run() -> None:
        ready = checked(request, installed())
        operator = load_settings().cli.local_user
        async with _database() as sessions:
            await bind(sessions, ready, set_by=operator)
        typer.echo(f"Bound {connection} to {family} in {platform} workspace {external_id}.")

    run_cli(run(), console=Console(stderr=True))


@addons_app.command("unbind")
def unbind_command(
    platform: _PlatformArg, external_id: _ExternalArg, connection: _ConnectionArg
) -> None:
    """Remove a workspace's binding of a connection."""

    async def run() -> None:
        async with _database() as sessions:
            removed = await unbind(sessions, Workspace(platform, external_id), connection)
        typer.echo(f"Unbound {connection}." if removed else f"{connection} was not bound.")

    run_cli(run(), console=Console(stderr=True))


@addons_app.command("bindings")
def bindings_command(platform: _PlatformArg, external_id: _ExternalArg) -> None:
    """List a workspace's bindings: connection, family and settings."""

    async def run() -> None:
        async with _database() as sessions:
            workspace = Workspace(platform, external_id)
            for line in await binding_lines(sessions, workspace, installed()):
                typer.echo(line)

    run_cli(run(), console=Console(stderr=True))
