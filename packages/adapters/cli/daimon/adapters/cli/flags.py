"""Shared Typer options so --json / --yes / --trace help text stays uniform."""

from __future__ import annotations

import click
import typer
from typer.core import TyperGroup

JSON_OPTION = typer.Option(..., "--json", help="Emit JSON instead of a table.")
YES_OPTION = typer.Option(..., "--yes", "-y", help="Skip the confirmation prompt.")
TRACE_OPTION = typer.Option(..., "--trace", help="Verbose event output (chat only).")
TENANT_OPTION = typer.Option(
    ..., "--tenant", help="Operate on this tenant uuid instead of the local CLI tenant."
)
GUILD_OPTION = typer.Option(
    ...,
    "--guild",
    help="Operate on the tenant for this Discord guild id instead of the local CLI tenant.",
)

_TENANT_FLAGS = ("--tenant", "--guild")


def move_tenant(args: list[str], *, front: bool) -> list[str]:
    """`args` with `--tenant`/`--guild` and their values moved to the front (the group's
    own option) or the end (the subcommand's), so either place parses."""
    split = args.index("--") if "--" in args else len(args)
    moved: list[str] = []
    rest: list[str] = []
    i = 0
    while i < split:
        if args[i] in _TENANT_FLAGS and i + 1 < split:
            moved += args[i : i + 2]
            i += 2
            continue
        (moved if args[i].startswith(tuple(f"{f}=" for f in _TENANT_FLAGS)) else rest).append(
            args[i]
        )
        i += 1
    return (moved + rest if front else rest + moved) + args[split:]


class TenantLast(TyperGroup):
    """A group whose subcommands take `--tenant`, also accepted before the subcommand."""

    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        return super().parse_args(ctx, move_tenant(args, front=False))
