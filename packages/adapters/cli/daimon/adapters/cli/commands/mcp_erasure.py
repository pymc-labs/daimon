"""Inspect and acknowledge outstanding account erasure requests."""

from __future__ import annotations

import json
import sys
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Never
from uuid import UUID

import click
import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.prompt import confirm_or_abort
from daimon.core.config import load_settings
from daimon.core.db import build_engine, read_only_snapshot
from daimon.core.door_registration import erasure_destination
from daimon.core.errors import StoreError
from daimon.core.stores import erasure_work
from daimon.core.stores.erasure_work import ErasureWorkRow
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from daimon.core.config import Settings

_REFUSALS = {
    "acknowledged": "This request was already acknowledged. Nothing was changed.",
    "live": "This account still exists. No erasure request was closed.",
    "missing": "No outstanding erasure request has that ID. Nothing was changed.",
    "changed": "This request changed. Review it again before acknowledging it.",
}
_READ_FAILED = "I couldn't read this erasure request. Please try again."
_WRITE_UNCERTAIN = (
    "I couldn't confirm the acknowledgement. Check the request again before retrying."
)


@asynccontextmanager
async def _database() -> AsyncIterator[tuple[Settings, async_sessionmaker[AsyncSession]]]:
    settings = load_settings()
    engine = build_engine(
        str(settings.database.url),
        pool_size=settings.database.pool_size,
        max_overflow=settings.database.max_overflow,
        pool_timeout=settings.database.pool_timeout,
        role="app",
        apply_role_timeouts=settings.database.apply_role_timeouts,
    )
    try:
        yield settings, async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


def _escape(value: str) -> str:
    escaped = json.dumps(value, ensure_ascii=False)[1:-1]
    return "".join(
        character if character.isprintable() else json.dumps(character, ensure_ascii=True)[1:-1]
        for character in escaped
    )


def _display(settings: Settings, work: ErasureWorkRow) -> str:
    registration = erasure_destination(settings, work=work)
    if registration == "registration_missing":
        status = "The receiver is no longer registered."
    elif registration == "registration_conflict":
        status = "The receiver's registration conflicts with another destination."
    else:
        status = "Daimon will retry automatically."
    operation = (
        "Waiting for preview." if work.op == "preview" else "Waiting for erase confirmation."
    )
    return (
        f"Request {work.request_id}\n"
        f"Workspace {_escape(work.workspace)}\n"
        f"Server {_escape(work.server)}\n"
        f"Issuer {_escape(work.issuer)}\n"
        f"Origin {_escape(work.origin)}\n"
        f"{operation} {status}"
    )


def _fail(message: str) -> Never:
    typer.echo(message, err=True)
    raise typer.Exit(code=1) from None


async def _pending() -> None:
    blocks: list[str] = []
    try:
        async with _database() as (settings, sessions), read_only_snapshot(sessions) as session:
            for request_id in await erasure_work.pending_ids(session):
                work = await erasure_work.get_pending(session, request_id=request_id)
                if not isinstance(work, ErasureWorkRow):
                    raise StoreError("An outstanding erasure request could not be read.")
                blocks.append(_display(settings, work))
    except Exception:
        # A partial snapshot must never be shown as the complete list.
        _fail("I couldn't read all outstanding erasure requests. Please try again.")
    typer.echo(
        "\n\n".join(blocks) if blocks else "No account erasures are waiting for a connected server."
    )


async def _acknowledge(request_id: UUID, *, console: Console) -> None:
    writing = False
    try:
        async with _database() as (settings, sessions):
            async with sessions() as session:
                work = await erasure_work.get_pending(session, request_id=request_id)
            if not isinstance(work, ErasureWorkRow):
                _fail(_REFUSALS[work])

            typer.echo(_display(settings, work))
            if not sys.stdin.isatty():
                _fail("Acknowledgement requires an interactive terminal. Nothing was changed.")

            server = _escape(work.server)
            confirm_or_abort(
                console,
                f'"{server}" has not confirmed deletion of this account\'s records. '
                "Close this request without confirmation?",
                yes=False,
            )
            writing = True
            async with sessions() as session:
                acknowledgement = await erasure_work.acknowledge(
                    session, work=work, local_user=settings.cli.local_user
                )
                if acknowledgement == "recorded":
                    await session.commit()
    except (click.ClickException, click.Abort, click.exceptions.Exit):
        raise
    except Exception:
        # A commit or cleanup error can occur after PostgreSQL records the acknowledgement.
        _fail(_WRITE_UNCERTAIN if writing else _READ_FAILED)

    if acknowledgement != "recorded":
        _fail(_REFUSALS[acknowledgement])
    typer.echo(
        f'Recorded the acknowledgement for "{server}". '
        "Deletion at that receiver remains unconfirmed."
    )


def register_erasure_commands(app: typer.Typer) -> None:
    @app.command("identity-erasure-pending")
    def identity_erasure_pending_command() -> None:  # pyright: ignore[reportUnusedFunction]
        """List outstanding erasure requests for connected servers."""
        console = Console(highlight=False, color_system=None)
        run_cli(_pending(), console=console)

    @app.command("identity-erasure-acknowledge")
    def identity_erasure_acknowledge_command(  # pyright: ignore[reportUnusedFunction]
        request_id: UUID,
    ) -> None:
        """Close one request without confirmation of deletion."""
        console = Console(highlight=False, color_system=None)
        run_cli(_acknowledge(request_id, console=console), console=console)
