"""`daimon cutover recorder import`: hand the meeting recorder's sign-ins over from the source
system at the switch (`daimon.core.recorder_handover`). Registered under `daimon cutover`.

The file is read from a path, or standard input with `-`, never from an argument or the
environment, and is not copied or kept. Nothing from it is printed.
"""

from __future__ import annotations

import sys
import uuid
from pathlib import Path
from typing import Annotated

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import build_runtime
from daimon.core import recorder_handover
from daimon.core.config import load_settings
from rich.console import Console

recorder_app = typer.Typer(
    help="Hand the meeting recorder's sign-ins over from the source system.",
    no_args_is_help=True,
)

_FILE_HELP = (
    "The sign-ins file, or - to read it from standard input: a JSON object with workspace "
    "(the workspace's sign-in and its webhook_secret) and people (each person's sign-in), "
    "each with access_token, refresh_token, client_id, token_url (the recorder's sign-in "
    "address) and expires_at (ISO 8601 with a time zone). Never pass a secret on the "
    "command line."
)


def _read(file: str) -> recorder_handover.HandOver:
    try:
        text = sys.stdin.read() if file == "-" else Path(file).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        raise typer.BadParameter("the file can't be read.", param_hint="--file") from None
    try:
        return recorder_handover.loads(text)
    except recorder_handover.FileError as exc:
        raise typer.BadParameter(str(exc), param_hint="--file") from None


@recorder_app.command("import")
def import_command(
    tenant: Annotated[uuid.UUID, typer.Option("--tenant", help="The workspace.")],
    file: Annotated[str, typer.Option("--file", help=_FILE_HELP)],
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Check the file and say what a run would do; send nothing."),
    ] = False,
) -> None:
    """Save the workspace's recorder sign-in, with its webhook signing secret, and each
    person's own, matched by the email the recorder gives for it to the one person here with
    that linked email. Unmatched sign-ins are listed by their place in the file and saved
    nowhere.

    Run it only once the source system has stopped renewing these sign-ins: the recorder
    refuses a refresh token sent twice, so two holders renewing the same sign-in lock each
    other out. Run the real import within minutes of the export: a person's sign-in whose
    access token has ended can't be read, and is skipped with nothing sent.

    Each person's sign-in is read once at the recorder to learn whose it is. A refresh token
    is sent only for a person's sign-in that is due, after it is saved, through the
    claim-first renewal the meetings copy uses; the copy renews the workspace's when it is
    due. When the recorder asks to wait, the run stops and lists the rest as not tried. Safe
    to run again: the same sign-in already saved, a newer one, or one being renewed is left as
    it is. Exits 1 when any sign-in in the file is not saved at the end.
    """
    given = _read(file)
    settings = load_settings()

    async def go() -> None:
        async with build_runtime(settings) as rt:
            console = Console(highlight=False)

            def say(line: str) -> None:
                console.print(line, markup=False, emoji=False, soft_wrap=True)

            code = await recorder_handover.run(
                rt.sessionmaker, say, tenant_id=tenant, given=given, dry_run=dry_run
            )
            if code:
                raise typer.Exit(code)

    run_cli(go(), console=Console(stderr=True, highlight=False))


__all__ = ["recorder_app"]
