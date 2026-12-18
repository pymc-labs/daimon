"""Per-turn inputs in the tool home: uploaded files, the keys file, git credentials, checkouts."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from contextlib import suppress
from pathlib import Path
from typing import cast

from mux.drivers.selfhosted.wire import FilePart, Part, TextPart, TurnRequest, TurnSecrets
from pydantic import BaseModel, ValidationError

from .credentials import redact
from .errors import HarnessError
from .isolation import tool_identity
from .runtime import TurnContext, tool_env

# Shorter keys-file values are too common to redact without mangling ordinary text.
REDACTED_VALUE_MIN = 8


class SetupReply(BaseModel):
    saved: list[str]
    failed: list[str]


class StoredSecrets(BaseModel):
    keys_file: str
    tokens: dict[str, str]


def secret_values(secrets: TurnSecrets | None) -> dict[str, str]:
    """The turn's redaction set: repository tokens and each keys-file value of 8+ characters."""
    if secrets is None:
        return {}
    values = {f"repository:{url}": token for url, token in secrets.repository_tokens.items()}
    for number, line in enumerate((secrets.keys_file or "").splitlines()):
        name, separator, value = line.strip().removeprefix("export ").partition("=")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        if separator and not name.startswith("#") and len(value) >= REDACTED_VALUE_MIN:
            values[f"keys_file:{number}"] = value
    return values


def setup_note(request: TurnRequest | None, saved: list[str], failed: list[str]) -> str:
    """Where a turn's files and checkouts are; with no request, a steer input's files."""
    repositories = request.repositories if request else []
    lines: list[str] = []
    if saved:
        lines.append(f"Files sent with this message: {', '.join('~/' + path for path in saved)}.")
    if request and request.secrets and request.secrets.keys_file is not None:
        lines.append("The keys file /mnt/session/uploads/.env is ~/.daimon/.env here.")
    if checkouts := [repo.path for repo in repositories if repo.path not in failed]:
        lines.append(f"Repository checkouts: {', '.join('~/' + path for path in checkouts)}.")
    lines += [
        f"Could not clone {repo.url} into ~/{repo.path}."
        for repo in repositories
        if repo.path in failed
    ]
    if not lines:
        return ""
    return "\n".join(["~ is your home directory; file tools take these paths without ~/.", *lines])


async def prepare_workspace(context: TurnContext) -> TurnRequest:
    """Write the turn's inputs as the tool identity and return the request the loop runs.

    The loop's request holds no secrets and no file parts; a note says where the files and
    checkouts are and which clones failed. A failed clone does not fail the turn.
    """
    request = context.request
    secrets = request.secrets or TurnSecrets()
    reply = await setup(
        context,
        {
            "files": files(request.input),
            "keys_file": secrets.keys_file,
            "tokens": secrets.repository_tokens,
            "repositories": [
                {"url": repo.url, "path": repo.path, "ref": repo.ref}
                for repo in request.repositories
            ],
        },
        SetupReply,
    )
    parts = [part for part in request.input if not isinstance(part, FilePart)]
    if note := setup_note(request, reply.saved, reply.failed):
        parts.append(TextPart(text=cast(str, redact(note, context.credentials))))
    return request.model_copy(update={"input": parts, "secrets": None})


async def save_input_files(context: TurnContext, parts: list[Part]) -> list[Part]:
    """Save a steer input's files to `~/uploads` as for a turn; a note replaces the parts."""
    if not (uploads := files(parts)):
        return parts
    reply = await setup(context, {"files": uploads}, SetupReply)
    note = setup_note(None, reply.saved, [])
    return [
        *(part for part in parts if not isinstance(part, FilePart)),
        TextPart(text=cast(str, redact(note, context.credentials))),
    ]


async def stored_secret_values(context: TurnContext) -> dict[str, str]:
    """A continued turn's redaction set, read back from the keys file and git credentials its
    first run wrote: the journal holds neither."""
    stored = await setup(context, {"read": True}, StoredSecrets)
    return secret_values(
        TurnSecrets.model_construct(keys_file=stored.keys_file, repository_tokens=stored.tokens)
    )


def files(parts: list[Part]) -> list[list[str]]:
    return [[part.filename, part.data_b64] for part in parts if isinstance(part, FilePart)]


async def setup[Reply: BaseModel](
    context: TurnContext, payload: dict[str, object], reply: type[Reply]
) -> Reply:
    """Run `workspace_exec.py` as the tool identity; nothing it read is ever reported."""
    uid, gid, groups = tool_identity(context.home, context.tool_uid)
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-I",
        str(Path(__file__).with_name("workspace_exec.py")),
        str(context.work),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        user=uid,
        group=gid,
        extra_groups=groups,
        cwd=context.home,  # the service cannot enter the tool-owned work directory
        start_new_session=True,
        env={
            **tool_env(),  # a clone reaches the network only through the pool's proxy
            "PATH": "/usr/bin:/bin",
            "HOME": str(context.work),
            "LANG": "C.UTF-8",
            "GIT_TERMINAL_PROMPT": "0",
        },
    )
    context.process_groups.add(process.pid)
    try:
        output, _ = await process.communicate(json.dumps(payload).encode())
    finally:
        if process.returncode is None:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            await process.wait()
        context.process_groups.discard(process.pid)
    try:
        if process.returncode != 0:
            raise ValueError("workspace setup failed")
        return reply.model_validate_json(output)
    except (ValueError, ValidationError):
        raise HarnessError("workspace_setup_failed", "Workspace setup failed") from None
