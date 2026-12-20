"""Per-turn inputs in the tool home: uploaded files, the keys file, git access, checkouts."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import asdict
from pathlib import Path
from secrets import token_hex
from typing import cast

from mux.drivers.selfhosted.wire import FilePart, Part, TextPart, TurnRequest, TurnSecrets
from pydantic import BaseModel, ValidationError

from .credentials import redact
from .errors import HarnessError
from .isolation import tool_identity
from .relay import MAX_VIDEO_BYTES, MAX_VIDEOS
from .repository_forward import RepositoryForwarder
from .runtime import TurnContext, Video, disk_limit, disk_note, tool_env

# Shorter keys-file values are too common to redact without mangling ordinary text.
REDACTED_VALUE_MIN = 8
#: A turn's repository tokens, in the service's own session directory, for its continuation.
TOKENS_FILE = "repository-tokens.json"
#: A parked turn's clips, beside its tokens, for a continuation after a restart.
CLIPS_FILE = "clips.json"


class SetupReply(BaseModel):
    saved: list[str]
    failed: list[str]
    keys_file: str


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


def keep_json(path: Path, payload: object) -> None:
    """Write `payload` where only the service reads it, whole or not at all: a crash in
    the write leaves the old file."""
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(f"{path.name}.tmp")
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW
    with os.fdopen(os.open(temporary, flags, 0o600), "w") as output:
        json.dump(payload, output)
        output.flush()
        os.fsync(output.fileno())
    os.replace(temporary, path)


def drop_json(path: Path) -> None:
    """Remove a file `keep_json` kept, and the temporary a crash in its write left."""
    path.unlink(missing_ok=True)
    path.with_name(f"{path.name}.tmp").unlink(missing_ok=True)


def keep_tokens(context: TurnContext, tokens: dict[str, str]) -> None:
    """Keep the tokens where only the service reads them; no tokens remove the file."""
    assert context.state_dir is not None
    path = context.state_dir / TOKENS_FILE
    if not tokens:
        drop_json(path)
        return
    keep_json(path, tokens)


def kept_tokens(context: TurnContext) -> dict[str, str]:
    assert context.state_dir is not None
    try:
        with os.fdopen(
            os.open(context.state_dir / TOKENS_FILE, os.O_RDONLY | os.O_NOFOLLOW)
        ) as source:
            return json.load(source)
    except FileNotFoundError:
        return {}


def keep_clips(state_dir: Path, turn_id: str, videos: Mapping[str, Video]) -> None:
    """Keep a parked turn's clips where only the service reads them, as the journal holds
    markers, never bytes: its continuation binds them again (`kept_clips`). No clips remove
    the file."""
    path = state_dir / CLIPS_FILE
    if not videos:
        drop_json(path)
        return
    clips = {marker: asdict(video) for marker, video in videos.items()}
    keep_json(path, {"turn_id": turn_id, "videos": clips})


def kept_clips(state_dir: Path, turn_id: str) -> dict[str, Video]:
    """The clips `keep_clips` kept for `turn_id`; none when the file is missing, left by a
    turn that ended in a crash, or damaged (the continuation then runs without them)."""
    try:
        with os.fdopen(os.open(state_dir / CLIPS_FILE, os.O_RDONLY | os.O_NOFOLLOW)) as source:
            kept = json.load(source)
        if kept["turn_id"] != turn_id:
            return {}
        return {marker: Video(**video) for marker, video in kept["videos"].items()}
    except (FileNotFoundError, ValueError, KeyError, TypeError, AttributeError):
        return {}


async def prepare_workspace(context: TurnContext, forwarder: RepositoryForwarder) -> TurnRequest:
    """Write the turn's inputs as the tool identity and return the request the loop runs.

    The loop's request holds no secrets and no file parts; a note says where the files and
    checkouts are and which clones failed, and a clip to watch leaves its marker (`watched`).
    A failed clone does not fail the turn. Repository tokens stay with the service: git
    reaches those repositories through `forwarder`.
    """
    request = context.request
    secrets = request.secrets or TurnSecrets()
    keep_tokens(context, secrets.repository_tokens)
    reply = await setup(
        context,
        {
            "files": files(request.input),
            "keys_file": secrets.keys_file,
            "forward": await forwarder.grant(request.turn_id, secrets.repository_tokens),
            "repositories": [
                {"url": repo.url, "path": repo.path, "ref": repo.ref}
                for repo in request.repositories
            ],
        },
        SetupReply,
    )
    parts = watched(context, request.input)
    if note := setup_note(request, reply.saved, reply.failed):
        parts.append(TextPart(text=cast(str, redact(note, context.credentials))))
    return request.model_copy(update={"input": parts, "secrets": None})


async def save_input_files(context: TurnContext, parts: list[Part]) -> list[Part]:
    """Save a steer input's files to `~/uploads` as for a turn; a note replaces the parts."""
    if not (uploads := files(parts)):
        return parts
    reply = await setup(context, {"files": uploads}, SetupReply)
    note = setup_note(None, reply.saved, [])
    return [*watched(context, parts), TextPart(text=cast(str, redact(note, context.credentials)))]


def watched(context: TurnContext, parts: list[Part]) -> list[Part]:
    """`parts` without file parts, each video to watch replaced by its marker, its clip bound to
    the turn first under a fresh nonce: the relay shows the clip with the message holding the
    marker (`relay.with_videos`), so no marker the model wrote before can match. Every file part
    is saved; a clip past the turn's caps is only saved, and later turns, which hold no bytes,
    read a marker as the saved file."""
    kept: list[Part] = []
    for part in parts:
        if not isinstance(part, FilePart):
            kept.append(part)
            continue
        if not (part.watch and part.media_type.startswith("video/")):
            continue
        size, held = len(part.decoded()), context.videos.values()
        if len(held) >= MAX_VIDEOS or sum(video.size for video in held) + size > MAX_VIDEO_BYTES:
            continue
        marker = f"[video {part.filename} #{token_hex(6)}]"
        context.videos[marker] = Video(part.media_type, part.data_b64, size)
        kept.append(TextPart(text=marker))
    return kept


async def resume_workspace(context: TurnContext, forwarder: RepositoryForwarder) -> dict[str, str]:
    """Give a continued turn its first run's repository access again, and return its
    redaction set, read back from what that run kept: the journal holds no secret."""
    tokens = kept_tokens(context)
    forward = await forwarder.grant(context.request.turn_id, tokens)
    stored = await setup(context, {"files": [], "forward": forward, "read": True}, SetupReply)
    return secret_values(
        TurnSecrets.model_construct(keys_file=stored.keys_file, repository_tokens=tokens)
    )


def files(parts: list[Part]) -> list[list[str]]:
    return [[part.filename, part.data_b64] for part in parts if isinstance(part, FilePart)]


async def setup[Reply: BaseModel](
    context: TurnContext, payload: dict[str, object], reply: type[Reply]
) -> Reply:
    """Run `workspace_exec.py` as the tool identity; nothing it read is ever reported.

    It runs under a command's disk watch. Over the limit, files sent are refused.
    """
    limit = disk_limit()
    start = await context.disk_usage(limit)
    if start >= limit and payload.get("files"):
        message = f"Files sent with this message were not saved. {disk_note(start, limit)}"
        raise HarnessError("workspace_setup_failed", message)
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
    # Its own small files (keys, git config) never stop it, even over the limit.
    watch = asyncio.create_task(context.watch_disk(start + (1 << 20), limit, process.pid))
    exchange = asyncio.create_task(process.communicate(json.dumps(payload).encode()))
    try:
        await asyncio.wait((watch, exchange), return_when=asyncio.FIRST_COMPLETED)
        stopped = None if exchange.done() else watch.result()
    finally:
        watch.cancel()
        exchange.cancel()
        if process.returncode is None:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            await process.wait()
        context.process_groups.discard(process.pid)
        if payload.get("files") or payload.get("repositories"):
            context.disk_used = None  # the next command counts what setup wrote
    if stopped is not None:
        raise HarnessError("workspace_setup_failed", f"Workspace setup was stopped. {stopped}")
    output, _ = exchange.result()
    try:
        if process.returncode != 0:
            raise ValueError("workspace setup failed")
        return reply.model_validate_json(output)
    except (ValueError, ValidationError):
        raise HarnessError("workspace_setup_failed", "Workspace setup failed") from None
