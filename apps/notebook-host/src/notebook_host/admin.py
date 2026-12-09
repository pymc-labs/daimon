"""Admin + health routes for notebook-host.

Every publication of a name gets a generation (``generations_store``), and the
host can take back exactly one of them, keep what that did until Daimon
acknowledges it, and say what became of any generation
(``formal/notebook_undo``).
"""

from __future__ import annotations

import asyncio
import errno
import hmac
import os
import secrets
import stat
import subprocess
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, Protocol
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from pydantic import BaseModel

from notebook_host import generations_store
from notebook_host.blogs_store import (
    BlogRecord,
    load_blogs,
    register_blog,
    unregister_blog,
)
from notebook_host.capability import CapabilityClaims, verify_token
from notebook_host.config import Settings
from notebook_host.consumed_store import burn_jti
from notebook_host.files import write_private_file
from notebook_host.jail import (
    JailUnavailableError,
    SlugPaths,
    UidPoolExhaustedError,
    UidStillInUseError,
    ensure_slug_jail,
    get_slug_paths,
    kill_uid_processes,
    load_uid_registry,
    remove_path,
    remove_slug_tree,
    remove_uid_files,
    resolve_jail_uid,
    write_file_nofollow,
)
from notebook_host.lazy_spawn import sweep_once
from notebook_host.lifecycle import (
    NotebookProcess,
    ValidationResult,
    allocate_port,
    kill,
    new_access_token,
    origin_label_for,
    safe_attachment_name,
    safe_slug,
    wait_for_port,
)
from notebook_host.pids_store import record_from_process, save_pids


class Spawner(Protocol):
    def __call__(
        self,
        slug: str,
        paths: SlugPaths,
        port: int,
        *,
        access_token: str,
        mode: Literal["edit", "run"] = "edit",
        jail_uid: int | None = None,
    ) -> subprocess.Popen[bytes]: ...


class Validator(Protocol):
    def __call__(
        self, slug: str, paths: SlugPaths, *, jail_uid: int | None = None
    ) -> ValidationResult: ...


@dataclass
class AdminState:
    settings: Settings
    processes: dict[str, NotebookProcess]
    spawner: Spawner
    # Pre-publish execution check. None disables it (the source is served
    # without first confirming its cells run). Wired to a real validator in
    # `create_app` when `settings.validate_on_publish` is set.
    validator: Validator | None = None
    # Serialises concurrent PUTs to the same slug. Without it, two PUTs can
    # interleave kill/allocate/spawn and orphan the loser's subprocess.
    slug_locks: dict[str, asyncio.Lock] = field(default_factory=dict[str, asyncio.Lock])

    def make_process(
        self,
        slug: str,
        port: int,
        proc: subprocess.Popen[bytes],
        *,
        access_token: str,
        mode: Literal["edit", "run"] = "edit",
        generation: str = "",
    ) -> NotebookProcess:
        """A tracked process. A read-only one is registered (``NotebookProcess.registered``):
        recorded in ``blogs.json``, started on a visit and stopped when idle."""
        public_url_base = self.settings.public_url_base
        if self.settings.origin_base is not None:
            label = origin_label_for(access_token)
            public_url_base = f"{self.settings.origin_scheme}://{label}.{self.settings.origin_base}"
        return NotebookProcess(
            slug=slug,
            port=port,
            process=proc,
            public_host=self.settings.public_host,
            host_port=self.settings.host_port,
            public_url_base=public_url_base,
            mode=mode,
            registered=mode == "run",
            access_token=access_token,
            generation=generation,
        )

    def access_token_for(self, slug: str, mode: Literal["edit", "run"]) -> str:
        """The slug's existing token, so re-publishing keeps its link; else a new one.

        A token is only reused in the mode it was issued for: switching a slug
        between the read-only app and the editor mints a new one, so holders of
        a read-only link never become editors and an editor link stops working
        once the slug is read-only. A live process's token wins, then a
        registered notebook's persisted one (registered notebooks are always
        read-only). Deleting or reaping a slug drops both, so its next publish
        gets a fresh token and every old link stops working.
        """
        existing = self.processes.get(slug)
        if existing is not None:
            if existing.access_token and existing.mode == mode:
                return existing.access_token
            return new_access_token()
        record = load_blogs(self.settings.resolved_blogs_file).get(slug)
        if record is not None and record.access_token and mode == "run":
            return record.access_token
        return new_access_token()

    def lock_for(self, slug: str) -> asyncio.Lock:
        lock = self.slug_locks.get(slug)
        if lock is None:
            lock = asyncio.Lock()
            self.slug_locks[slug] = lock
        return lock

    def snapshot_pids(self) -> None:
        records = {
            slug: record_from_process(slug, np.process.pid, np.port, np.started_at)
            for slug, np in self.processes.items()
        }
        save_pids(self.settings.resolved_pids_file, records)


class WriteRequest(BaseModel):
    source: str
    # The marimo code editor instead of the read-only app. Refused unless the
    # host's ``allow_editable`` is on.
    editable: bool = False
    # How long to keep a read-only notebook, as the upload token's
    # ``notebook_ttl_seconds``. Ignored for the editor.
    ttl_seconds: int | None = None
    # The tenant publishing it, recorded so the notebook can be deleted with
    # the rest of that tenant's (``DELETE /admin/tenants/{id}/notebooks``).
    tenant: UUID | None = None


TAKEN_BACK = "this upload link was taken back"
DATA_TAKEN_BACK = "the notebook this data file belongs to was taken back"

GenerationState = Literal["live", "published", "uploading", "unused", "not_published", "unknown"]
"""What became of one generation, as the state route says it. ``live``: the
record or the editor's process names it. ``published``: it went live, and is
no longer. ``uploading``: its upload is let in and not finished. ``unused``:
its link was not used and has not expired. ``not_published``: it never went
live and never will. ``unknown``: the host no longer keeps its history."""


class TakeBackRequest(BaseModel):
    """The publication to take back, and its link's expiry: Daimon knows both
    from the link it made, so it can ask before the link was ever used."""

    generation: str
    exp: int


class TakeBackAnswer(BaseModel):
    slug: str
    generation: str
    result: generations_store.TakeBackResult
    # Another notebook is at the name: a newer publication, or an admin's.
    other_live: bool


class AcknowledgeAnswer(BaseModel):
    slug: str
    generation: str
    acknowledged: bool


class GenerationAnswer(BaseModel):
    slug: str
    generation: str
    state: GenerationState
    # The kept result of a take-back of this generation, until acknowledged.
    taken_back: generations_store.TakeBackResult | None


@dataclass(frozen=True, slots=True)
class Publication:
    """One publication of a name, as a route asks for it."""

    generation: str
    mode: Literal["edit", "run"]
    permanent: bool = False
    ttl_seconds: int | None = None
    tenant: str | None = None
    # Made through an upload link, whose record in ``generations.json`` is
    # settled ``committed`` at the commit point. An admin route has no link.
    from_link: bool = False


def _admin_generation() -> str:
    """A generation for a publication through an admin route, which has no link.

    The prefix keeps it apart from every upload link's ``jti``, so a take-back
    of a link's generation can never match an admin's notebook.
    """
    return f"admin-{secrets.token_urlsafe(9)}"


def _now_s() -> int:
    return int(datetime.now(UTC).timestamp())


def _register_read_only(
    state: AdminState,
    np: NotebookProcess,
    *,
    permanent: bool,
    ttl_seconds: int | None,
    tenant: str | None = None,
) -> float | None:
    """Record a just-published read-only notebook; returns its ``expires_at``.

    ``ttl_seconds`` None or <= 0 means the host's ``subprocess_ttl_seconds``,
    and any value is clamped to ``max_notebook_ttl_seconds``. Re-publishing
    a slug restarts its lifetime from now, except that a blog stays a blog:
    re-uploading one without ``permanent`` must not quietly schedule it for
    deletion. Deleting it is the way back to a scratch notebook. A re-publish
    that names no tenant keeps the one already recorded.
    """
    path = state.settings.resolved_blogs_file
    existing = load_blogs(path).get(np.slug)
    expires_at: float | None
    if permanent or (existing is not None and existing.expires_at is None):
        expires_at = None
    else:
        ttl = (
            ttl_seconds
            if ttl_seconds is not None and ttl_seconds > 0
            else state.settings.subprocess_ttl_seconds
        )
        # A host TTL <= 0 disables expiry, so with no lifetime asked for the
        # notebook is kept until it is deleted.
        expires_at = (
            np.started_at + min(ttl, state.settings.max_notebook_ttl_seconds) if ttl > 0 else None
        )
    register_blog(
        path,
        BlogRecord(
            slug=np.slug,
            created_at=existing.created_at if existing is not None else np.started_at,
            title=existing.title if existing is not None else None,
            access_token=np.access_token,
            expires_at=expires_at,
            tenant=tenant or (existing.tenant if existing is not None else None),
            generation=np.generation or None,
        ),
    )
    return expires_at


async def _remove_registered(state: AdminState, slug: str) -> None:
    """Forget a notebook, stop it and remove its files; the slug's lock is held.

    Unregisters first, so the registry stops naming the slug before anything
    blocking (kill) starts. That lets the sweep's self-heal, re-reading the
    registry under the same lock, see the slug is already gone rather than
    racing to respawn it.
    """
    unregister_blog(state.settings.resolved_blogs_file, slug)
    np = state.processes.pop(slug, None)
    if np is not None:
        await asyncio.to_thread(kill, np)
    remove_slug_tree(state.settings.data_dir, slug, uids_file=state.settings.resolved_uids_file)
    state.snapshot_pids()


def _iso(epoch: float | None) -> str | None:
    return datetime.fromtimestamp(epoch, tz=UTC).isoformat() if epoch is not None else None


def _publish_answer(
    state: AdminState, np: NotebookProcess, expires_at: float | None
) -> dict[str, object]:
    """A publish route's answer: the link, and how long the notebook is kept."""
    answer = {
        "slug": np.slug,
        "url": np.url,
        "port": np.port,
        "pid": np.process.pid,
        "size_bytes": get_slug_paths(state.settings.data_dir, np.slug).notebook.stat().st_size,
    }
    if np.mode == "run":
        return {**answer, "permanent": expires_at is None, "expires_at": _iso(expires_at)}
    ttl = state.settings.subprocess_ttl_seconds
    # ttl <= 0 disables age-based reaping — the editor never expires, so there
    # is no expiry timestamp to report.
    return {
        **answer,
        "subprocess_ttl_seconds": ttl,
        "expires_at": _iso(np.started_at + ttl if ttl > 0 else None),
    }


def _require_editor_allowed(settings: Settings) -> None:
    if not settings.allow_editable:
        raise HTTPException(
            status.HTTP_403_FORBIDDEN,
            "the notebook editor is off on this host (DAIMON_NOTEBOOK__ALLOW_EDITABLE)",
        )


def _admit_tenant(settings: Settings, tenant: str | None) -> None:
    """On a shared-origin public host, accept uploads from listed tenants only.

    Without per-notebook origins (``origin_base``) every notebook shares one
    browser origin, so one tenant's notebook JavaScript could reach another's.
    The operator lists the tenants that may share it (``tenants``); any other
    tenant, or a token that names none, is refused. Local dev hosts and
    per-origin hosts skip this.
    """
    if settings.origin_base is not None or settings.is_local_dev:
        return
    if tenant is None:
        raise HTTPException(
            status.HTTP_403_FORBIDDEN,
            "upload token names no tenant, so DAIMON_NOTEBOOK__TENANTS can't admit it; "
            "upgrade the bot, or set DAIMON_NOTEBOOK__ORIGIN_BASE for per-notebook origins",
        )
    try:
        listed = UUID(tenant) in settings.tenants
    except ValueError:
        listed = False
    if not listed:
        raise HTTPException(
            status.HTTP_403_FORBIDDEN,
            f"tenant {tenant} is not in DAIMON_NOTEBOOK__TENANTS; notebooks on this host "
            "share one browser origin, so it serves only the tenants listed there. Add the "
            "id to share the origin with them, or set DAIMON_NOTEBOOK__ORIGIN_BASE for "
            "per-notebook origins",
        )


def _kill_uid_or_503(uid: int) -> None:
    try:
        kill_uid_processes(uid)
    except UidStillInUseError as err:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, f"notebook isolation unavailable: {err}"
        ) from err


def _bearer_dep(settings: Settings) -> Callable[[str | None], None]:
    def require(authorization: str | None = Header(default=None)) -> None:
        provided = authorization or ""
        # No short-circuit: comparing every entry avoids a timing leak of list position.
        matched = False
        for secret in settings.admin_secrets:
            expected = f"Bearer {secret.get_secret_value()}"
            if hmac.compare_digest(provided, expected):
                matched = True
        if not matched:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED)

    return require


def _atomic_write_bytes(path: Path, content: bytes, *, owner_uid: int | None = None) -> None:
    """Write via tmp + ``os.replace`` so a concurrent reader never sees a torn file.

    When ``owner_uid`` is given, the tmp file is chowned to ``(owner_uid,
    owner_uid)`` before the replace, so the file is never visible at its final
    path with the wrong owner.
    """
    # The data dir is owned by the jail uid, so its code can plant a symlink
    # at the tmp or final name; write_file_nofollow never writes through one.
    write_file_nofollow(path, content, owner_uid=owner_uid)


def _read_published_source(path: Path, *, max_bytes: int) -> bytes | None:
    """Read only a single-link regular source, never a jail-planted link.

    The jail uid owns the file and can grow it, so the read is bounded: a
    source over ``max_bytes`` was never a valid upload and counts as none.
    """
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except OSError as err:
        if err.errno in (errno.ENOENT, errno.ELOOP):
            return None
        raise
    with os.fdopen(fd, "rb") as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            return None
        content = source.read(max_bytes + 1)
        return content if len(content) <= max_bytes else None


def _jail_uid_or_503(state: AdminState, slug: str) -> int | None:
    """The slug's jail uid (None when spawning unjailed), or a 503.

    This is the request boundary: the one place admin.py catches
    JailUnavailableError and UidPoolExhaustedError. Both mean the host is
    refusing to serve rather than failing transiently, mirroring
    allocate_port's 503 for pool exhaustion.
    """
    try:
        return resolve_jail_uid(
            state.settings.resolved_uids_file,
            slug,
            start=state.settings.jail_uid_start,
            end=state.settings.jail_uid_end,
            allow_unjailed=state.settings.allow_unjailed_spawn,
        )
    except JailUnavailableError as err:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, f"notebook isolation unavailable: {err}"
        ) from err
    except UidPoolExhaustedError as err:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, f"uid pool exhausted: {err}"
        ) from err


def _write_data_file(state: AdminState, slug: str, name: str, body: bytes) -> None:
    """Write one attachment into the slug's ``data/``; the slug's lock is held.

    Makes the tree when an attachment arrives before the first publish, with
    the same 0700 mode a publish would set.
    """
    uid = _jail_uid_or_503(state, slug)
    paths = ensure_slug_jail(state.settings.data_dir, slug, uid=uid)
    _atomic_write_bytes(paths.data / name, body, owner_uid=uid)


_COMMIT_MARKER = ".commit.json"
_COMMIT_PREVIOUS = ".commit-previous.py"


class _CommitMarker(BaseModel):
    """What a commit in progress replaces, for start-up to put back after a crash."""

    generation: str
    had_previous: bool
    # The registry record the commit replaces. An editor drops it once it is
    # ready; a crash before the commit point puts it back.
    previous_record: BlogRecord | None = None


def _begin_commit(
    paths: SlugPaths, generation: str, previous: bytes | None, record: BlogRecord | None
) -> None:
    """Before the source is overwritten, save what it replaces.

    Both files are in the slug root, which the host owns (0711), so the jail
    uid can neither plant nor change them. The commit point is the registry
    record naming ``generation`` (read-only) or its link recorded committed
    (an editor, which has no record). A crash before it leaves this marker, and
    start-up puts ``previous`` and ``record`` back (``recover_commits``).
    """
    if previous is not None:
        write_private_file(paths.root / _COMMIT_PREVIOUS, previous)
    marker = _CommitMarker(
        generation=generation, had_previous=previous is not None, previous_record=record
    )
    write_private_file(paths.root / _COMMIT_MARKER, marker.model_dump_json().encode())


def _end_commit(paths: SlugPaths) -> None:
    for name in (_COMMIT_MARKER, _COMMIT_PREVIOUS):
        remove_path(paths.root / name)


def _restore_source(paths: SlugPaths, previous: bytes | None, uid: int | None) -> None:
    """Undo a failed commit's write: the earlier source back, or none if there was none."""
    if previous is None:
        remove_path(paths.notebook)
    else:
        _atomic_write_bytes(paths.notebook, previous, owner_uid=uid)
    _end_commit(paths)


def recover_commits(settings: Settings) -> list[str]:
    """Undo every commit a crash cut short; returns their slugs.

    A marker whose generation committed (the record names it, or its link is
    recorded committed) is dropped. Otherwise the saved source goes back, or
    the new one is removed when there was none, and the record an editor
    dropped is put back, so what is served is the earlier notebook
    (``formal/notebook_undo``: ``RestoreOnFail``, ``MarkerKeepsRecord``).
    """
    restored: list[str] = []
    if not settings.data_dir.is_dir():
        return restored
    records = load_blogs(settings.resolved_blogs_file)
    links = generations_store.load_links(settings.resolved_generations_file)
    uids = load_uid_registry(settings.resolved_uids_file)
    for root in sorted(settings.data_dir.iterdir()):
        marker = root / _COMMIT_MARKER
        if root.is_symlink() or not marker.is_file():
            continue
        paths = get_slug_paths(settings.data_dir, root.name)
        try:
            meta = _CommitMarker.model_validate_json(marker.read_bytes())
        except (ValueError, OSError):
            meta = _CommitMarker(generation="", had_previous=False)
        record = records.get(root.name)
        link = links.get(meta.generation)
        committed = (record is not None and record.generation == meta.generation) or (
            link is not None and link.state == "committed"
        )
        if committed:
            _end_commit(paths)
            continue
        previous = paths.root / _COMMIT_PREVIOUS
        saved = previous.read_bytes() if meta.had_previous and previous.is_file() else None
        _restore_source(paths, saved, uids.get(root.name))
        if record is None and meta.previous_record is not None:
            register_blog(settings.resolved_blogs_file, meta.previous_record)
        restored.append(root.name)
    return restored


def boot_recover(settings: Settings) -> tuple[list[str], list[str]]:
    """What a restart does before it serves: undo the commits it cut short, then
    settle every upload that was in flight. Returns (restored slugs, settled jtis).

    An upload let in before the restart lost its request with the process: it
    is ``lost``, or ``committed`` when its record was written before the stop.
    """
    restored = recover_commits(settings)
    committed = {
        slug: rec.generation
        for slug, rec in load_blogs(settings.resolved_blogs_file).items()
        if rec.generation
    }
    lost = generations_store.mark_lost(settings.resolved_generations_file, committed)
    return restored, lost


async def _spawn_tracked(
    state: AdminState,
    slug: str,
    source_bytes: bytes,
    *,
    mode: Literal["edit", "run"],
    generation: str,
) -> NotebookProcess:
    """Write source, validate, replace any existing process, spawn, wait ready.

    The caller must hold ``state.lock_for(slug)`` and reaches the commit point
    after this returns (``_publish``). Returns the live ``NotebookProcess``.
    Raises ``HTTPException`` 422 (validation), 503 (port pool exhausted, or
    notebook isolation unavailable), or 504 (spawn timeout).

    A read-only process is registered (started on a visit, stopped when
    idle); the caller records it with ``_register_read_only``. Raises 409 for
    the editor on a blog: its readers hold a read-only link, and
    delete-then-republish is the way to turn it back into a scratch notebook.
    The editor on a read-only scratch notebook replaces it and drops its
    registry record once the editor is ready, since the editor is never
    restarted on a visit.

    A failed re-publish leaves the earlier notebook served: every failure after
    the write puts the earlier source back (a spawn timeout included), and the
    earlier record is dropped only once the editor is ready. A crash is covered
    by the commit marker (``_begin_commit``), which the caller removes at the
    commit point.
    """
    record = load_blogs(state.settings.resolved_blogs_file).get(slug)
    if mode == "edit" and record is not None and record.expires_at is None:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"{slug!r} is a published blog; delete it before publishing an editor there",
        )
    uid = _jail_uid_or_503(state, slug)
    paths = ensure_slug_jail(state.settings.data_dir, slug, uid=uid)
    access_token = state.access_token_for(slug, mode)
    previous = state.processes.get(slug)
    if previous is not None and previous.mode != mode:
        # Switching between the editor and the read-only app: whatever the
        # editor's holder planted as this uid (site-packages in HOME, a
        # poisoned uv cache, files in the workspace or temp dirs) must not run
        # under the new mode, including in the validator below. So the old
        # process goes first, even though a failed re-publish then leaves no
        # process running: a read-only notebook keeps its record and starts on
        # its next visit, an editor is gone. Attachments in data/ are kept.
        state.processes.pop(slug, None)
        kill(previous)
        if uid is not None:
            _kill_uid_or_503(uid)
            remove_uid_files(uid)
        for d in (paths.home, paths.workspace, paths.tmp):
            remove_path(d)
        paths = ensure_slug_jail(state.settings.data_dir, slug, uid=uid)
    previous_source = _read_published_source(
        paths.notebook, max_bytes=state.settings.max_source_bytes
    )
    _begin_commit(paths, generation, previous_source, record)
    _atomic_write_bytes(paths.notebook, source_bytes, owner_uid=uid)
    try:
        # Confirm the cells actually execute before we tear down a same-mode
        # notebook. Runs off the event loop (the marimo export is blocking).
        if state.validator is not None:
            result = await asyncio.to_thread(state.validator, slug, paths, jail_uid=uid)
            if not result.ok:
                raise HTTPException(
                    status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail={
                        "message": "notebook failed validation — cells did not execute",
                        "cell_errors": result.errors,
                    },
                )

        existing = state.processes.pop(slug, None)
        if existing is not None:
            kill(existing)
        if uid is not None:
            # Anything the previous run or the validator left behind as this
            # uid (a cell's detached child escapes kill's process group) must
            # not live alongside the new process and its token.
            _kill_uid_or_503(uid)

        port = allocate_port(
            state.processes, state.settings.marimo_port_start, state.settings.marimo_port_end
        )
        proc = state.spawner(slug, paths, port, access_token=access_token, mode=mode, jail_uid=uid)
        np = state.make_process(
            slug,
            port,
            proc,
            access_token=access_token,
            mode=mode,
            generation=generation,
        )
        state.processes[slug] = np
        state.snapshot_pids()
        ready = await wait_for_port(
            port, slug, state.settings.spawn_timeout_seconds, access_token=access_token
        )
        if not ready:
            kill(np)
            state.processes.pop(slug, None)
            state.snapshot_pids()
            timeout_s = state.settings.spawn_timeout_seconds
            raise HTTPException(
                status.HTTP_504_GATEWAY_TIMEOUT,
                f"marimo subprocess on :{port} did not become ready within {timeout_s}s",
            )
    except BaseException:
        # Whatever failed (validation, the uid kill, the port pool, the spawn
        # or its readiness), the next visit must serve the earlier source.
        _restore_source(paths, previous_source, uid)
        raise
    if mode == "edit" and record is not None:
        unregister_blog(state.settings.resolved_blogs_file, slug)
    return np


async def _publish(
    state: AdminState, slug: str, source_bytes: bytes, pub: Publication
) -> dict[str, object]:
    """Publish ``source_bytes`` at ``slug`` as ``pub.generation``; the lock is held.

    The one way every route writes a notebook, so each publication gets its
    generation. The commit point is the record naming the generation
    (read-only) or the link recorded committed (an editor); only then is the
    commit marker removed.
    """
    np = await _spawn_tracked(state, slug, source_bytes, mode=pub.mode, generation=pub.generation)
    expires_at: float | None = None
    if pub.mode == "run":
        expires_at = _register_read_only(
            state, np, permanent=pub.permanent, ttl_seconds=pub.ttl_seconds, tenant=pub.tenant
        )
    if pub.from_link:
        generations_store.finish(
            state.settings.resolved_generations_file, pub.generation, "committed"
        )
    _end_commit(get_slug_paths(state.settings.data_dir, slug))
    answer = _publish_answer(state, np, expires_at)
    # An admin's generation is made here, so the answer is the only way its
    # caller learns it; a link's caller made the ``jti`` itself.
    return answer if pub.from_link else {**answer, "generation": pub.generation}


def _generation_state(settings: Settings, slug: str, generation: str, exp: int) -> GenerationAnswer:
    """What became of ``generation``: the record, the link and the clock, read together.

    Synchronous, and called under the slug lock on the event loop that also
    admits uploads, so no upload can be let in between its reads
    (``formal/notebook_undo``, ``AtomicQuery``). The live record first, so a
    live notebook reads as live however old its link. Then the link's own
    record. With neither, a link before its expiry is unused, within the kept
    history it was never used, and after that the host cannot tell:
    ``unknown``, never ``not_published``.
    """
    record = load_blogs(settings.resolved_blogs_file).get(slug)
    link = generations_store.load_links(settings.resolved_generations_file).get(generation)
    now_s = _now_s()
    kept = link.back if link is not None else None
    found: GenerationState
    if record is not None and record.generation == generation:
        found = "live"
    elif link is not None and link.state == "committed":
        found = "published"
    elif link is not None and link.state in ("refused", "lost"):
        found = "not_published"
    elif link is not None and link.state == "admitted":
        # Taken back or not, it is still sending its body; it ends refused.
        found = "uploading"
    elif kept == "stopped":
        found = "not_published"
    elif now_s < exp:
        found = "unused"
    elif now_s < exp + generations_store.HISTORY_SECONDS:
        found = "not_published"
    else:
        found = "unknown"
    return GenerationAnswer(slug=slug, generation=generation, state=found, taken_back=kept)


def _take_back_now(
    state: AdminState, slug: str, generation: str, exp: int
) -> tuple[generations_store.TakeBackResult, bool]:
    """Decide a take-back and keep its result, in one synchronous stretch under
    the slug lock. Returns the result and whether ``generation`` is live.

    Live is checked first, before any kept result: a crash between keeping
    ``removed`` and the removal leaves the record naming the generation, so
    asking again removes it. When live, the caller removes it before its first
    await, so nothing sees it live after the result is kept. A kept result is
    said again and removes nothing. A link let in and not committed, or not used
    before its expiry, is ``stopped``: its commit refuses under this lock, and an
    unused link is burned. Anything else is ``gone``, and nothing is touched.
    """
    links = state.settings.resolved_generations_file
    record = load_blogs(state.settings.resolved_blogs_file).get(slug)
    np = state.processes.get(slug)
    link = generations_store.load_links(links).get(generation)
    now_s = _now_s()
    result: generations_store.TakeBackResult
    live = (record is not None and record.generation == generation) or (
        np is not None and np.generation == generation
    )
    if live:
        result = "removed"
    elif link is not None and link.back is not None:
        return link.back, False
    elif (link is not None and link.state == "admitted") or (link is None and now_s < exp):
        result = "stopped"
        if link is None:
            burn_jti(state.settings.resolved_consumed_file, generation, exp=exp, now=now_s)
    else:
        result = "gone"
    generations_store.take_back(links, generation, slug=slug, exp=exp, result=result, now=now_s)
    return result, live


def _refuse_another_names_generation(settings: Settings, slug: str, generation: str) -> None:
    """409 when ``generation`` is a link of another name.

    Each route holds only ``slug``'s lock, so acting on another name's link
    would act outside the lock that guards it. Daimon always sends a
    publication's own name; a mismatch is a caller's bug, refused before
    anything is read or written for it.
    """
    link = generations_store.load_links(settings.resolved_generations_file).get(generation)
    if link is not None and link.slug != slug:
        raise HTTPException(
            status.HTTP_409_CONFLICT, f"generation {generation} is not a publication of {slug}"
        )


def _add_generation_routes(
    router: APIRouter, state: AdminState, require_admin: Callable[[str | None], None]
) -> None:
    """The routes Daimon's undo calls: take back one generation, acknowledge its
    result, and ask what became of one. Every one holds the slug lock and
    needs the admin secret."""
    guarded = [Depends(require_admin)]

    async def take_back(slug: str, body: TakeBackRequest) -> TakeBackAnswer:
        """Take back one publication of ``slug``, never another (``_take_back_now``)."""
        slug = safe_slug(slug)
        async with state.lock_for(slug):
            _refuse_another_names_generation(state.settings, slug, body.generation)
            result, live = _take_back_now(state, slug, body.generation, body.exp)
            if live:
                await _remove_registered(state, slug)
            other_live = (
                load_blogs(state.settings.resolved_blogs_file).get(slug) is not None
                or slug in state.processes
            )
        return TakeBackAnswer(
            slug=slug, generation=body.generation, result=result, other_live=other_live
        )

    async def acknowledge(slug: str, generation: str) -> AcknowledgeAnswer:
        """Daimon settled its rows from this take-back: release its kept result."""
        slug = safe_slug(slug)
        async with state.lock_for(slug):
            _refuse_another_names_generation(state.settings, slug, generation)
            acked = generations_store.acknowledge(
                state.settings.resolved_generations_file, generation, now=_now_s()
            )
        return AcknowledgeAnswer(slug=slug, generation=generation, acknowledged=acked)

    async def generation_state(slug: str, generation: str, exp: int) -> GenerationAnswer:
        """What became of one publication (``_generation_state``). An async route,
        never a sync one in a worker thread, so its reads are one step."""
        slug = safe_slug(slug)
        async with state.lock_for(slug):
            _refuse_another_names_generation(state.settings, slug, generation)
            return _generation_state(state.settings, slug, generation, exp)

    router.add_api_route(
        "/admin/notebooks/{slug}/take-back", take_back, methods=["POST"], dependencies=guarded
    )
    router.add_api_route(
        "/admin/notebooks/{slug}/generations/{generation}/ack",
        acknowledge,
        methods=["POST"],
        dependencies=guarded,
    )
    router.add_api_route(
        "/admin/notebooks/{slug}/generations/{generation}",
        generation_state,
        methods=["GET"],
        dependencies=guarded,
    )


async def _read_body(request: Request, timeout_s: float) -> bytes:
    """An upload's body, or a 408 once ``timeout_s`` has passed.

    An upload let in must end, so the host can always say what became of its
    link (``formal/notebook_undo``, ``PubSettles``); a body that never finishes
    would otherwise keep it ``admitted`` for as long as the connection lives.
    """
    try:
        return await asyncio.wait_for(request.body(), timeout=timeout_s)
    except TimeoutError as err:
        raise HTTPException(
            status.HTTP_408_REQUEST_TIMEOUT, "the upload's body did not arrive in time"
        ) from err


def create_admin_router(state: AdminState) -> APIRouter:
    router = APIRouter()
    require_admin = _bearer_dep(state.settings)

    @router.get("/health")
    def health() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        alive = sum(1 for p in state.processes.values() if p.is_alive())
        return {
            "status": "ok",
            "data_dir": str(state.settings.data_dir),
            "active_notebooks": alive,
            "tracked_notebooks": len(state.processes),
            "port_pool": {
                "start": state.settings.marimo_port_start,
                "end": state.settings.marimo_port_end,
                "capacity": state.settings.marimo_port_end - state.settings.marimo_port_start + 1,
                "in_use": len(state.processes),
            },
            "subprocess_ttl_seconds": state.settings.subprocess_ttl_seconds,
            "warm_window_seconds": state.settings.warm_window_seconds,
            "registered_notebooks": len(load_blogs(state.settings.resolved_blogs_file)),
        }

    @router.put("/admin/notebooks/{slug}", dependencies=[Depends(require_admin)])
    async def put_notebook(slug: str, body: WriteRequest) -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        slug = safe_slug(slug)
        source_bytes = body.source.encode("utf-8")
        if len(source_bytes) > state.settings.max_source_bytes:
            raise HTTPException(
                status.HTTP_413_CONTENT_TOO_LARGE,
                f"source exceeds max_source_bytes ({len(source_bytes)} > "
                f"{state.settings.max_source_bytes})",
            )
        async with state.lock_for(slug):
            if body.editable:
                _require_editor_allowed(state.settings)
            publication = Publication(
                generation=_admin_generation(),
                mode="edit" if body.editable else "run",
                ttl_seconds=body.ttl_seconds,
                tenant=str(body.tenant) if body.tenant else None,
            )
            return await _publish(state, slug, source_bytes, publication)

    @router.put(
        "/admin/notebooks/{slug}/data/{name}",
        dependencies=[Depends(require_admin)],
    )
    async def put_notebook_data(  # pyright: ignore[reportUnusedFunction]
        slug: str, name: str, request: Request
    ) -> dict[str, object]:
        slug = safe_slug(slug)
        name = safe_attachment_name(name)
        body = await request.body()
        if len(body) > state.settings.max_attachment_bytes_ceiling:
            raise HTTPException(
                status.HTTP_413_CONTENT_TOO_LARGE,
                f"attachment exceeds max_attachment_bytes_ceiling "
                f"({len(body)} > {state.settings.max_attachment_bytes_ceiling})",
            )
        async with state.lock_for(slug):
            # An admin's own act: not checked against take-backs.
            _write_data_file(state, slug, name, body)
            return {
                "slug": slug,
                "name": name,
                "size_bytes": len(body),
                "path": f"data/{name}",
            }

    @router.delete("/admin/notebooks/{slug}", dependencies=[Depends(require_admin)])
    async def delete_notebook(slug: str) -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        """Delete either kind of notebook, and say whether one was there.

        Reports ``deleted`` rather than answering 204-for-everything. A caller
        that cannot tell "I removed it" from "there was nothing by that name"
        will report a typo'd or wrong-namespace slug as a successful delete —
        which is exactly how a broken delete stayed invisible in production.

        Unregisters any blog record under the same lock, so this one route
        handles run-mode blogs too: leaving the record behind would have the
        sweep's self-heal respawn the blog we just killed.
        """
        slug = safe_slug(slug)
        async with state.lock_for(slug):
            was_blog = unregister_blog(state.settings.resolved_blogs_file, slug)
            had_tree = get_slug_paths(state.settings.data_dir, slug).root.exists()
            np = state.processes.pop(slug, None)
            if np is not None:
                # kill blocks up to 5s (SIGTERM wait); must not block the
                # event loop now that the handler is async.
                await asyncio.to_thread(kill, np)
            remove_slug_tree(
                state.settings.data_dir, slug, uids_file=state.settings.resolved_uids_file
            )
            state.snapshot_pids()
            return {"slug": slug, "deleted": np is not None or was_blog or had_tree}

    @router.get("/admin/notebooks", dependencies=[Depends(require_admin)])
    def list_notebooks() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        return {
            "notebooks": [
                {
                    "slug": np.slug,
                    "url": np.url,
                    "port": np.port,
                    "pid": np.process.pid,
                    "alive": np.is_alive(),
                    "age_s": round(np.age_s, 2),
                    "registered": np.registered,
                }
                for np in sorted(state.processes.values(), key=lambda p: p.slug)
            ]
        }

    @router.put("/admin/blogs/{slug}", dependencies=[Depends(require_admin)])
    async def put_blog(slug: str, body: WriteRequest) -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        slug = safe_slug(slug)
        source_bytes = body.source.encode("utf-8")
        if len(source_bytes) > state.settings.max_source_bytes:
            raise HTTPException(
                status.HTTP_413_CONTENT_TOO_LARGE,
                f"source exceeds max_source_bytes ({len(source_bytes)} > "
                f"{state.settings.max_source_bytes})",
            )
        async with state.lock_for(slug):
            publication = Publication(
                generation=_admin_generation(),
                mode="run",
                permanent=True,
                tenant=str(body.tenant) if body.tenant else None,
            )
            return await _publish(state, slug, source_bytes, publication)

    @router.get("/admin/blogs", dependencies=[Depends(require_admin)])
    def list_blogs() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        """Every registered read-only notebook, running or not.

        The route keeps its blog-era name so older bots keep working. Scratch
        notebooks are told apart by ``expires_at`` (None for a blog). ``url``
        is None while a notebook is stopped; its link still works and starts
        it.
        """
        records = load_blogs(state.settings.resolved_blogs_file)
        blogs: list[dict[str, object]] = []
        for slug, rec in sorted(records.items()):
            np = state.processes.get(slug)
            blogs.append(
                {
                    "slug": slug,
                    "created_at": rec.created_at,
                    "title": rec.title,
                    "expires_at": _iso(rec.expires_at),
                    "url": np.url if np is not None else None,
                    "port": np.port if np is not None else None,
                    "pid": np.process.pid if np is not None else None,
                    "alive": np.is_alive() if np is not None else False,
                }
            )
        return {"blogs": blogs}

    @router.delete(
        "/admin/blogs/{slug}",
        dependencies=[Depends(require_admin)],
        status_code=status.HTTP_204_NO_CONTENT,
    )
    async def delete_blog(slug: str) -> None:  # pyright: ignore[reportUnusedFunction]
        slug = safe_slug(slug)
        async with state.lock_for(slug):
            await _remove_registered(state, slug)

    @router.delete("/admin/tenants/{tenant_id}/notebooks", dependencies=[Depends(require_admin)])
    async def delete_tenant_notebooks(tenant_id: str) -> dict[str, int]:  # pyright: ignore[reportUnusedFunction]
        """Delete every registered notebook and blog a tenant published.

        Only notebooks that recorded their tenant at publish time are found:
        those uploaded with a token that names one, or published with a
        `tenant` in the request. Editor notebooks are not registered, so they
        are not found here; they stop at the process lifetime
        (`subprocess_ttl_seconds`) and their files are removed with it.
        """
        try:
            tenant = str(UUID(tenant_id))
        except ValueError as err:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "not a tenant id") from err
        deleted = 0
        for slug, record in list(load_blogs(state.settings.resolved_blogs_file).items()):
            if record.tenant != tenant:
                continue
            async with state.lock_for(slug):
                # Re-read under the lock: a re-publish may have moved the slug.
                current = load_blogs(state.settings.resolved_blogs_file).get(slug)
                if current is None or current.tenant != tenant:
                    continue
                await _remove_registered(state, slug)
                deleted += 1
        return {"deleted": deleted}

    @router.post("/admin/sweep", dependencies=[Depends(require_admin)])
    async def sweep() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        result = await sweep_once(state, now=time.time())
        if result.mutated:
            state.snapshot_pids()
        return {
            "reaped": result.reaped,
            "stopped": result.stopped,
            "subprocess_ttl_seconds": state.settings.subprocess_ttl_seconds,
            "warm_window_seconds": state.settings.warm_window_seconds,
        }

    @router.put("/upload/{token}")
    async def upload(token: str, request: Request) -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        # Public route — authed by the capability token, NOT the admin bearer.
        secrets_list = [s.get_secret_value() for s in state.settings.admin_secrets]
        claims: CapabilityClaims = verify_token(secrets_list, token, now=datetime.now(UTC))
        if claims.op == "notebook_edit":
            # The bot gates this too; the host refuses on its own so a
            # capability minted elsewhere can't turn the editor on.
            _require_editor_allowed(state.settings)
        _admit_tenant(state.settings, claims.tenant)
        # Burn before reading the body: burn_jti's check-and-write is one call
        # with no await in between, so two concurrent replays of one token
        # cannot both observe it as unused. Burning here (rather than after a
        # successful write) means a token whose upload later fails a size
        # check is not reusable — that is what single-use means; the
        # alternative reopens the replay window this closes. The admission is
        # recorded in the same stretch, with no await since verify_token, so a
        # take-back sees every upload let in, and a link it took back before
        # use is refused here.
        now_s = _now_s()
        links = state.settings.resolved_generations_file
        if not burn_jti(
            state.settings.resolved_consumed_file, claims.jti, exp=claims.exp, now=now_s
        ):
            raise HTTPException(status.HTTP_409_CONFLICT, "capability token already used")
        slug = safe_slug(claims.slug)
        if not generations_store.admit(links, claims.jti, slug=slug, exp=claims.exp, now=now_s):
            raise HTTPException(status.HTTP_409_CONFLICT, TAKEN_BACK)
        try:
            body = await _read_body(request, state.settings.upload_body_timeout_seconds)
            ceiling = (
                state.settings.max_attachment_bytes_ceiling
                if claims.op == "data"
                else state.settings.max_source_bytes
            )
            if len(body) > claims.max_bytes or len(body) > ceiling:
                raise HTTPException(
                    status.HTTP_413_CONTENT_TOO_LARGE,
                    f"upload body exceeds cap (size={len(body)}, token_max={claims.max_bytes}, "
                    f"host_ceiling={ceiling})",
                )
            if claims.op == "data":
                if claims.name is None:
                    raise HTTPException(
                        status.HTTP_400_BAD_REQUEST, "data upload token has no name in claims"
                    )
                name = safe_attachment_name(claims.name)
                async with state.lock_for(slug):
                    # Under the lock a take-back holds, so a data file of a
                    # publication taken back never lands after it.
                    if generations_store.data_refused(links, slug=slug, generation=claims.gen):
                        raise HTTPException(status.HTTP_409_CONFLICT, DATA_TAKEN_BACK)
                    _write_data_file(state, slug, name, body)
                    generations_store.finish(links, claims.jti, "committed")
                return {"slug": slug, "name": name, "size_bytes": len(body), "path": f"data/{name}"}
            async with state.lock_for(slug):
                # Under the lock a take-back holds, so an upload taken back
                # after its admission never commits.
                if not generations_store.still_admitted(links, claims.jti):
                    raise HTTPException(status.HTTP_409_CONFLICT, TAKEN_BACK)
                # Only an explicit ``notebook_edit`` token gets the editor. A
                # plain scratch notebook is a read-only app like a blog, so a
                # forwarded link runs the notebook without handing out a
                # code-executing editor.
                publication = Publication(
                    generation=claims.jti,
                    mode="edit" if claims.op == "notebook_edit" else "run",
                    permanent=claims.op == "blog",
                    ttl_seconds=claims.notebook_ttl_seconds,
                    tenant=claims.tenant,
                    from_link=True,
                )
                return await _publish(state, slug, body, publication)
        except BaseException:
            # However the upload ends short of its commit, its link is refused
            # (a no-op once it committed), so no upload stays in flight.
            generations_store.finish(links, claims.jti, "refused")
            raise

    _add_generation_routes(router, state, require_admin)
    return router
