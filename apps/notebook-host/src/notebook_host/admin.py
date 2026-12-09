"""Admin + health routes for notebook-host."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import hashlib
import hmac
import logging
import os
import secrets
import subprocess
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, Protocol
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from notebook_host.blogs_store import (
    BlogRecord,
    RegistryUnreadableError,
    load_blogs,
    load_blogs_strict,
    register_blog,
    unregister_blog,
)
from notebook_host.capability import CapabilityClaims, verify_token
from notebook_host.config import Settings
from notebook_host.consumed_store import burn_jti
from notebook_host.files import published_digest, read_published_source
from notebook_host.jail import (
    JailUnavailableError,
    SlugPaths,
    UidPoolExhaustedError,
    UidStillInUseError,
    ensure_slug_jail,
    get_slug_paths,
    kill_uid_processes,
    remove_path,
    remove_slug_tree,
    remove_uid_files,
    resolve_jail_uid,
    write_file_nofollow,
)
from notebook_host.lazy_spawn import stop_process, sweep_once, withdraw_candidate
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

_log = logging.getLogger(__name__)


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
        committed: bool = True,
    ) -> NotebookProcess:
        """A process for ``slug``; a read-only one is registered (started on a visit)."""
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
            committed=committed,
            access_token=access_token,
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


@dataclass(frozen=True)
class ReadOnlyPublish:
    """What a read-only publish records once its process is ready (``_register_read_only``)."""

    permanent: bool
    ttl_seconds: int | None
    tenant: str | None
    # The label this publication is taken down by (``BlogRecord.link``).
    link: str


def _register_read_only(
    state: AdminState, np: NotebookProcess, publish: ReadOnlyPublish, digest: str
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
    existing = _strict_record(state, np.slug)
    ttl_seconds = publish.ttl_seconds
    expires_at: float | None
    if publish.permanent or (existing is not None and existing.expires_at is None):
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
            tenant=publish.tenant or (existing.tenant if existing is not None else None),
            link=publish.link,
            digest=digest,
        ),
    )
    return expires_at


def _admin_link() -> str:
    """A fresh label for a publish an operator made through the admin routes."""
    return f"admin-{secrets.token_urlsafe(16)}"


def _registry_unreadable() -> HTTPException:
    return HTTPException(
        status.HTTP_503_SERVICE_UNAVAILABLE, "the notebook registry cannot be read; nothing changed"
    )


def _strict_record(state: AdminState, slug: str) -> BlogRecord | None:
    """The slug's record, or 503 while the registry cannot be read."""
    try:
        return load_blogs_strict(state.settings.resolved_blogs_file).get(slug)
    except RegistryUnreadableError as err:
        raise _registry_unreadable() from err


def _forget(state: AdminState, slug: str) -> bool:
    """Drop the slug's record for the plain delete; True if one was there.

    A damaged registry is left as it is for the operator, and the delete goes on.
    """
    try:
        return unregister_blog(state.settings.resolved_blogs_file, slug)
    except RegistryUnreadableError:
        return False


async def _remove_registered(state: AdminState, slug: str) -> None:
    """Forget a notebook, stop it and remove its files; the slug's lock is held.

    Unregisters first, so the registry stops naming the slug before anything
    blocking (kill) starts. That lets the sweep's self-heal, re-reading the
    registry under the same lock, see the slug is already gone rather than
    racing to respawn it.
    """
    try:
        unregister_blog(state.settings.resolved_blogs_file, slug)
    except RegistryUnreadableError as err:
        raise _registry_unreadable() from err
    np = state.processes.pop(slug, None)
    if np is not None:
        await asyncio.to_thread(kill, np)
    remove_slug_tree(state.settings.data_dir, slug, uids_file=state.settings.resolved_uids_file)
    state.snapshot_pids()


def _iso(epoch: float | None) -> str | None:
    return datetime.fromtimestamp(epoch, tz=UTC).isoformat() if epoch is not None else None


def _read_only_response(
    state: AdminState, np: NotebookProcess, expires_at: float | None, link: str
) -> dict[str, object]:
    return {
        "slug": np.slug,
        "link": link,
        "url": np.url,
        "port": np.port,
        "pid": np.process.pid,
        "size_bytes": get_slug_paths(state.settings.data_dir, np.slug).notebook.stat().st_size,
        "permanent": expires_at is None,
        "expires_at": _iso(expires_at),
    }


def _editor_response(state: AdminState, np: NotebookProcess) -> dict[str, object]:
    ttl = state.settings.subprocess_ttl_seconds
    # ttl <= 0 disables age-based reaping — the editor never expires, so there
    # is no expiry timestamp to report.
    return {
        "slug": np.slug,
        "url": np.url,
        "port": np.port,
        "pid": np.process.pid,
        "size_bytes": get_slug_paths(state.settings.data_dir, np.slug).notebook.stat().st_size,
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


def _jail_uid_or_503(state: AdminState, slug: str) -> int | None:
    """The slug's jail uid (None when unjailed), or 503.

    This is the request boundary — the one place admin.py is allowed to
    catch JailUnavailableError/UidPoolExhaustedError. Both mean the host is
    refusing to serve rather than failing transiently, mirroring
    allocate_port's existing 503 for pool exhaustion.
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


async def _spawn_tracked(
    state: AdminState, slug: str, source_bytes: bytes, publish: ReadOnlyPublish | None
) -> tuple[NotebookProcess, float | None]:
    """Write source, validate, replace any existing process, spawn, wait ready.

    The caller must hold ``state.lock_for(slug)``. ``publish`` None is the
    editor. Returns the live ``NotebookProcess`` and, for a read-only one, its
    ``expires_at``. Raises ``HTTPException`` 422 (validation), 503 (port pool
    exhausted, or notebook isolation unavailable), or 504 (spawn timeout).
    Shared by the notebook and blog PUT handlers so the two never drift.

    A read-only process is registered (started on a visit, stopped when idle)
    with ``_register_read_only``, as the last step, under its label and the
    sha256 of the source it started. A notebook that rewrites its own source
    while it is validated or started is refused with 409. From the source write to
    that record, a failure or cancellation stops the candidate and puts the
    earlier source back (or removes a first one), so the record and the file
    still describe the same notebook. Raises 409 for the editor on a blog: its
    readers hold a read-only link, and delete-then-republish is the way to
    turn it back into a scratch notebook. The editor on a read-only scratch
    notebook replaces it and drops its registry record once it is ready, since
    the editor is never restarted on a visit.
    """
    mode: Literal["edit", "run"] = "edit" if publish is None else "run"
    record = _strict_record(state, slug)
    if mode == "edit" and record is not None and record.expires_at is None:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"{slug!r} is a published blog; delete it before publishing an editor there",
        )
    uid = _jail_uid_or_503(state, slug)
    paths = ensure_slug_jail(state.settings.data_dir, slug, uid=uid)
    previous_source = _previous_source(state, slug, paths)
    access_token = state.access_token_for(slug, mode)
    previous = state.processes.get(slug)
    if previous is not None and previous.mode != mode:
        paths = await _leave_the_other_mode(state, previous, uid)
    digest = hashlib.sha256(source_bytes).hexdigest()
    candidate: NotebookProcess | None = None
    try:
        _atomic_write_bytes(paths.notebook, source_bytes, owner_uid=uid)
        # Confirm the cells actually execute before we tear down a same-mode notebook.
        await _validate(state, slug, paths, uid)
        _refuse_if_rewritten(state, slug, digest)
        existing = state.processes.get(slug)
        if existing is not None:
            await _stop_or_503(state, existing)
        if uid is not None:
            # Anything the previous run or the validator left behind as this
            # uid (a cell's detached child escapes kill's process group) must not
            # live alongside the new process and its token.
            _kill_uid_or_503(uid)

        port = allocate_port(
            state.processes, state.settings.marimo_port_start, state.settings.marimo_port_end
        )
        proc = state.spawner(slug, paths, port, access_token=access_token, mode=mode, jail_uid=uid)
        np = candidate = state.make_process(
            slug, port, proc, access_token=access_token, mode=mode, committed=False
        )
        state.processes[slug] = np
        state.snapshot_pids()
        ready = await wait_for_port(
            port, slug, state.settings.spawn_timeout_seconds, access_token=access_token
        )
        if not ready:
            timeout_s = state.settings.spawn_timeout_seconds
            raise HTTPException(
                status.HTTP_504_GATEWAY_TIMEOUT,
                f"marimo subprocess on :{port} did not become ready within {timeout_s}s",
            )
        _refuse_if_rewritten(state, slug, digest)
        # No await from here on: what follows can fail but not be cancelled.
        expires_at = None if publish is None else _register_read_only(state, np, publish, digest)
        if publish is None and record is not None:
            unregister_blog(state.settings.resolved_blogs_file, slug)
        np.committed = True  # only now may a visitor be sent to it
        return np, expires_at
    except BaseException:
        await _withdraw(state, slug, candidate, uid, previous_source)
        raise


def _previous_source(state: AdminState, slug: str, paths: SlugPaths) -> bytes | None:
    """The source a failed publish puts back; 409 when one is there but cannot be read back."""
    try:
        source = read_published_source(paths.notebook, max_bytes=state.settings.max_source_bytes)
    except OSError:
        _log.warning("the source of %r could not be read", slug, exc_info=True)
        source = None
    if source is None and os.path.lexists(paths.notebook):
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"the source of {slug!r} cannot be read back, so a failed publish could not "
            "put it back; delete the notebook first",
        )
    return source


def _refuse_if_rewritten(state: AdminState, slug: str, digest: str) -> None:
    """409 unless the source on disk is still the one being published."""
    source = get_slug_paths(state.settings.data_dir, slug).notebook
    try:
        on_disk = published_digest(source, max_bytes=state.settings.max_source_bytes)
    except OSError:
        _log.warning("the source of %r could not be read back", slug, exc_info=True)
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"the source of {slug!r} could not be read back to check it; the publish was refused",
        ) from None
    if on_disk != digest:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"{slug!r} rewrote its own source while it was published, which is not "
            "supported; the publish was refused",
        )


async def _stop_or_503(state: AdminState, np: NotebookProcess) -> None:
    """Stop the version a publish replaces; 503 while it still runs, so two never share a name."""
    if not await stop_process(state, np):
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            f"the running version of {np.slug!r} did not stop; try again shortly",
        )


async def _leave_the_other_mode(
    state: AdminState, previous: NotebookProcess, uid: int | None
) -> SlugPaths:
    """Stop the slug's process in the other mode and clear what it could have planted.

    Switching between the editor and the read-only app: whatever the editor's
    holder planted as this uid (site-packages in HOME, a poisoned uv cache,
    files in the workspace or temp dirs) must not run under the new mode,
    including in the validator. So the old process goes first, even though a
    failed publish then leaves nothing serving: a read-only notebook starts
    again on its next visit, and an editor is lost. Attachments in data/ are
    content and are kept. Returns the slug's paths, made again.
    """
    await _stop_or_503(state, previous)
    paths = get_slug_paths(state.settings.data_dir, previous.slug)
    if uid is not None:
        _kill_uid_or_503(uid)
        remove_uid_files(uid)
    for d in (paths.home, paths.workspace, paths.tmp):
        remove_path(d)
    return ensure_slug_jail(state.settings.data_dir, previous.slug, uid=uid)


async def _validate(state: AdminState, slug: str, paths: SlugPaths, uid: int | None) -> None:
    """Refuse with 422 a notebook whose cells do not run; the check runs off the event loop.

    Its thread reads the new source and outlives a cancelled await, so a cancel
    is raised only once the thread has ended, however often it is repeated: the
    name stays held, and the source stays, while the thread can still read it.
    """
    if state.validator is None:
        return
    work = asyncio.get_running_loop().run_in_executor(
        None, functools.partial(state.validator, slug, paths, jail_uid=uid)
    )
    try:
        result = await asyncio.shield(work)
    except asyncio.CancelledError:
        while not work.done():
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait({work})
        raise
    if not result.ok:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "message": "notebook failed validation — cells did not execute",
                "cell_errors": result.errors,
            },
        )


async def _withdraw(
    state: AdminState,
    slug: str,
    candidate: NotebookProcess | None,
    uid: int | None,
    previous_source: bytes | None,
) -> None:
    """After a failed publish: stop the candidate, then put the earlier source back.

    Each step on its own, so one failing cannot skip the next. A failure is
    logged, not raised, so it never hides the publish's own; a source that
    could not be put back is repaired by publishing the notebook again.
    """
    if candidate is not None:
        await withdraw_candidate(state, candidate)
    try:
        state.snapshot_pids()
    except Exception:
        _log.exception("could not record the processes after a failed publish of %r", slug)
    try:
        source = get_slug_paths(state.settings.data_dir, slug).notebook
        if previous_source is None:
            remove_path(source)
        else:
            _atomic_write_bytes(source, previous_source, owner_uid=uid)
    except Exception:
        _log.exception("could not put back the source of %r after a failed publish", slug)


def _publication_state(
    state: AdminState, slug: str
) -> tuple[Literal["current", "editor", "absent", "unknown", "unreadable"], BlogRecord | None]:
    """What is published at ``slug``, as far as the host can prove it; the lock is held.

    A missing or damaged record beside a surviving source or process is never
    read as "nothing there". A record whose source is gone is still current,
    so a take-down that stopped partway can be finished.
    """
    try:
        record = load_blogs_strict(state.settings.resolved_blogs_file).get(slug)
    except RegistryUnreadableError:
        return "unreadable", None
    np = state.processes.get(slug)
    source = get_slug_paths(state.settings.data_dir, slug).notebook
    if record is None:
        if np is not None:
            # A dead editor is not an editable copy that is there.
            return ("editor" if np.mode == "edit" and np.is_alive() else "unknown"), None
        return ("unknown" if os.path.lexists(source) else "absent"), None
    if np is not None and np.mode == "edit":
        return "unknown", record
    if (record.link is None) != (record.digest is None):
        return "unknown", record  # half a label says nothing about the file
    if record.digest is not None and os.path.lexists(source):
        try:
            on_disk = published_digest(source, max_bytes=state.settings.max_source_bytes)
        except OSError:
            _log.warning("the source of %r could not be read", slug, exc_info=True)
            return "unknown", record
        if on_disk != record.digest:
            return "unknown", record
    return "current", record


def _cannot_tell(why: str) -> JSONResponse:
    return JSONResponse({"current": "unknown", "why": why}, status.HTTP_409_CONFLICT)


def _take_down_route(state: AdminState) -> Callable[[str, str | None], Awaitable[Response]]:
    async def take_down_publication(
        slug: str, if_match: str | None = Header(default=None)
    ) -> Response:
        """Take down the publication ``If-Match`` names, only if it is still the current one.

        Its own route, so a host without it answers 404 or 405 and a
        conditional request never reaches the plain delete. 428 without a
        label. 412 names what is there instead (``other``, ``editor``,
        ``none``); 409 says the host cannot tell, or could not finish removing
        it; 503 that the registry cannot be read. 200 only once the process
        has stopped and its files are gone. The record goes last, so a
        take-down that stops partway is finished by the same request.
        """
        slug = safe_slug(slug)
        link = (if_match or "").strip().strip('"')
        if not link:
            return Response(status_code=status.HTTP_428_PRECONDITION_REQUIRED)
        async with state.lock_for(slug):
            kind, record = _publication_state(state, slug)
            if kind == "unreadable":
                return Response(status_code=status.HTTP_503_SERVICE_UNAVAILABLE)
            if kind == "unknown":
                return _cannot_tell("the notebook's source and its record do not agree")
            if kind != "current" or record is None or record.link != link:
                current = {"editor": "editor", "absent": "none"}.get(kind, "other")
                return JSONResponse({"current": current}, status.HTTP_412_PRECONDITION_FAILED)
            np = state.processes.get(slug)
            if np is not None and not await stop_process(state, np):
                return _cannot_tell("the notebook's process did not stop")
            return _remove_stopped_publication(state, slug, link)

    return take_down_publication


def _remove_stopped_publication(state: AdminState, slug: str, link: str) -> Response:
    """Remove a stopped publication's files, then its record; the lock is held.

    A failure to write answers 409 and keeps the record, so the same request
    finishes it later. Only a registry that cannot be read is 503.
    """
    try:
        state.snapshot_pids()
        if not remove_slug_tree(
            state.settings.data_dir, slug, uids_file=state.settings.resolved_uids_file
        ):
            return _cannot_tell("the notebook's files could not all be removed")
        unregister_blog(state.settings.resolved_blogs_file, slug)
    except RegistryUnreadableError:
        return Response(status_code=status.HTTP_503_SERVICE_UNAVAILABLE)
    except OSError:
        _log.exception("could not finish taking down %r", slug)
        return _cannot_tell("the notebook's files or record could not be removed")
    return JSONResponse({"slug": slug, "deleted": True, "link": link})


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
                np, _ = await _spawn_tracked(state, slug, source_bytes, None)
                return _editor_response(state, np)
            tenant = str(body.tenant) if body.tenant else None
            publish = ReadOnlyPublish(
                permanent=False, ttl_seconds=body.ttl_seconds, tenant=tenant, link=_admin_link()
            )
            np, expires_at = await _spawn_tracked(state, slug, source_bytes, publish)
            return _read_only_response(state, np, expires_at, publish.link)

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
            # ensure the tree exists even when an attachment arrives before
            # the first publish, with the same 0700 mode a publish would set.
            uid = _jail_uid_or_503(state, slug)
            paths = ensure_slug_jail(state.settings.data_dir, slug, uid=uid)
            final_path = paths.data / name
            _atomic_write_bytes(final_path, body, owner_uid=uid)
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
            was_blog = _forget(state, slug)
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

    router.add_api_route(
        "/admin/notebooks/{slug}/publication",
        _take_down_route(state),
        methods=["DELETE"],
        dependencies=[Depends(require_admin)],
        response_model=None,
    )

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
            tenant = str(body.tenant) if body.tenant else None
            publish = ReadOnlyPublish(
                permanent=True, ttl_seconds=None, tenant=tenant, link=_admin_link()
            )
            np, expires_at = await _spawn_tracked(state, slug, source_bytes, publish)
            return _read_only_response(state, np, expires_at, publish.link)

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
        # alternative reopens the replay window this closes.
        burned = burn_jti(
            state.settings.resolved_consumed_file,
            claims.jti,
            exp=claims.exp,
            now=int(datetime.now(UTC).timestamp()),
        )
        if not burned:
            raise HTTPException(status.HTTP_409_CONFLICT, "capability token already used")
        body = await request.body()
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
        slug = safe_slug(claims.slug)

        if claims.op == "data":
            if claims.name is None:
                raise HTTPException(
                    status.HTTP_400_BAD_REQUEST, "data upload token has no name in claims"
                )
            name = safe_attachment_name(claims.name)
            async with state.lock_for(slug):
                # ensure the tree exists even when an attachment arrives before
                # the first publish, with the same 0700 mode a publish would set.
                uid = _jail_uid_or_503(state, slug)
                paths = ensure_slug_jail(state.settings.data_dir, slug, uid=uid)
                final_path = paths.data / name
                _atomic_write_bytes(final_path, body, owner_uid=uid)
                return {
                    "slug": slug,
                    "name": name,
                    "size_bytes": len(body),
                    "path": f"data/{name}",
                }

        # Only an explicit ``notebook_edit`` token gets the editor. A plain
        # scratch notebook is a read-only app like a blog, so a forwarded link
        # runs the notebook without handing out a code-executing editor.
        publish = (
            None
            if claims.op == "notebook_edit"
            else ReadOnlyPublish(
                permanent=claims.op == "blog",
                ttl_seconds=claims.notebook_ttl_seconds,
                tenant=claims.tenant,
                link=claims.jti,
            )
        )
        async with state.lock_for(slug):
            np, expires_at = await _spawn_tracked(state, slug, body, publish)
            if publish is None:
                return _editor_response(state, np)
            return _read_only_response(state, np, expires_at, publish.link)

    return router
