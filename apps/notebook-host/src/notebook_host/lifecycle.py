"""Subprocess lifecycle: spawn, port allocation, ready-wait, kill."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import importlib.metadata
import logging
import os
import re
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

import httpx
from fastapi import HTTPException, status

from notebook_host.jail import SlugPaths, build_jailed_preexec, open_log_nofollow, remove_path

_log = logging.getLogger(__name__)


def best_effort(what: str, step: Callable[[], object]) -> None:
    """Run a cleanup step after a failure; log what it could not do, never raise.

    What a failure must put back (a source, a record) is never run through
    this: only what follows it, so a failing pid snapshot or marker removal
    cannot stop the earlier notebook coming back.
    """
    try:
        step()
    except Exception:
        _log.exception("could not %s", what)


_SLUG_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")
_SLUG_MAX_LEN = 64
_ATTACHMENT_NAME_PATTERN = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}$")
# PEP 723 inline script metadata opener. marimo's --sandbox reads the
# `# /// script` block's `dependencies` and builds a per-notebook uv venv from
# them. We match the spec's opening line so our detection agrees with marimo's
# own parser (https://peps.python.org/pep-0723/).
_INLINE_SCRIPT_METADATA = re.compile(r"^# /// script$", re.MULTILINE)


def _marimo_requirement() -> str:
    """``marimo==<version>`` for the marimo locked into this host's venv.

    A bare ``uv run --with marimo`` may resolve a newer (or cached older)
    marimo than the one this host was built and tested against, including
    its session-auth behaviour.
    """
    return f"marimo=={importlib.metadata.version('marimo')}"


def has_inline_script_metadata(source: str) -> bool:
    """True when the notebook declares PEP 723 inline dependencies.

    Used to decide whether to spawn marimo with ``--sandbox``. Sandbox installs
    the block's ``dependencies`` into an isolated uv venv; *without* a block it
    would hand the notebook only marimo — stripping the host's baked
    pandas/numpy/pymc stack. So the host sandboxes a notebook only when it opted
    in by declaring its own deps; headerless notebooks keep the baked env.
    """
    return _INLINE_SCRIPT_METADATA.search(source) is not None


def safe_attachment_name(name: str) -> str:
    # No path separators; leading char rules out hidden files and argv flags.
    if not _ATTACHMENT_NAME_PATTERN.fullmatch(name):
        raise HTTPException(status.HTTP_400_BAD_REQUEST, f"invalid attachment name: {name!r}")
    return name


@dataclass
class NotebookProcess:
    slug: str
    port: int
    process: subprocess.Popen[bytes]
    public_host: str
    host_port: int
    public_url_base: str | None = None
    started_at: float = field(default_factory=time.time)
    mode: Literal["edit", "run"] = "edit"
    # Recorded in the registry (``blogs_store``): a read-only notebook the
    # host starts on a visit and stops once it has gone unvisited for the warm
    # window. False for the editor, which lives for ``subprocess_ttl_seconds``
    # and is never restarted.
    registered: bool = False
    # When the proxy last forwarded a request to it, and how many websockets
    # are open through it now. The sweep stops a registered notebook only when
    # both say nobody is using it.
    last_active: float = field(default_factory=time.time)
    open_sockets: int = 0
    # The subprocess's own marimo session token (``new_access_token``). The
    # port is reachable from every other notebook on the host and the slug is
    # in ``ps``, so this token is the only thing standing between one
    # notebook's code and another's kernel. Kept out of ``repr``.
    access_token: str = field(default="", repr=False)
    # The publication this process serves: an upload link's ``jti``, or an
    # admin route's own id. A registered notebook's is also on its record; an
    # editor has no record, so this is the only place its generation is kept.
    generation: str = ""

    @property
    def origin_label(self) -> str:
        """This notebook's DNS label in per-notebook-origin mode (``origin_base``)."""
        return origin_label_for(self.access_token) if self.access_token else ""

    @property
    def url(self) -> str:
        if self.public_url_base is not None:
            base = f"{self.public_url_base.rstrip('/')}/n/{self.slug}/"
        else:
            base = f"http://{self.public_host}:{self.host_port}/n/{self.slug}/"
        # marimo validates ``access_token`` on the first request, sets its
        # session cookie and redirects to the bare path, so the token leaves
        # the address bar after the first load.
        return f"{base}?access_token={self.access_token}" if self.access_token else base

    @property
    def age_s(self) -> float:
        return time.time() - self.started_at

    def is_alive(self) -> bool:
        return self.process.poll() is None

    def touch(self) -> None:
        self.last_active = time.time()

    def is_idle(self, warm_window_seconds: int, *, now: float) -> bool:
        """Unvisited for the whole warm window, with no websocket open.

        ``warm_window_seconds <= 0`` keeps a started notebook running.
        """
        return (
            warm_window_seconds > 0
            and self.open_sockets == 0
            and now - self.last_active > warm_window_seconds
        )


def should_reap(np: NotebookProcess, ttl_seconds: int) -> bool:
    """Whether the sweeper should reclaim this subprocess.

    Registered notebooks are never killed-and-deleted here: their files live
    until the registry record expires, and the sweep handles that separately.
    For the editor, a dead subprocess is always reaped; an alive one is reaped
    only when a *positive* TTL is configured and it has outlived it.
    ``ttl_seconds <= 0`` disables age-based reaping entirely — the notebook lives
    until its kernel dies or it is explicitly deleted. Shared by the background
    sweep loop and the ``/admin/sweep`` endpoint so the two never diverge.
    """
    if np.registered:
        return False
    if not np.is_alive():
        return True
    return ttl_seconds > 0 and np.age_s > ttl_seconds


def origin_label_for(access_token: str) -> str:
    """The notebook's own origin label: ``<label>.<origin_base>``.

    Derived from the token, so it rotates with it and needs no storage, and
    unguessable without it. 32 lowercase hex characters: a valid DNS label
    that says nothing about the slug.
    """
    digest = hashlib.sha256(b"daimon-notebook-origin\0" + access_token.encode())
    return digest.hexdigest()[:32]


def new_access_token() -> str:
    """A fresh per-notebook marimo session token (256 bits, URL-safe)."""
    return secrets.token_urlsafe(32)


def allocate_port(processes: dict[str, NotebookProcess], start: int, end: int) -> int:
    used = {p.port for p in processes.values()}
    for port in range(start, end + 1):
        if port not in used:
            return port
    raise HTTPException(
        status.HTTP_503_SERVICE_UNAVAILABLE,
        f"port pool exhausted ({start}-{end}, {len(used)} in use)",
    )


def safe_slug(slug: str) -> str:
    # Leading "-" would let the slug be parsed as an argv flag to `marimo edit`.
    if not slug or len(slug) > _SLUG_MAX_LEN or slug.startswith("-"):
        raise HTTPException(status.HTTP_400_BAD_REQUEST, f"invalid slug: {slug!r}")
    if not _SLUG_PATTERN.fullmatch(slug):
        raise HTTPException(status.HTTP_400_BAD_REQUEST, f"invalid slug: {slug!r}")
    return slug


def scrub_env(parent_env: dict[str, str]) -> dict[str, str]:
    # Notebook code is untrusted Python; the admin bearer must not leak via os.environ.
    drop_prefixes = ("DAIMON_NOTEBOOK__", "DAIMON_")
    return {k: v for k, v in parent_env.items() if not k.startswith(drop_prefixes)}


def _make_preexec(
    rlimit_as_bytes: int | None, rlimit_cpu_seconds: int | None
) -> Callable[[], None] | None:
    """Return a preexec_fn that applies RLIMIT_AS / RLIMIT_CPU in the child.

    Linux only. On macOS dev hosts, RLIMIT_AS is unreliable (some kernels
    reject any value), so we no-op there and rely on prod (Fly = Linux) for
    enforcement. Returns None when limits are unset or platform is non-Linux.
    """
    if sys.platform != "linux":
        return None
    if not rlimit_as_bytes and not rlimit_cpu_seconds:
        return None

    import resource  # Linux-only stdlib; guarded above.

    def _apply() -> None:  # runs in the forked child, before launching marimo
        if rlimit_as_bytes:
            resource.setrlimit(resource.RLIMIT_AS, (rlimit_as_bytes, rlimit_as_bytes))
        if rlimit_cpu_seconds:
            resource.setrlimit(resource.RLIMIT_CPU, (rlimit_cpu_seconds, rlimit_cpu_seconds))

    return _apply


def _prepare_workspace(paths: SlugPaths) -> Path:
    """Create ``paths.workspace`` and wire its symlinks, entirely inside ``paths.root``.

    Layout (under ``paths.root``):
        notebook.py   — source file (caller-owned)
        data/         — data dir for attachments
        workspace/    — marimo cwd
            data        -> ../data
            notebook.py -> ../notebook.py

    Both symlink targets stay inside ``paths.root`` — nothing in a live
    workspace resolves above the slug's own directory, unlike the old flat
    layout's ``../<slug>.data`` / ``../<slug>.py`` targets, which pointed into
    the shared ``data_dir`` and reached every other slug's files.

    Idempotent: stale links/files are replaced so a mid-spawn crash doesn't
    wedge the next attempt.
    """
    for d in (paths.data, paths.workspace, paths.tmp):
        # mkdir(exist_ok) is satisfied by a symlink to a directory, and the
        # links below would then be created wherever it points, as root.
        if d.is_symlink():
            raise RuntimeError(f"refusing to use symlinked {d.name} in slug tree {paths.root}")
        d.mkdir(parents=True, exist_ok=True)

    # Relative symlinks so the workspace dir is location-independent.
    data_link = paths.workspace / "data"
    source_link = paths.workspace / paths.notebook.name  # "notebook.py"
    targets: tuple[tuple[Path, Path], ...] = (
        (data_link, Path("..") / "data"),
        (source_link, Path("..") / paths.notebook.name),
    )
    for link, target in targets:
        # The workspace belongs to the jail uid: whatever it left at these
        # names (a file, a directory, a link) is removed without following.
        remove_path(link)
        link.symlink_to(target)
    return paths.workspace


def spawn_marimo(
    slug: str,
    paths: SlugPaths,
    port: int,
    *,
    access_token: str,
    mode: Literal["edit", "run"] = "edit",
    sandbox: bool = False,
    rlimit_as_bytes: int | None = None,
    rlimit_cpu_seconds: int | None = None,
    jail_uid: int | None = None,
) -> subprocess.Popen[bytes]:
    """Spawn ``marimo <mode> <basename>`` on ``port`` from a per-slug workspace.

    marimo's session auth is always on, keyed to ``access_token``. Every
    notebook's port is reachable from every other notebook's code on this
    host, so without it one shared link would reach every live kernel. The
    token goes in on stdin (``--token-password-file -``), not argv, because
    ``/proc/<pid>/cmdline`` is readable by every uid; with ``--sandbox``
    marimo's re-exec inherits the same stdin, so the token stays off argv
    there too.

    cwd is ``paths.workspace``, so the basename arg resolves through the
    source symlink. ``--base-url /n/<slug>`` keeps the proxy a straight
    passthrough. ``start_new_session`` isolates the child's process group;
    env is scrubbed so notebook code can't read the admin bearer; RLIMIT_AS/CPU
    (Linux) cap runaway notebooks (inherited by the sandbox's re-exec'd
    descendants). ``HOME`` always points into ``paths.home`` — inside the
    slug's own tree — regardless of whether ``jail_uid`` is set, so the
    dev/CI unjailed path exercises the same environment shape production runs
    under.

    ``sandbox`` adds ``--sandbox``, which makes marimo install the notebook's
    PEP 723 ``dependencies`` into an isolated uv venv — the only way a notebook
    can use a library outside the host's baked set. Pass it only for notebooks
    that declare inline metadata (``has_inline_script_metadata``); a headerless
    notebook under ``--sandbox`` loses the baked pandas/numpy/pymc stack.

    When ``jail_uid`` is set, the child runs as that per-notebook uid
    (``build_jailed_preexec``) instead of the host's own uid; when it is
    ``None`` (the default), behaviour is unchanged from before this uid split
    existed — the existing rlimit-only preexec, with its non-Linux warning.
    """
    uv = shutil.which("uv")
    if uv is None:
        raise RuntimeError("uv not on PATH")
    workspace = _prepare_workspace(paths)
    # -q: marimo prints its URL, token included, to stdout, which is the
    # slug's log file.
    cmd = [uv, "run", "--with", _marimo_requirement(), "marimo", "-q", mode]
    if sandbox:
        cmd.append("--sandbox")
    cmd += [
        paths.notebook.name,
        "--token",
        "--token-password-file",
        "-",
        "--headless",
        "--host",
        "127.0.0.1",
        "-p",
        str(port),
        "--base-url",
        f"/n/{slug}",
    ]
    log_path = paths.log
    # Opened here, in the host process, before the fork — so the file is
    # created root-owned (0600) in the host-owned slug root, and never through
    # a planted symlink (O_NOFOLLOW). That's correct and needs no chown: the child inherits this
    # already-open file descriptor, and POSIX does not re-check permissions on
    # an inherited fd. Do not chown this file, and do not move the open()
    # after the privilege drop — the dropped-uid child would then be opening a
    # path it has no rights to, breaking log writes outright.
    log_fh = open_log_nofollow(log_path)
    env = scrub_env(dict(os.environ))
    env["HOME"] = str(paths.home)
    env["TMPDIR"] = str(paths.tmp)
    if jail_uid is not None:
        preexec = build_jailed_preexec(
            jail_uid, rlimit_as_bytes=rlimit_as_bytes, rlimit_cpu_seconds=rlimit_cpu_seconds
        )
    else:
        preexec = _make_preexec(rlimit_as_bytes, rlimit_cpu_seconds)
        if preexec is None and sys.platform != "linux" and (rlimit_as_bytes or rlimit_cpu_seconds):
            _log.warning(
                "rlimit configured but platform=%s is not Linux; "
                "subprocess will run without resource caps",
                sys.platform,
            )
    try:
        proc = subprocess.Popen(
            cmd,
            cwd=str(workspace),
            stdin=subprocess.PIPE,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            env=env,
            preexec_fn=preexec,
        )
    finally:
        os.close(log_fh)
    stdin = proc.stdin
    if stdin is not None:
        # A child that died before reading leaves a broken pipe; the ready
        # wait then times out and the caller reports it.
        with contextlib.suppress(BrokenPipeError):
            stdin.write(f"{access_token}\n".encode())
        with contextlib.suppress(BrokenPipeError):
            stdin.close()
    return proc


async def wait_for_port(port: int, slug: str, timeout_s: float, *, access_token: str) -> bool:
    deadline = time.monotonic() + timeout_s
    url = f"http://localhost:{port}/n/{slug}/"
    headers = {"Authorization": f"Bearer {access_token}"}
    async with httpx.AsyncClient(timeout=2.0) as c:
        while time.monotonic() < deadline:
            try:
                r = await c.get(url, headers=headers)
                if r.status_code == 200:
                    return True
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.25)
    return False


# marimo emits one of these when a cell fails to build or execute during an
# export. `MultipleDefinitionError` is the silent loop-variable collision that
# `publish_notebook` would otherwise ship as a notebook that errors on load.
_CELL_ERROR_MARKERS = (
    "cells failed to execute",
    "MultipleDefinitionError",
    "MarimoExceptionRaisedError",
    "SyntaxError",
    "Traceback (most recent call last)",
)


@dataclass
class ValidationResult:
    ok: bool
    errors: list[str] = field(default_factory=list[str])
    timed_out: bool = False


def _extract_cell_errors(output: str) -> list[str]:
    seen: set[str] = set()
    hits: list[str] = []
    for raw in output.splitlines():
        line = raw.strip()
        if line and any(marker in line for marker in _CELL_ERROR_MARKERS) and line not in seen:
            seen.add(line)
            hits.append(line)
    # Cap so a pathological notebook can't return a megabyte of repeated
    # tracebacks back through the MCP tool to the agent.
    return hits[:20]


def validate_notebook(
    slug: str,
    paths: SlugPaths,
    *,
    timeout_s: float,
    sandbox: bool = False,
    rlimit_as_bytes: int | None = None,
    rlimit_cpu_seconds: int | None = None,
    jail_uid: int | None = None,
) -> ValidationResult:
    """Run ``marimo export html`` to confirm the notebook's cells actually run.

    ``publish_notebook`` accepting a source says nothing about whether it
    executes — marimo silently refuses to run cells that violate its dataflow
    rules. This executes the notebook headlessly in the *same* command, env, and
    workspace ``spawn_marimo`` uses (so import availability and the ``data/``
    attachments match the served notebook), and reports any cell errors.

    ``sandbox`` must mirror the value passed to ``spawn_marimo`` for the same
    notebook — otherwise validation runs in a different env than what's served
    (validate without the PEP 723 deps, then serve with them, or vice versa).
    The caller derives both from ``has_inline_script_metadata`` so they agree. A
    cold sandbox install here also warms uv's shared cache, so the subsequent
    spawn starts fast.

    The validator deliberately runs under the same jail as the spawned
    process: it executes the same untrusted notebook code, so ``jail_uid``
    (when set) drops privilege here too, and ``HOME`` points into the same
    per-slug tree.

    Blocking (uses ``subprocess.run``) — call via ``asyncio.to_thread`` from the
    async request handler. On timeout, returns ``ok=True`` with
    ``timed_out=True``: a slow-but-possibly-valid notebook is published rather
    than false-rejected, while the fast structural errors this targets
    (collisions, import failures) surface near-instantly at graph-build time.
    """
    uv = shutil.which("uv")
    if uv is None:
        raise RuntimeError("uv not on PATH")
    workspace = _prepare_workspace(paths)
    if jail_uid is not None:
        preexec = build_jailed_preexec(
            jail_uid, rlimit_as_bytes=rlimit_as_bytes, rlimit_cpu_seconds=rlimit_cpu_seconds
        )
    else:
        preexec = _make_preexec(rlimit_as_bytes, rlimit_cpu_seconds)
    env = scrub_env(dict(os.environ))
    env["HOME"] = str(paths.home)
    env["TMPDIR"] = str(paths.tmp)
    with tempfile.TemporaryDirectory() as tmp:
        if jail_uid is not None:
            # Unlike the log file above, this directory is opened *by the
            # child* (marimo's own `-o` write), after the privilege drop, not
            # inherited as an already-open fd — so it needs a real chown, or
            # the export fails for every notebook the moment the jail is on,
            # looking like a marimo export error rather than a permissions bug.
            os.chown(tmp, jail_uid, jail_uid)
        cmd = [uv, "run", "--with", _marimo_requirement(), "marimo", "export", "html"]
        if sandbox:
            cmd.append("--sandbox")
        cmd += [paths.notebook.name, "-o", str(Path(tmp) / "check.html")]
        try:
            proc = subprocess.run(
                cmd,
                cwd=str(workspace),
                env=env,
                preexec_fn=preexec,
                capture_output=True,
                text=True,
                timeout=timeout_s,
            )
        except subprocess.TimeoutExpired:
            return ValidationResult(ok=True, timed_out=True)
    errors = _extract_cell_errors(f"{proc.stdout}\n{proc.stderr}")
    if errors:
        return ValidationResult(ok=False, errors=errors)
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip()
        return ValidationResult(
            ok=False, errors=[f"marimo export failed (exit {proc.returncode}): {detail[:200]}"]
        )
    return ValidationResult(ok=True)


def kill(np: NotebookProcess) -> None:
    """SIGTERM → 5s wait → SIGKILL, sent to the whole process group."""
    if not np.is_alive():
        return
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(os.getpgid(np.process.pid), signal.SIGTERM)
    try:
        np.process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(os.getpgid(np.process.pid), signal.SIGKILL)
        with contextlib.suppress(subprocess.TimeoutExpired):
            np.process.wait(timeout=2)
