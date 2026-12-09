"""What a visitor is served after a publish succeeds, fails or is cut short.

In process, through the real routes: the real admin router and proxy over
httpx's ``ASGITransport``, the proxy's own resolution (``ensure_running``), a
stub spawner that records the source file as it was when "marimo" started, a
fake ``kill`` that never signals a real process group, and a ``wait_for_port``
a test can hold to make a race. Made-up data only; no marimo and no jail.
"""

from __future__ import annotations

import asyncio
import itertools
import subprocess
import threading
import time
import unittest.mock
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from notebook_host import admin as admin_mod
from notebook_host import lazy_spawn as lazy_mod
from notebook_host.admin import AdminState, create_admin_router
from notebook_host.config import Settings, load_settings
from notebook_host.jail import SlugPaths, get_slug_paths
from notebook_host.lazy_spawn import ensure_running
from notebook_host.lifecycle import ValidationResult
from notebook_host.proxy import create_proxy_router

AUTH = {"Authorization": "Bearer test-secret"}
J = b"# J\nx = 1\n"
K = b"# K\nx = 2\n"
L = b"# L\nx = 3\n"
_pids = itertools.count(40000)


@dataclass
class Control:
    """What the fake marimo, kill and validator do; shared by every host in one test."""

    ready: bool = True
    block: asyncio.Event | None = None  # wait_for_port waits here when set
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    kill_gate: threading.Event | None = None  # the next kill waits here once
    kill_entered: threading.Event = field(default_factory=threading.Event)
    killed: list[str] = field(default_factory=list[str])
    spawn_source: dict[int, bytes] = field(default_factory=dict[int, bytes])
    spawn_error: Exception | None = None
    validate: threading.Event | None = None  # the validator waits here when set
    validating: threading.Event = field(default_factory=threading.Event)


@dataclass
class Host:
    state: AdminState
    client: httpx.AsyncClient
    settings: Settings
    ctl: Control
    app: FastAPI

    @property
    def blogs(self) -> Path:
        return self.settings.resolved_blogs_file

    def paths(self, slug: str) -> SlugPaths:
        return get_slug_paths(self.settings.data_dir, slug)

    def source(self, slug: str) -> bytes | None:
        p = self.paths(slug).notebook
        return p.read_bytes() if p.exists() else None

    async def publish(self, slug: str, source: bytes, *, editable: bool = False) -> httpx.Response:
        return await self.client.put(
            f"/admin/notebooks/{slug}",
            json={"source": source.decode(), "editable": editable},
            headers=AUTH,
        )

    async def served(self, slug: str) -> bytes | None:
        """The source a visitor is served: the proxy's own resolution, cold start included."""
        np = await ensure_running(self.state, slug, now=time.time())
        return None if np is None else self.ctl.spawn_source[np.process.pid]


def make_host(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    ctl: Control | None = None,
    *,
    validate: bool = False,
) -> Host:
    """A host over ``tmp_path``. Pass another host's ``ctl`` for a restart over the same folder."""
    monkeypatch.setenv("DAIMON_NOTEBOOK__DATA_DIR", str(tmp_path))
    monkeypatch.setenv("DAIMON_NOTEBOOK__MARIMO_PORT_START", "8500")
    monkeypatch.setenv("DAIMON_NOTEBOOK__MARIMO_PORT_END", "8509")
    monkeypatch.setenv("DAIMON_NOTEBOOK__ALLOW_UNJAILED_SPAWN", "true")
    monkeypatch.setenv("DAIMON_NOTEBOOK__ALLOW_EDITABLE", "true")
    settings = load_settings(_env_file=None)
    ctl = ctl or Control()

    def spawner(slug: str, paths: SlugPaths, port: int, **_: Any) -> subprocess.Popen[bytes]:
        if ctl.spawn_error is not None:
            raise ctl.spawn_error
        proc = unittest.mock.MagicMock(spec=subprocess.Popen)
        proc.poll.return_value = None
        proc.pid = next(_pids)
        ctl.spawn_source[proc.pid] = paths.notebook.read_bytes()
        return proc  # type: ignore[return-value]

    async def fake_wait(port: int, slug: str, timeout_s: float, **_: Any) -> bool:
        ctl.entered.set()
        if ctl.block is not None:
            await ctl.block.wait()
        return ctl.ready

    def fake_kill(np: Any) -> None:
        if ctl.kill_gate is not None:
            gate, ctl.kill_gate = ctl.kill_gate, None
            ctl.kill_entered.set()
            gate.wait(2)
        np.process.poll.return_value = 0
        ctl.killed.append(np.slug)

    def validator(slug: str, paths: SlugPaths, *, jail_uid: int | None = None) -> ValidationResult:
        ctl.validating.set()
        if ctl.validate is not None:
            ctl.validate.wait(2)
        return ValidationResult(ok=True, errors=[])

    for module in (admin_mod, lazy_mod):
        monkeypatch.setattr(module, "wait_for_port", fake_wait)
        monkeypatch.setattr(module, "kill", fake_kill)
    state = AdminState(
        settings=settings,
        processes={},
        spawner=spawner,  # type: ignore[arg-type]
        validator=validator if validate else None,
    )
    app = FastAPI()
    app.include_router(create_admin_router(state))
    app.include_router(create_proxy_router(state))
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    client = httpx.AsyncClient(transport=transport, base_url="http://host")
    return Host(state=state, client=client, settings=settings, ctl=ctl, app=app)
