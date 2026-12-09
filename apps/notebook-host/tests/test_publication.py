"""What a visitor is served after a publish succeeds, fails or is cut short.

In process, through the real routes: the real admin router and proxy over
httpx's ``ASGITransport``, the proxy's own resolution (``ensure_running``), a
stub spawner that records the source file as it was when "marimo" started, a
fake ``kill`` that never signals a real process group, and a ``wait_for_port``
a test can hold to make a race. Made-up data only; no marimo and no jail.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import hmac
import itertools
import json
import subprocess
import threading
import time
import unittest.mock
from collections.abc import MutableMapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, HTTPException
from notebook_host import admin as admin_mod
from notebook_host import lazy_spawn as lazy_mod
from notebook_host.admin import AdminState, create_admin_router
from notebook_host.blogs_store import BlogRecord, load_blogs
from notebook_host.config import Settings, load_settings
from notebook_host.jail import SlugPaths, get_slug_paths
from notebook_host.lazy_spawn import ensure_running, sweep_once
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
    rewrite_in_validator: bytes | None = None  # the notebook rewrites its own source
    rewrite_on_spawn: bytes | None = None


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
        if ctl.rewrite_on_spawn is not None:
            paths.notebook.write_bytes(ctl.rewrite_on_spawn)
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
        if ctl.rewrite_in_validator is not None:
            paths.notebook.write_bytes(ctl.rewrite_in_validator)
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


async def _pub(host: Host, slug: str, source: bytes) -> BlogRecord:
    resp = await host.publish(slug, source)
    assert resp.status_code == 200, resp.text
    record = load_blogs(host.blogs)[slug]
    assert record.link == resp.json()["link"]
    return record


async def _assert_still_current(host: Host, slug: str, source: bytes, record: BlogRecord) -> None:
    """``source`` is on disk under its own record, and it is what a visitor is served."""
    assert host.source(slug) == source
    assert load_blogs(host.blogs)[slug] == record
    assert await host.served(slug) == source


def _fails(*_a: Any, **_k: Any) -> None:
    raise OSError("no space left on device")


@pytest.mark.parametrize(
    ("fault", "code"),
    [("not ready", 504), ("spawn fails", 500), ("registry write fails", 500), ("editor", 504)],
)
async def test_a_failed_publish_leaves_the_earlier_notebook_served(
    fault: str, code: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)

    async def publish_k_and_fail() -> None:
        with monkeypatch.context() as m:
            if fault in ("not ready", "editor"):
                m.setattr(host.ctl, "ready", False)
            elif fault == "spawn fails":
                m.setattr(host.ctl, "spawn_error", RuntimeError("fork failed"))
            else:
                m.setattr(admin_mod, "register_blog", _fails)
            resp = await host.publish("nb", K, editable=fault == "editor")
        assert resp.status_code == code, resp.text
        assert "nb" not in host.state.processes, "the failed candidate is not left tracked"

    await publish_k_and_fail()
    assert host.source("nb") is None and load_blogs(host.blogs) == {}, "a failed first publish"
    record_j = await _pub(host, "nb", J)
    await publish_k_and_fail()
    await _assert_still_current(host, "nb", J, record_j)


async def test_a_cancelled_publish_leaves_the_earlier_notebook_served(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    host.ctl.block = asyncio.Event()
    host.ctl.entered.clear()
    publish_k = asyncio.create_task(host.publish("nb", K))
    await asyncio.wait_for(host.ctl.entered.wait(), 1)
    assert host.source("nb") == K, "mid-publish the candidate's source is on disk"
    publish_k.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await publish_k
    host.ctl.block = None
    assert "nb" not in host.state.processes, "the candidate is not left tracked"
    await _assert_still_current(host, "nb", J, record_j)


async def test_a_failing_cleanup_step_still_puts_the_source_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    for window in (host.settings.warm_window_seconds, 0):  # the default, and kept warm forever
        monkeypatch.setattr(host.settings, "warm_window_seconds", window)
        with monkeypatch.context() as m:
            m.setattr(host.ctl, "ready", False)
            m.setattr(lazy_mod, "kill", unittest.mock.Mock())  # the candidate outlives its kill
            assert (await host.publish("nb", K, editable=True)).status_code == 504
        candidate = host.state.processes["nb"]
        assert candidate.is_alive() and not candidate.committed, "it keeps its port, never served"
        assert host.source("nb") == J
        stopped = (await sweep_once(host.state, now=time.time())).stopped
        assert stopped == [{"slug": "nb", "reason": "unpublished"}], "on the next pass"
        assert "nb" not in host.state.processes and host.source("nb") == J
    monkeypatch.setattr(host.state, "snapshot_pids", _fails)
    assert (await host.publish("nb", K)).status_code == 500
    restarted = make_host(tmp_path, monkeypatch, host.ctl)  # the pid file still cannot be written
    await _assert_still_current(restarted, "nb", J, record_j)


async def test_cancelled_validator_finishes_before_name_reuse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch, validate=True)
    record_j = await _pub(host, "nb", J)
    host.ctl.validate = threading.Event()
    host.ctl.validating.clear()
    publish_k = asyncio.create_task(host.publish("nb", K))
    assert await asyncio.to_thread(host.ctl.validating.wait, 1)
    for _ in range(2):  # the second cancel lands on the cleanup's own wait
        publish_k.cancel()
        await asyncio.sleep(0.05)
        assert not publish_k.done() and host.state.lock_for("nb").locked(), (
            "the name stays held while the validator runs"
        )
        assert host.source("nb") == K, "not put back while the validator can still read it"
    host.ctl.validate.set()
    with contextlib.suppress(asyncio.CancelledError):
        await publish_k
    await _assert_still_current(host, "nb", J, record_j)


@pytest.mark.parametrize("why", ["oversize", "a read error"])
async def test_a_source_the_host_cannot_read_back_refuses_before_a_mode_switch(
    why: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    # The jail already removes a linked or special source; an oversize or unreadable one is left.
    if why == "oversize":
        host.paths("nb").notebook.write_bytes(b"#" * (host.settings.max_source_bytes + 1))
    else:
        monkeypatch.setattr(admin_mod, "read_published_source", _fails)
    assert (await host.publish("nb", K, editable=True)).status_code == 409
    assert host.state.processes["nb"].mode == "run" and host.state.processes["nb"].is_alive()
    assert load_blogs(host.blogs)["nb"] == record_j and host.ctl.killed == []


async def test_an_editor_reap_cannot_remove_a_publish_that_replaced_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    await _pub(host, "nb", J)
    assert (await host.publish("nb", K, editable=True)).status_code == 200
    host.state.processes["nb"].started_at = 0.0  # long past its lifetime
    gate = host.ctl.kill_gate = threading.Event()
    sweep = asyncio.create_task(sweep_once(host.state, now=time.time()))
    assert await asyncio.to_thread(host.ctl.kill_entered.wait, 1), "the reap is stopping the editor"
    publish_l = asyncio.create_task(host.publish("nb", L))
    await asyncio.sleep(0.05)
    gate.set()
    await sweep
    assert (await publish_l).status_code == 200
    await _assert_still_current(host, "nb", L, load_blogs(host.blogs)["nb"])


@pytest.mark.parametrize(
    "damage", ["truncated", "an unrelated bad record", "a record missing a field", "misfiled"]
)
async def test_a_damaged_registry_refuses_publishes_and_is_never_rewritten(
    damage: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    await _pub(host, "nb", J)
    raw = json.loads(host.blogs.read_text())
    if damage == "truncated":
        host.blogs.write_bytes(host.blogs.read_bytes()[:20])
    else:
        if damage == "an unrelated bad record":
            raw["broken"] = {"slug": "broken", "created_at": "not a number"}
        elif damage == "a record missing a field":
            del raw["nb"]["created_at"]
        else:
            raw["other"] = raw.pop("nb")  # a record filed under a name that is not its own
        host.blogs.write_text(json.dumps(raw))
    damaged = host.blogs.read_bytes()
    for slug, source in (("nb", K), ("other", L)):
        resp = await host.publish(slug, source)
        assert resp.status_code == 503, resp.text
    assert host.source("nb") == J and host.state.processes["nb"].is_alive()
    assert host.source("other") is None
    await sweep_once(host.state, now=time.time() + 10**9)  # everything is due to expire
    deleted = await host.client.delete("/admin/notebooks/nb", headers=AUTH)
    assert deleted.json()["deleted"], "the plain delete still works"
    assert host.blogs.read_bytes() == damaged, "the damaged file is left for the operator"


async def _ws_close_code(app: FastAPI, path: str) -> int | None:
    """Drive one websocket through the real app; the close code it sent, never accepted."""
    sent: list[MutableMapping[str, Any]] = []
    inbox = [{"type": "websocket.connect"}]

    async def receive() -> dict[str, Any]:
        return inbox.pop(0) if inbox else {"type": "websocket.disconnect", "code": 1000}

    async def send(message: MutableMapping[str, Any]) -> None:
        sent.append(message)

    scope = {
        "type": "websocket",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "headers": [(b"host", b"host")],
        "scheme": "ws",
        "server": ("host", 80),
        "client": ("c", 1),
        "subprotocols": [],
        "root_path": "",
    }
    await app(scope, receive, send)
    assert not any(m["type"] == "websocket.accept" for m in sent)
    closed = [m for m in sent if m["type"] == "websocket.close"]
    return closed[0]["code"] if closed else None


async def test_http_websocket_and_ensure_running_refuse_an_uncommitted_candidate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    await _pub(host, "nb", J)
    host.ctl.block = asyncio.Event()
    host.ctl.entered.clear()
    publish_k = asyncio.create_task(host.publish("nb", K))
    await asyncio.wait_for(host.ctl.entered.wait(), 1)
    candidate = host.state.processes["nb"]
    http = await host.client.get(f"/n/nb/?access_token={candidate.access_token}")
    assert http.status_code == 503 and "Retry-After" in http.headers
    assert await _ws_close_code(host.app, "/n/nb/ws") == 1013
    with pytest.raises(HTTPException) as refused:
        await host.served("nb")
    assert refused.value.status_code == 503
    host.ctl.block.set()
    assert (await publish_k).status_code == 200
    assert await host.served("nb") == K


async def test_publish_records_a_fresh_link_and_the_digest_of_the_bytes_served(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    record_k = await _pub(host, "nb", K)
    assert record_j.link is not None and record_j.link.startswith("admin-")
    assert record_k.link != record_j.link, "a re-publish gets a new label"
    assert record_k.digest == hashlib.sha256(K).hexdigest()
    assert await host.served("nb") == K
    blog = await host.client.put("/admin/blogs/post", json={"source": L.decode()}, headers=AUTH)
    assert blog.json()["link"] == load_blogs(host.blogs)["post"].link


def _upload_token(jti: str) -> str:
    def b64(raw: bytes) -> str:
        return base64.urlsafe_b64encode(raw).decode().rstrip("=")

    claims = {
        "slug": "nb",
        "op": "notebook",
        "name": None,
        "max_bytes": 100_000,
        "exp": int(datetime.now(UTC).timestamp()) + 300,
        "jti": jti,
    }
    payload = b64(json.dumps(claims).encode())
    return f"{payload}.{b64(hmac.new(b'test-secret', payload.encode(), hashlib.sha256).digest())}"


async def test_an_upload_publishes_under_its_links_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    resp = await host.client.put(f"/upload/{_upload_token('jti-made-up-1')}", content=J)
    assert resp.status_code == 200, resp.text
    assert resp.json()["link"] == load_blogs(host.blogs)["nb"].link == "jti-made-up-1"


async def test_a_source_rewritten_during_validation_or_start_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch, validate=True)
    record_j = await _pub(host, "nb", J)
    host.ctl.rewrite_in_validator = b"# rewritten while validating\n"
    assert (await host.publish("nb", K)).status_code == 409
    host.ctl.rewrite_in_validator = None
    host.ctl.rewrite_on_spawn = b"# rewritten while starting\n"
    assert (await host.publish("nb", K)).status_code == 409
    host.ctl.rewrite_on_spawn = None
    with monkeypatch.context() as m:
        m.setattr(admin_mod, "published_digest", _fails)  # written, then unreadable
        assert (await host.publish("nb", K)).status_code == 409
    await _assert_still_current(host, "nb", J, record_j)
