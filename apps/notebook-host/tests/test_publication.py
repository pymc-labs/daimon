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
from notebook_host import jail as jail_mod
from notebook_host import lazy_spawn as lazy_mod
from notebook_host.admin import AdminState, create_admin_router
from notebook_host.blogs_store import BlogRecord, load_blogs
from notebook_host.config import Settings, load_settings
from notebook_host.jail import SlugPaths, get_slug_paths
from notebook_host.lazy_spawn import ensure_running, sweep_once
from notebook_host.lifecycle import NotebookProcess, ValidationResult, allocate_port
from notebook_host.pids_store import load_pids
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
    kill_fails: bool = False  # the process survives the kill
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

    async def take_down(self, slug: str, link: str | None) -> httpx.Response:
        return await self.client.delete(
            f"/admin/notebooks/{slug}/publication", headers={**AUTH, "If-Match": link or ""}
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
        if ctl.kill_fails:
            return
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
    """``source`` is on disk under its own record and served, and its label takes it down."""
    assert host.source(slug) == source
    assert load_blogs(host.blogs)[slug] == record
    assert await host.served(slug) == source
    resp = await host.take_down(slug, record.link)
    assert (resp.status_code, resp.json()) == (
        200,
        {"slug": slug, "deleted": True, "link": record.link},
    )
    _assert_gone(host, slug)


def _assert_gone(host: Host, slug: str) -> None:
    assert slug not in host.state.processes and not host.paths(slug).root.exists()
    assert slug not in load_blogs(host.blogs)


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
    resp = await host.take_down("nb", "admin-anything")
    assert (resp.status_code, resp.json()) == (412, {"current": "none"})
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
    kill = lazy_mod.kill

    def outlives_its_kill(np: NotebookProcess) -> None:  # only the version that never went live
        if np.committed:
            kill(np)

    for window in (host.settings.warm_window_seconds, 0):  # the default, and kept warm forever
        monkeypatch.setattr(host.settings, "warm_window_seconds", window)
        with monkeypatch.context() as m:
            m.setattr(host.ctl, "ready", False)
            m.setattr(lazy_mod, "kill", outlives_its_kill)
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


@pytest.mark.parametrize(
    ("why", "code"), [("oversize", 409), ("a read error", 409), ("its process will not stop", 503)]
)
async def test_a_publish_that_cannot_replace_the_earlier_version_leaves_it_running(
    why: str, code: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    # The jail already removes a linked or special source; an oversize or unreadable one is left.
    if why == "oversize":
        host.paths("nb").notebook.write_bytes(b"#" * (host.settings.max_source_bytes + 1))
    elif why == "a read error":
        monkeypatch.setattr(admin_mod, "read_published_source", _fails)
    else:
        host.ctl.kill_fails = True
    for editable in (True, False):  # switching to the editor, then the same mode
        assert (await host.publish("nb", K, editable=editable)).status_code == code
        assert host.state.processes["nb"].mode == "run" and await host.served("nb") == J
    assert load_blogs(host.blogs)["nb"] == record_j and host.ctl.killed == []


async def test_an_editor_reap_cannot_remove_a_publish_that_replaced_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    assert (await host.publish("nb", K, editable=True)).status_code == 200
    resp = await host.take_down("nb", record_j.link)
    assert (resp.status_code, resp.json()) == (412, {"current": "editor"})
    host.state.processes["nb"].started_at = 0.0  # long past its lifetime
    gate = host.ctl.kill_gate = threading.Event()
    sweep = asyncio.create_task(sweep_once(host.state, now=time.time()))
    assert await asyncio.to_thread(host.ctl.kill_entered.wait, 1), "the reap is stopping the editor"
    publish_l = asyncio.create_task(host.publish("nb", L))
    await asyncio.sleep(0.05)
    gate.set()
    await sweep
    assert (await publish_l).status_code == 200
    resp = await host.take_down("nb", record_j.link)
    assert (resp.status_code, resp.json()) == (412, {"current": "other"})
    await _assert_still_current(host, "nb", L, load_blogs(host.blogs)["nb"])


@pytest.mark.parametrize(
    "damage", ["truncated", "an unrelated bad record", "a record missing a field", "misfiled"]
)
async def test_a_damaged_registry_refuses_publishes_and_is_never_rewritten(
    damage: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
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
    resp = await host.take_down("nb", record_j.link)
    assert (resp.status_code, resp.content) == (503, b""), "never 412 none while it runs"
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
    assert (await host.take_down("nb", "jti-made-up-1")).status_code == 200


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


async def test_conditional_take_down_needs_a_label_and_the_plain_delete_is_its_own_route(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    await _pub(host, "nb", J)
    for label in (None, '""'):
        assert (await host.take_down("nb", label)).status_code == 428
    assert host.source("nb") == J, "no label, nothing removed"
    raw = json.loads(host.blogs.read_text())
    del raw["nb"]["link"], raw["nb"]["digest"]  # a record from before labels
    host.blogs.write_text(json.dumps(raw))
    resp = await host.take_down("nb", "admin-anything")
    assert (resp.status_code, resp.json()) == (412, {"current": "other"}), "never a target"
    plain = await host.client.delete("/admin/notebooks/nb", headers={**AUTH, "If-Match": "x"})
    assert plain.json()["deleted"], "the plain delete ignores If-Match, as before"


async def test_a_stale_or_repeated_take_down_leaves_a_later_publication_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    record_k = await _pub(host, "nb", K)
    resp = await host.take_down("nb", record_j.link)
    assert (resp.status_code, resp.json()) == (412, {"current": "other"})
    assert await host.served("nb") == K
    assert (await host.take_down("nb", record_k.link)).status_code == 200  # its answer is lost
    resp = await host.take_down("nb", record_k.link)
    assert (resp.status_code, resp.json()) == (412, {"current": "none"})
    record_l = await _pub(host, "nb", L)
    assert (await host.client.delete("/admin/notebooks/nb", headers=AUTH)).json()["deleted"]
    record_l2 = await _pub(host, "nb", L)  # the same bytes again, a new publication
    for stale in (record_k, record_l):
        resp = await host.take_down("nb", stale.link)
        assert (resp.status_code, resp.json()) == (412, {"current": "other"})
    await _assert_still_current(host, "nb", L, record_l2)


async def test_after_a_restart_take_down_works_and_a_crash_window_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = make_host(tmp_path, monkeypatch)
    record_j = await _pub(first, "nb", J)
    second = make_host(tmp_path, monkeypatch, first.ctl)  # a new app over the same folder
    await _assert_still_current(second, "nb", J, record_j)
    record_j = await _pub(second, "nb", J)
    # A crash between a publish's source write and its registration, or a notebook
    # that rewrote its own source: the file is not the one the record describes.
    second.paths("nb").notebook.write_bytes(K)
    third = make_host(tmp_path, monkeypatch, first.ctl)
    started = len(first.ctl.spawn_source)
    with pytest.raises(HTTPException) as refused:
        await third.served("nb")
    assert refused.value.status_code == 503 and "Retry-After" in (refused.value.headers or {})
    assert len(first.ctl.spawn_source) == started, "the unverified source is never started"
    resp = await third.take_down("nb", record_j.link)
    assert (resp.status_code, resp.json()["current"]) == (409, "unknown")
    with monkeypatch.context() as m:
        m.setattr(admin_mod, "published_digest", _fails)  # the source cannot be read at all
        resp = await third.take_down("nb", record_j.link)
    assert (resp.status_code, resp.json()["current"]) == (409, "unknown")
    assert third.source("nb") == K, "nothing removed"
    record_l = await _pub(third, "nb", L)  # the next publish repairs it
    assert await third.served("nb") == L
    with monkeypatch.context() as m:
        m.setattr(admin_mod, "unregister_blog", _fails)  # stopped after its files went
        resp = await third.take_down("nb", record_l.link)
    assert (resp.status_code, resp.json()["current"]) == (409, "unknown")
    assert not third.paths("nb").root.exists() and load_blogs(third.blogs)["nb"] == record_l
    fourth = make_host(tmp_path, monkeypatch, first.ctl)
    assert (await fourth.take_down("nb", record_l.link)).status_code == 200
    _assert_gone(fourth, "nb")


async def test_a_record_deleted_by_hand_with_its_files_left_is_409_never_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    host.blogs.write_text("{}")
    restarted = make_host(tmp_path, monkeypatch, host.ctl)
    for h in (host, restarted):  # with its process tracked, then with nothing tracked
        resp = await h.take_down("nb", record_j.link)
        assert (resp.status_code, resp.json()["current"]) == (409, "unknown")
    assert host.source("nb") == J, "nothing removed"


async def test_a_dead_editor_is_not_reported_as_an_editable_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    assert (await host.publish("nb", K, editable=True)).status_code == 200
    editor: Any = host.state.processes["nb"].process
    editor.poll.return_value = 1  # the editor died
    resp = await host.take_down("nb", record_j.link)
    assert (resp.status_code, resp.json()["current"]) == (409, "unknown")


async def test_conditional_delete_never_confirms_failed_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    host.ctl.kill_fails = True
    resp = await host.take_down("nb", record_j.link)
    assert (resp.status_code, resp.json()["current"]) == (409, "unknown")
    assert host.state.processes["nb"].is_alive() and "nb" in load_blogs(host.blogs)
    host.ctl.kill_fails = False

    def removed_but_a_process_survived(*args: Any, **kwargs: Any) -> bool:
        jail_mod.remove_slug_tree(*args, **kwargs)
        return False

    for stage, fault in (
        ("snapshot_pids", _fails),
        ("remove_slug_tree", removed_but_a_process_survived),
        ("unregister_blog", _fails),
    ):
        with monkeypatch.context() as m:
            m.setattr(host.state if stage == "snapshot_pids" else admin_mod, stage, fault)
            resp = await host.take_down("nb", record_j.link)
        assert (resp.status_code, resp.json()["current"]) == (409, "unknown"), stage
        assert load_blogs(host.blogs)["nb"] == record_j, "the record stays until the files are gone"
    assert not host.paths("nb").root.exists()
    assert (await host.take_down("nb", record_j.link)).status_code == 200, (
        "the same request ends it"
    )
    _assert_gone(host, "nb")


async def test_a_take_down_cancelled_during_the_kill_is_finished_by_the_same_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    gate = host.ctl.kill_gate = threading.Event()
    down = asyncio.create_task(host.take_down("nb", record_j.link))
    assert await asyncio.to_thread(host.ctl.kill_entered.wait, 1)
    down.cancel()
    gate.set()
    with contextlib.suppress(asyncio.CancelledError):
        await down
    assert load_blogs(host.blogs)["nb"] == record_j and host.source("nb") == J
    assert (await host.take_down("nb", record_j.link)).status_code == 200


async def test_a_take_down_waits_for_a_publish_holding_the_name_then_answers_about_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    host.ctl.block = asyncio.Event()
    host.ctl.entered.clear()
    publish_k = asyncio.create_task(host.publish("nb", K))
    await asyncio.wait_for(host.ctl.entered.wait(), 1)
    down = asyncio.create_task(host.take_down("nb", record_j.link))
    await asyncio.sleep(0.05)
    assert not down.done(), "the take-down waits while K holds the name"
    host.ctl.block.set()
    assert (await publish_k).status_code == 200
    resp = await down
    assert (resp.status_code, resp.json()) == (412, {"current": "other"})
    assert host.source("nb") == K


async def test_take_downs_at_once_remove_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = make_host(tmp_path, monkeypatch)
    record_j = await _pub(host, "nb", J)
    answers = await asyncio.gather(*(host.take_down("nb", record_j.link) for _ in range(3)))
    assert sorted(r.status_code for r in answers) == [200, 412, 412]
    assert host.ctl.killed == ["nb"], "exactly one removal"


@pytest.mark.parametrize(
    "why", ["a label but no digest", "rewritten while starting", "a read error"]
)
async def test_a_cold_start_refuses_a_source_its_record_does_not_vouch_for(
    why: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    first = make_host(tmp_path, monkeypatch)
    record_j = await _pub(first, "nb", J)
    if why == "a label but no digest":
        raw = json.loads(first.blogs.read_text())
        raw["nb"]["digest"] = None
        first.blogs.write_text(json.dumps(raw))
    elif why == "rewritten while starting":
        first.ctl.rewrite_on_spawn = b"# rewritten while starting\n"
    else:
        for module in (admin_mod, lazy_mod):
            monkeypatch.setattr(module, "published_digest", _fails)
    host = make_host(tmp_path, monkeypatch, first.ctl)  # restarted: the next visit starts it cold
    with pytest.raises(HTTPException) as refused:
        await host.served("nb")
    assert refused.value.status_code == 503 and "Retry-After" in (refused.value.headers or {})
    assert any(r.levelname == "ERROR" and "'nb'" in r.getMessage() for r in caplog.records)
    assert "nb" not in host.state.processes, "nothing is left that a visitor could reach"
    resp = await host.take_down("nb", record_j.link)
    assert (resp.status_code, resp.json()["current"]) == (409, "unknown")


async def test_a_cancelled_cold_start_leaves_nothing_for_a_visit_already_waiting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    first = make_host(tmp_path, monkeypatch)
    await _pub(first, "nb", J)
    host = make_host(tmp_path, monkeypatch, first.ctl)
    host.ctl.block = asyncio.Event()
    host.ctl.entered.clear()
    async with host.state.lock_for("nb"):  # both visits pass the fast path and queue on the name
        starting = asyncio.create_task(host.served("nb"))
        waiting = asyncio.create_task(host.served("nb"))
        await asyncio.sleep(0)
    await asyncio.wait_for(host.ctl.entered.wait(), 1)
    candidate = host.state.processes["nb"]
    assert not candidate.committed
    gate = host.ctl.kill_gate = threading.Event()
    starting.cancel()
    assert await asyncio.to_thread(host.ctl.kill_entered.wait, 1)
    starting.cancel()  # again, while its kill is still running
    for _ in range(5):
        await asyncio.sleep(0)
    assert not starting.done() and host.state.lock_for("nb").locked(), "the name stays held"
    assert host.state.processes["nb"] is candidate, "its port stays reserved until it stops"
    assert allocate_port(host.state.processes, 8500, 8509) != candidate.port
    gate.set()
    with contextlib.suppress(asyncio.CancelledError):
        await starting
    assert not candidate.is_alive()
    host.ctl.block.set()
    assert await waiting == J, "the waiting visit starts its own, never the cancelled one"
    assert host.state.processes["nb"] is not candidate

    default = host.settings.warm_window_seconds
    # The kill returns or raises; the warm window is the default or keeps notebooks warm forever.
    for outlives_its_kill, window in ((unittest.mock.Mock(), default), (_fails, 0)):
        visit = make_host(tmp_path, monkeypatch, host.ctl)  # restarted: the next visit is cold
        monkeypatch.setattr(visit.settings, "warm_window_seconds", window)
        host.ctl.block = asyncio.Event()
        host.ctl.entered.clear()
        starting = asyncio.create_task(visit.served("nb"))
        await asyncio.wait_for(host.ctl.entered.wait(), 1)
        candidate = visit.state.processes["nb"]
        caplog.clear()
        with monkeypatch.context() as m:
            m.setattr(lazy_mod, "kill", outlives_its_kill)
            starting.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await starting
        assert visit.state.processes["nb"] is candidate and candidate.is_alive(), "never forgotten"
        assert any(r.levelname == "ERROR" and "'nb'" in r.getMessage() for r in caplog.records)
        assert load_pids(visit.settings.resolved_pids_file)["nb"].pid == candidate.process.pid
        with pytest.raises(HTTPException) as busy:
            await visit.served("nb")
        assert busy.value.status_code == 503, "and never served"
        stopped = (await sweep_once(visit.state, now=time.time())).stopped
        assert stopped == [{"slug": "nb", "reason": "unpublished"}], "on the next pass"
        assert "nb" not in visit.state.processes
