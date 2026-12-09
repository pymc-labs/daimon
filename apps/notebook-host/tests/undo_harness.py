"""The notebook host in-process, driven step by step, for the take-back tests.

The admin and upload routes run as written; only the marimo process (a fake
that remembers the source it was started from), its readiness wait, ``kill``
and the clock are replaced. Two steps stand in for a larger path: a visit
(``served``) calls ``lazy_spawn.ensure_running`` as the proxy does, without
the proxy route, since a fake process serves nothing; and a restart (``boot``)
is a new ``AdminState`` and ``boot_recover`` over the same files, not the app's
lifespan, so the data-folder lock, the layout migration and the orphan reap do
not run. Every step is also recorded as the step of
``formal/notebook_undo/NotebookUndo.tla`` it is, so ``trace_check.py`` can ask
TLC whether the model accepts each real run.

Loaded with ``runpy`` (the tests run in importlib mode, so a sibling module is
not importable by name), which is why the tests hold ``Host`` as ``Any``.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import sys
import threading
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, tzinfo
from pathlib import Path
from typing import Any, Self, cast

import httpx
import pytest
from fastapi import FastAPI

SECRET = "test-secret"
SLUG = "nb"
ADMIN = {"Authorization": f"Bearer {SECRET}"}
LINK_SECONDS = 300


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def mint(
    jti: str,
    *,
    exp: int,
    op: str = "notebook",
    gen: str | None = None,
    name: str | None = None,
    slug: str = SLUG,
) -> str:
    payload: dict[str, object] = {
        "slug": slug, "op": op, "name": name, "max_bytes": 1_000_000, "exp": exp, "jti": jti,
    }  # fmt: skip
    if gen is not None:
        payload["gen"] = gen
    body = _b64(json.dumps(payload, separators=(",", ":")).encode())
    sig = hmac.new(SECRET.encode(), body.encode(), hashlib.sha256).digest()
    return f"{body}.{_b64(sig)}"


def source_of(gen: str) -> bytes:
    return f"# {gen}\n".encode()


class FakeProc:
    def __init__(self, served: bytes) -> None:
        self.served = served
        self.pid = 0
        self.dead = False

    def poll(self) -> int | None:
        return 1 if self.dead else None

    def wait(self, timeout: float | None = None) -> int:
        return 0


@dataclass
class Upload:
    gen: str
    task: asyncio.Task[httpx.Response]
    release: asyncio.Event
    boot: int


@dataclass
class Host:
    root: Path
    monkeypatch: pytest.MonkeyPatch
    events: list[dict[str, str]] = field(default_factory=list[dict[str, str]])
    offset: float = 0.0
    ready: list[bool] = field(default_factory=list[bool])
    hold: asyncio.Event | None = None
    spawned: asyncio.Event = field(default_factory=asyncio.Event)
    exps: dict[str, int] = field(default_factory=dict[str, int])
    ages: dict[str, str] = field(default_factory=dict[str, str])
    boots: int = 0
    visiting: bool = False
    quiet: bool = False
    started: dict[str, bool] = field(default_factory=dict[str, bool])
    uploads: list[Upload] = field(default_factory=list[Upload])
    stale: list[asyncio.Task[Any]] = field(default_factory=list[asyncio.Task[Any]])
    editors: set[str] = field(default_factory=set[str])
    editing: str | None = None
    # Called inside the state query, after it read the record and the link
    # history and before it reads the clock (the barrier tests).
    in_query: Callable[[], None] | None = None

    def __post_init__(self) -> None:
        import notebook_host.admin as admin_mod
        import notebook_host.lazy_spawn as lazy_mod
        from notebook_host.config import load_settings

        mp = self.monkeypatch
        mp.setenv("DAIMON_NOTEBOOK__DATA_DIR", str(self.root))
        mp.setenv("DAIMON_NOTEBOOK__ADMIN_SECRET", SECRET)
        mp.setenv("DAIMON_NOTEBOOK__MARIMO_PORT_START", "8500")
        mp.setenv("DAIMON_NOTEBOOK__MARIMO_PORT_END", "8509")
        mp.setenv("DAIMON_NOTEBOOK__ALLOW_UNJAILED_SPAWN", "true")
        mp.setenv("DAIMON_NOTEBOOK__VALIDATE_ON_PUBLISH", "false")
        mp.setenv("DAIMON_NOTEBOOK__ALLOW_EDITABLE", "true")
        self.settings = load_settings(_env_file=None)
        host = self

        class Clock(datetime):
            @classmethod
            def now(cls, tz: tzinfo | None = None) -> Self:
                return cls.fromtimestamp(host.now(), tz=tz)

        mp.setattr(admin_mod, "datetime", Clock)
        mp.setattr(admin_mod, "wait_for_port", self._wait)
        mp.setattr(lazy_mod, "wait_for_port", self._wait)
        mp.setattr(admin_mod, "kill", self._kill)
        mp.setattr(lazy_mod, "kill", self._kill)
        self._record_evidence_steps()
        self.boot(first=True)

    def _record_evidence_steps(self) -> None:
        """Record each step where the host makes it: inside its own synchronous
        stretches, so the order is the host's. A data link's jti starts with D."""
        import notebook_host.admin as admin_mod
        import notebook_host.generations_store as store
        from notebook_host.blogs_store import unregister_blog as unregister

        admit, finish, load = store.admit, store.finish, store.load_links
        acknowledge = store.acknowledge
        decide, query = admin_mod._take_back_now, admin_mod._generation_state

        def admit_hook(path: Path, jti: str, **kw: Any) -> bool:
            before = set(load(path))
            ok = admit(path, jti, **kw)
            for gone in sorted(before - set(load(path))):
                if not gone.startswith("D"):
                    self.events.append({"a": "Forget", "t": gone})
            self.events.append(
                {"a": "DataAdmit"} if jti.startswith("D") else {"a": "Admit", "t": jti}
            )
            return ok

        def finish_hook(path: Path, jti: str, state: Any) -> None:
            was = load(path).get(jti)
            finish(path, jti, state)
            if was is None or was.state != "admitted":
                return
            if jti.startswith("D"):
                self.events.append(
                    {"a": "DataWrite", "r": "done" if state == "committed" else "refused"}
                )
                return
            started = self.started.pop(jti, False)
            if self.editing == jti:
                self.editing = None
            if state == "committed":
                self.events.append({"a": "CommitEnd", "t": jti})
            else:
                self.events.append({"a": "CommitFail" if started else "CommitReject", "t": jti})

        def load_hook(path: Path) -> Any:
            found = load(path)
            caller = sys._getframe(1).f_code.co_name
            if self.in_query is not None and caller == "_generation_state":
                barrier, self.in_query = self.in_query, None
                barrier()
            return found

        def acknowledge_hook(path: Path, jti: str, *, now: int) -> bool:
            before = set(load(path))
            acked = acknowledge(path, jti, now=now)
            if acked:
                self.events.append({"a": "Ack"})
                for gone in sorted(before - set(load(path))):
                    if not gone.startswith("D"):
                        self.events.append({"a": "Forget", "t": gone})
            return acked

        def unregister_hook(path: Path, slug: str) -> bool:
            if self.editing is not None:
                self.events.append({"a": "CommitSwap", "t": self.editing})
            return unregister(path, slug)

        def decide_hook(*args: Any) -> Any:
            result, live = decide(*args)
            self.events.append({"a": "TakeBack", "ans": result})
            return result, live

        def query_hook(*args: Any) -> Any:
            found = query(*args)
            if args[2] != "G1":  # the model's query is about G1; another's reads nothing
                return found
            said = {"live": "published", "uploading": "pending", "unused": "pending"}
            self.events.append({"a": "Says", "s": said.get(found.state, found.state)})
            return found

        mp = self.monkeypatch
        mp.setattr(store, "admit", admit_hook)
        mp.setattr(store, "finish", finish_hook)
        mp.setattr(store, "load_links", load_hook)
        mp.setattr(store, "acknowledge", acknowledge_hook)
        mp.setattr(admin_mod, "unregister_blog", unregister_hook)
        mp.setattr(admin_mod, "_take_back_now", decide_hook)
        mp.setattr(admin_mod, "_generation_state", query_hook)

    # ---- the process --------------------------------------------------------
    def now(self) -> float:
        return datetime.now(UTC).timestamp() + self.offset

    def boot(self, *, first: bool = False, recorded: bool = True) -> None:
        """A restart over the same files: new in-memory state, so processes and
        requests in flight are gone, then ``boot_recover``. ``recorded`` False:
        the caller records the restart as part of its own step."""
        from notebook_host.admin import AdminState, Spawner, boot_recover, create_admin_router
        from notebook_host.proxy import create_proxy_router

        self.state = AdminState(
            settings=self.settings, processes={}, spawner=cast("Spawner", self._spawn)
        )
        if not first:
            boot_recover(self.settings)
            if recorded:
                self.events.append({"a": "Restart"})
            self.boots += 1
        app = FastAPI()
        app.include_router(create_admin_router(self.state))
        app.include_router(create_proxy_router(self.state))
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://host"
        )

    def _spawn(self, slug: str, paths: Any, port: int, **_: Any) -> FakeProc:
        served = paths.notebook.read_bytes()
        if self.visiting:
            self.events.append({"a": "LazyStart"})
        elif not self.quiet:
            gen = served.decode()[2:].strip()
            self.started[gen] = True
            if gen in self.editors:
                self.editing = gen
            self.events.append({"a": "CommitStart", "t": gen})
            self.spawned.set()
        return FakeProc(served)

    async def _wait(self, *_: Any, **__: Any) -> bool:
        if self.hold is not None and not self.visiting:
            await self.hold.wait()
        return self.ready.pop(0) if self.ready else True

    @staticmethod
    def _kill(np: Any) -> None:
        np.process.dead = True

    # ---- time ---------------------------------------------------------------
    def exp_of(self, gen: str) -> int:
        if gen not in self.exps:
            self.exps[gen] = int(self.now()) + LINK_SECONDS
            self.ages[gen] = "fresh"
        return self.exps[gen]

    def advance(self, seconds: float) -> None:
        """Move the host's clock; each link that crosses its expiry, or the end
        of its kept history, takes the model's Expire or Age step."""
        from notebook_host.generations_store import HISTORY_SECONDS

        self.offset += seconds
        for gen, exp in self.exps.items():
            if self.ages[gen] == "fresh" and self.now() >= exp:
                self.ages[gen] = "expired"
                self.events.append(
                    {"a": "DExpire"} if gen.startswith("D") else {"a": "Expire", "t": gen}
                )
            if gen.startswith("D"):
                continue
            if self.ages[gen] == "expired" and self.now() >= exp + HISTORY_SECONDS:
                self.ages[gen] = "old"
                self.events.append({"a": "Age", "t": gen})

    # ---- steps --------------------------------------------------------------
    def links(self) -> dict[str, Any]:
        from notebook_host.generations_store import load_links

        return load_links(self.settings.resolved_generations_file)

    async def start_upload(
        self, gen: str, *, editor: bool = False, bound: str | None = None
    ) -> Upload:
        """PUT the upload with its body held: admission done, nothing committed.

        ``editor``: published for editing. A ``gen`` starting with D is a data
        file bound to the generation ``bound`` (None: a link from before links
        were bound)."""
        exp = self.exp_of(gen)
        release = asyncio.Event()
        data = gen.startswith("D")
        if editor:
            self.editors.add(gen)

        async def body() -> AsyncIterator[bytes]:
            await release.wait()
            yield source_of(gen)

        mark = len(self.events)
        admitted = {"a": "DataAdmit"} if data else {"a": "Admit", "t": gen}
        op = "data" if data else "notebook_edit" if editor else "notebook"
        token = mint(gen, exp=exp, op=op, gen=bound, name="table.csv" if data else None)
        task = asyncio.create_task(self.client.put(f"/upload/{token}", content=body()))
        for _ in range(500):
            if admitted in self.events[mark:] or task.done():
                break
            await asyncio.sleep(0)
        if admitted not in self.events[mark:]:
            assert task.done(), "the upload neither was admitted nor refused"
            self.events.append(admitted)  # refused before its admission was recorded
        up = Upload(gen, task, release, self.boots)
        self.uploads.append(up)
        return up

    async def finish_upload(self, up: Upload, *, ready: bool = True) -> int:
        """Send the body and wait for the answer: 200, 409 (taken back), 504."""
        if up.boot != self.boots:
            return 0  # its request died with the host
        if up.task.done():
            return up.task.result().status_code  # refused at admission
        self.ready.append(ready)
        up.release.set()
        return (await up.task).status_code

    async def crash_inside_commit(self, up: Upload) -> None:
        """Send the body, let the commit write and start, then the host dies."""
        self.hold = asyncio.Event()
        self.spawned.clear()
        up.release.set()
        for _ in range(500):
            if self.spawned.is_set() or up.task.done():
                break
            await asyncio.sleep(0)
        self.hold = None
        if up.task.done():
            return  # refused at the lock (taken back): nothing to cut short
        assert self.spawned.is_set(), "the commit never started"
        self.boot()

    def crash_inside_take_back(self, gen: str) -> str:
        """A take-back of a live ``gen`` keeps its result, then the host dies
        before the removal: the model's ``TakeBackCut``, restart included."""
        import notebook_host.admin as admin_mod

        decide = vars(admin_mod)["_take_back_now"]  # the hook, so the step is recorded
        result, live = decide(self.state, SLUG, gen, self.exp_of(gen))
        assert live, "only a live notebook has a removal to cut short"
        assert self.events.pop() == {"a": "TakeBack", "ans": result}
        self.events.append({"a": "TakeBackCut", "ans": result})
        self.boot(recorded=False)
        return result

    async def publish_admin(self) -> str:
        self.quiet = True
        try:
            r = await self.client.put(
                f"/admin/notebooks/{SLUG}", json={"source": source_of("A").decode()}, headers=ADMIN
            )
        finally:
            self.quiet = False
        assert r.status_code == 200, r.text
        self.events.append({"a": "AdminPublish"})
        return str(r.json()["generation"])

    async def take_back(self, gen: str, *, press: str = "p1") -> dict[str, Any]:
        r = await self.client.post(
            f"/admin/notebooks/{SLUG}/take-back",
            json={"generation": gen, "exp": self.exp_of(gen)},
            headers=ADMIN,
        )
        assert r.status_code == 200, r.text
        return cast("dict[str, Any]", r.json())

    async def ack(self, gen: str) -> bool:
        r = await self.client.post(f"/admin/notebooks/{SLUG}/generations/{gen}/ack", headers=ADMIN)
        assert r.status_code == 200, r.text
        return bool(r.json()["acknowledged"])

    async def says(self, gen: str) -> str:
        r = await self.client.get(
            f"/admin/notebooks/{SLUG}/generations/{gen}",
            params={"exp": self.exp_of(gen)},
            headers=ADMIN,
        )
        assert r.status_code == 200, r.text
        return str(r.json()["state"])

    def on_thread(self) -> bool:
        """Whether this runs off the event loop's thread (a sync route's worker)."""
        return threading.current_thread() is not threading.main_thread()

    async def served(self) -> str:
        """What a visitor holding the link gets: the generation, or "none". The
        running process, else what ``ensure_running`` starts."""
        from notebook_host.lazy_spawn import ensure_running

        np = self.state.processes.get(SLUG)
        if np is None or not np.is_alive():
            self.visiting = True
            try:
                np = await ensure_running(self.state, SLUG, now=self.now())
            finally:
                self.visiting = False
        served = cast("FakeProc | None", None if np is None else np.process)
        gen = "none" if served is None else served.served.decode()[2:].strip()
        self.events.append({"a": "See", "g": "A" if gen == "A" else gen})
        return gen

    async def close(self) -> None:
        for task in [*self.stale, *(u.task for u in self.uploads)]:
            if not task.done():
                task.cancel()
        await asyncio.gather(*self.stale, *(u.task for u in self.uploads), return_exceptions=True)
        await self.client.aclose()
