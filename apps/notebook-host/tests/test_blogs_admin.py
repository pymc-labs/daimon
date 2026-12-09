"""Tests for the /admin/blogs/* routes (run-mode, persistent blogs)."""

from __future__ import annotations

import runpy
import subprocess
import unittest.mock
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from notebook_host.jail import SlugPaths, get_slug_paths

# `--import-mode=importlib` (root pyproject.toml) doesn't add this directory
# to sys.path, and there's no `__init__.py` here (one would collide with the
# top-level `tests` package name already claimed by `packages/core/tests`).
# `runpy` loads `conftest.py` by file path without touching sys.path or
# sys.modules, so a full monorepo `pytest` collection can't collide with
# similar sys.path tricks in other adapters' tests (see
# `packages/adapters/mcp/tests/tools/conftest.py`).
set_unjailed_test_env: Callable[[pytest.MonkeyPatch], None] = runpy.run_path(
    str(Path(__file__).parent / "conftest.py")
)["set_unjailed_test_env"]

AUTH = "Bearer test-secret"


def _make_blog_app(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[TestClient, Any, list[tuple[str, SlugPaths, int, str]]]:
    """App with a stub spawner that records mode. Returns (client, state, calls)."""
    import notebook_host.admin as admin_mod
    from notebook_host.admin import AdminState, create_admin_router
    from notebook_host.config import load_settings

    monkeypatch.setenv("DAIMON_NOTEBOOK__DATA_DIR", str(tmp_path))
    monkeypatch.setenv("DAIMON_NOTEBOOK__ADMIN_SECRET", "test-secret")
    monkeypatch.setenv("DAIMON_NOTEBOOK__MARIMO_PORT_START", "8500")
    monkeypatch.setenv("DAIMON_NOTEBOOK__MARIMO_PORT_END", "8503")
    monkeypatch.setenv("DAIMON_NOTEBOOK__SPAWN_TIMEOUT_SECONDS", "2.0")
    set_unjailed_test_env(monkeypatch)
    settings = load_settings(_env_file=None)

    calls: list[tuple[str, SlugPaths, int, str]] = []

    def spawner(
        slug: str,
        paths: SlugPaths,
        port: int,
        *,
        access_token: str = "",
        mode: str = "edit",
        jail_uid: int | None = None,
    ) -> subprocess.Popen[bytes]:
        calls.append((slug, paths, port, mode))
        proc: unittest.mock.MagicMock = unittest.mock.MagicMock(spec=subprocess.Popen)
        proc.poll.return_value = None  # alive
        proc.pid = 4321

        def wait(timeout: float | None = None) -> int:  # ends it, as a real wait after kill does
            proc.poll.return_value = -15
            return -15

        proc.wait.side_effect = wait
        return proc  # type: ignore[return-value]

    async def _fake_wait(port: int, slug: str, timeout_s: float, *, access_token: str = "") -> bool:
        return True

    monkeypatch.setattr(admin_mod, "wait_for_port", _fake_wait)

    state = AdminState(settings=settings, processes={}, spawner=spawner, validator=None)
    app = FastAPI()
    app.include_router(create_admin_router(state))
    return TestClient(app, raise_server_exceptions=True), state, calls


def test_put_blog_spawns_run_mode_and_registers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from notebook_host.blogs_store import load_blogs

    client, _state, calls = _make_blog_app(tmp_path, monkeypatch)
    r = client.put(
        "/admin/blogs/pre-radar",
        json={"source": "import marimo as mo\napp = mo.App()"},
        headers={"Authorization": AUTH},
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["slug"] == "pre-radar"
    assert body["expires_at"] is None, "blogs are permanent — no expiry"
    assert body["permanent"] is True
    assert calls[0][3] == "run", "blog publish must spawn in run mode"
    registry = load_blogs(tmp_path / "blogs.json")
    assert "pre-radar" in registry, "a published blog must be recorded in the registry"


def test_put_blog_requires_bearer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    client, _state, _calls = _make_blog_app(tmp_path, monkeypatch)
    r = client.put("/admin/blogs/pre-x", json={"source": "x"})
    assert r.status_code == 401, "blog routes must require the admin bearer"


def test_list_blogs_returns_registered_with_liveness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, _state, _calls = _make_blog_app(tmp_path, monkeypatch)
    client.put(
        "/admin/blogs/pre-radar",
        json={"source": "import marimo as mo\napp = mo.App()"},
        headers={"Authorization": AUTH},
    )
    r = client.get("/admin/blogs", headers={"Authorization": AUTH})
    assert r.status_code == 200, r.text
    blogs = r.json()["blogs"]
    assert len(blogs) == 1
    assert blogs[0]["slug"] == "pre-radar"
    assert blogs[0]["alive"] is True, "a freshly spawned blog should report alive"


def test_delete_blog_unregisters_and_kills(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from notebook_host.blogs_store import load_blogs

    client, state, _calls = _make_blog_app(tmp_path, monkeypatch)
    client.put(
        "/admin/blogs/pre-radar",
        json={"source": "import marimo as mo\napp = mo.App()"},
        headers={"Authorization": AUTH},
    )
    r = client.delete("/admin/blogs/pre-radar", headers={"Authorization": AUTH})
    assert r.status_code == 204, r.text
    assert "pre-radar" not in load_blogs(tmp_path / "blogs.json"), (
        "delete must drop the registry entry"
    )
    assert "pre-radar" not in state.processes, "delete must drop the tracked process"
    assert not get_slug_paths(tmp_path, "pre-radar").notebook.exists(), (
        "delete must remove the source file"
    )


def test_delete_notebook_route_also_unregisters_a_blog(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One delete route handles both kinds — including the blog registry.

    Callers see a single kind of thing ("something I published"), so they get a
    single delete. If this route killed the process without dropping the record,
    the sweep's self-heal would read the registry and respawn the blog.
    """
    from notebook_host.blogs_store import load_blogs

    client, state, _calls = _make_blog_app(tmp_path, monkeypatch)
    client.put(
        "/admin/blogs/pre-radar",
        json={"source": "import marimo as mo\napp = mo.App()"},
        headers={"Authorization": AUTH},
    )

    r = client.delete("/admin/notebooks/pre-radar", headers={"Authorization": AUTH})

    assert r.status_code == 200 and r.json()["deleted"] is True, r.text
    assert "pre-radar" not in load_blogs(tmp_path / "blogs.json"), (
        "the notebooks route must drop the blog record too, or the sweep respawns it"
    )
    assert "pre-radar" not in state.processes, "delete must drop the tracked process"


def test_tenant_delete_removes_what_a_request_published_under_that_tenant(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A publish that names a tenant is found by the tenant delete; others are not."""
    from notebook_host.blogs_store import load_blogs

    client, state, _calls = _make_blog_app(tmp_path, monkeypatch)
    mine, other = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"
    source = "import marimo as mo\napp = mo.App()"
    client.put(
        "/admin/blogs/mine",
        json={"source": source, "tenant": mine},
        headers={"Authorization": AUTH},
    )
    client.put(
        "/admin/notebooks/scratch",
        json={"source": source, "tenant": mine},
        headers={"Authorization": AUTH},
    )
    client.put(
        "/admin/blogs/theirs",
        json={"source": source, "tenant": other},
        headers={"Authorization": AUTH},
    )
    client.put("/admin/blogs/untagged", json={"source": source}, headers={"Authorization": AUTH})

    r = client.delete(f"/admin/tenants/{mine.upper()}/notebooks", headers={"Authorization": AUTH})

    assert r.json() == {"deleted": 2}, "an upper-case id still names the tenant"
    assert set(load_blogs(tmp_path / "blogs.json")) == {"theirs", "untagged"}
    assert set(state.processes) == {"theirs", "untagged"}, "the stopped processes are dropped"
    assert not get_slug_paths(tmp_path, "mine").notebook.exists()


def test_tenant_delete_needs_the_bearer_and_a_tenant_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, _state, _calls = _make_blog_app(tmp_path, monkeypatch)

    assert (
        client.delete("/admin/tenants/11111111-1111-4111-8111-111111111111/notebooks").status_code
        == 401
    )
    bad = client.delete("/admin/tenants/not-a-uuid/notebooks", headers={"Authorization": AUTH})
    assert bad.status_code == 422, "a malformed id is refused, never treated as a match-all"
    empty = client.delete(
        "/admin/tenants/11111111-1111-4111-8111-111111111111/notebooks",
        headers={"Authorization": AUTH},
    )
    assert empty.json() == {"deleted": 0}
