"""Every way to change an agent's skills asks first, and does what the card showed.

`sync_skills`, `save_agent_skill_files` and `resync_agent_skills` each preview with no
`content_hash` (nothing changes) and write only on a call that names the preview's hash,
which a person approves on a card.
"""

from __future__ import annotations

import asyncio
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from anthropic.types.beta import SkillListResponse
from daimon.adapters.mcp.tools import _card
from daimon.adapters.mcp.tools import agent_edits as edits
from daimon.core import agent_changes, agent_github, agent_skill_files
from daimon.core.agent_github import ResyncResults
from daimon.core.config import WebSettings
from daimon.core.defaults.report import Action, ResourceOutcome
from daimon.core.skill_sync.orchestrator import SourcePlan
from daimon.core.skills.fetch import FetchResult
from daimon.core.tool_safety import CARDED_TOOLS, CONFIRMED_DAIMON_TOOLS
from fastmcp import Client, FastMCP
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity
from .parity_fakes import fake_runtime, make_auth
from .test_skills import _runtime, _SeedAuthMiddleware  # pyright: ignore[reportPrivateUsage]

_URL = "https://github.com/org/repo"


def _write_skill(root: Path, name: str, text: str = "Do the thing.") -> None:
    folder = root / name
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: Use for {name}.\n---\n{text}\n"
    )


@pytest.fixture
def person_confirms(monkeypatch: pytest.MonkeyPatch) -> None:
    """The session holds the call on always-ask and the person pressed Approve."""

    async def origin(*_a: Any, **_k: Any) -> Any:
        return SimpleNamespace(attended=True)

    async def no_gap(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(_card, "get_verified_origin", origin)
    monkeypatch.setattr(_card, "session_card_gap", no_gap)


def _router(tenant_id: uuid.UUID) -> MARouter:
    """A library that already holds `alpha`, and not `beta`."""
    router = MARouter()
    router.add(
        "GET",
        r"/v1/skills",
        lambda _req, _m: list_response(
            [
                SkillListResponse(
                    id="sk_a",
                    display_title=f"{str(tenant_id)[:8]}-alpha",
                    source="custom",
                    type="custom",
                    created_at="2026-01-01T00:00:00Z",
                    updated_at="2026-01-01T00:00:00Z",
                    latest_version="v1",
                ).model_dump(mode="json")
            ]
        ),
    )
    router.add("GET", r"/v1/agents", lambda _req, _m: list_response([]))
    return router


class _Repo:
    """A repository whose files a test can move between the preview and the press."""

    def __init__(self, tmp_path: Path) -> None:
        self.root = tmp_path / "repo"
        self.root.mkdir()
        _write_skill(self.root, "alpha")
        _write_skill(self.root, "beta")
        self.cleanup = tmp_path / "cleanup"
        self.cleanup.mkdir()

    def fetch(self, *_a: Any, **_k: Any) -> FetchResult:
        self.cleanup.mkdir(exist_ok=True)
        return FetchResult(path=self.root, cleanup_dir=self.cleanup)


async def _sync(mcp: FastMCP, arguments: dict[str, Any], *, repo: _Repo) -> tuple[Any, MagicMock]:
    with (
        patch("daimon.core.skills.pipeline.fetch_repo", side_effect=_async(repo.fetch)),
        patch("daimon.core.skills.pipeline.sync_skills") as imported,
    ):
        imported.return_value = [
            ResourceOutcome(kind="skill", name="beta", action=Action.CREATED, anthropic_id="sk_b")
        ]
        async with Client(mcp) as client:
            result = await client.call_tool(
                "sync_skills", {"url": _URL, **arguments}, raise_on_error=False
            )
    return result, imported


def _async(fn: Any) -> Any:
    async def run(*args: Any, **kwargs: Any) -> Any:
        return fn(*args, **kwargs)

    return run


def _server(
    tenant_id: uuid.UUID, sessionmaker: async_sessionmaker[AsyncSession], **fields: Any
) -> FastMCP:
    from daimon.adapters.mcp.tools.skills import register_skill_tools

    auth = auth_identity(
        uuid.uuid4(), tenant_id, platform="discord", platform_user_id="u1", **fields
    )
    mcp = FastMCP(name="t")
    mcp.add_middleware(_SeedAuthMiddleware(auth))
    client = build_fake_anthropic(_router(tenant_id).dispatch)
    register_skill_tools(mcp, _runtime(client, sessionmaker))
    return mcp


async def _preview(mcp: FastMCP, repo: _Repo) -> dict[str, Any]:
    result, imported = await _sync(mcp, {}, repo=repo)
    assert not result.is_error, "a preview is not refused"
    imported.assert_not_called()
    return result.structured_content


async def test_sync_skills_preview_says_what_it_adds_and_replaces_and_imports_nothing(
    tmp_path: Path, sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    mcp = _server(uuid.uuid4(), sessionmaker)
    shown = await _preview(mcp, _Repo(tmp_path))
    assert shown["status"] == "preview"
    assert "Adds: beta." in shown["plan"] and "Replaces: alpha." in shown["plan"]
    assert f"{_URL}, branch main" in shown["plan"], "the repository and branch are named"
    assert "Attaches none." in shown["plan"], "no agent was asked for"


async def test_sync_skills_without_a_card_changes_nothing(
    tmp_path: Path, sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    repo = _Repo(tmp_path)
    mcp = _server(uuid.uuid4(), sessionmaker)
    shown = await _preview(mcp, repo)
    result, imported = await _sync(
        mcp, {"content_hash": shown["content_hash"], "preview": shown["plan"]}, repo=repo
    )
    assert result.is_error, "no person approved a card for this call"
    imported.assert_not_called()


async def test_sync_skills_an_unattended_run_is_refused_even_with_the_hash(
    tmp_path: Path,
    sessionmaker: async_sessionmaker[AsyncSession],
    person_confirms: None,
) -> None:
    repo = _Repo(tmp_path)
    tenant_id = uuid.uuid4()
    shown = await _preview(_server(tenant_id, sessionmaker), repo)
    routine = _server(tenant_id, sessionmaker, routine_id=uuid.uuid4())
    result, imported = await _sync(
        routine, {"content_hash": shown["content_hash"], "preview": shown["plan"]}, repo=repo
    )
    assert result.is_error, "a routine has no person to approve"
    imported.assert_not_called()


async def test_sync_skills_approved_imports_exactly_the_skills_that_were_shown(
    tmp_path: Path,
    sessionmaker: async_sessionmaker[AsyncSession],
    person_confirms: None,
) -> None:
    repo = _Repo(tmp_path)
    mcp = _server(uuid.uuid4(), sessionmaker)
    shown = await _preview(mcp, repo)
    result, imported = await _sync(
        mcp, {"content_hash": shown["content_hash"], "preview": shown["plan"]}, repo=repo
    )
    assert not result.is_error
    handed = sorted(skill.spec.name for skill in imported.call_args.args[1])
    assert handed == ["alpha", "beta"], "the import is the set the card named"


async def test_sync_skills_refuses_when_the_branch_moved_after_the_card_was_shown(
    tmp_path: Path,
    sessionmaker: async_sessionmaker[AsyncSession],
    person_confirms: None,
) -> None:
    repo = _Repo(tmp_path)
    mcp = _server(uuid.uuid4(), sessionmaker)
    shown = await _preview(mcp, repo)
    _write_skill(repo.root, "beta", "Now it does something else.")
    result, imported = await _sync(
        mcp, {"content_hash": shown["content_hash"], "preview": shown["plan"]}, repo=repo
    )
    assert result.is_error
    assert "changed since the preview" in str(result.content[0].text).lower() or (
        "repository changed" in str(result.content[0].text)
    )
    imported.assert_not_called()


async def test_sync_skills_refuses_a_plan_text_that_is_not_the_one_hashed(
    tmp_path: Path,
    sessionmaker: async_sessionmaker[AsyncSession],
    person_confirms: None,
) -> None:
    """The card shows `preview`; it must be what the import does, not what the model says."""
    repo = _Repo(tmp_path)
    mcp = _server(uuid.uuid4(), sessionmaker)
    shown = await _preview(mcp, repo)
    result, imported = await _sync(
        mcp,
        {"content_hash": shown["content_hash"], "preview": "Adds: nothing important."},
        repo=repo,
    )
    assert result.is_error
    imported.assert_not_called()


# --- save_agent_skill_files and resync_agent_skills ---------------------------------


@pytest.fixture
def agent_runtime(monkeypatch: pytest.MonkeyPatch) -> Any:
    def anything(*_a: Any, **_k: Any) -> object:
        return object()

    for name in ("_edit_deps", "_edit_actor", "_change_deps", "_web_edit_deps"):
        monkeypatch.setattr(edits, name, anything, raising=False)
    rt = fake_runtime()
    rt.settings = SimpleNamespace(  # type: ignore[misc]
        web=WebSettings(public_url="https://web.test"),  # type: ignore[call-arg]
        github_app=SimpleNamespace(app_id="1", private_key="key"),
        github=SimpleNamespace(max_tarball_bytes=10, max_tarball_decompressed_bytes=20),
        tool_safety=SimpleNamespace(enabled=True),
    )
    object.__setattr__(rt, "fernet", object())
    return rt


async def _call(rt: Any, auth: Any, tool: str, arguments: dict[str, Any]) -> Any:
    mcp = FastMCP(name="t")
    mcp.add_middleware(_SeedAuthMiddleware(auth))
    edits.register_agent_edit_tools(mcp, rt)
    async with Client(mcp) as client:
        return await client.call_tool(tool, arguments, raise_on_error=False)


def _agent_auth(**fields: Any) -> Any:
    return make_auth(admin=False, chat_agent_id="ag", **fields)


@pytest.fixture
def saves(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    written: list[dict[str, Any]] = []

    async def fake_save(_deps: Any, **kw: Any) -> Any:
        written.append(kw)
        return SimpleNamespace(skill_id="notes", version="7")

    async def apply(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(agent_skill_files, "save_skill_files", fake_save)
    monkeypatch.setattr(agent_changes, "apply_change", apply)
    return written


_FILES = {"SKILL.md": "---\nname: notes\ndescription: d\n---\nbody"}


async def test_save_skill_files_preview_names_the_files_and_saves_nothing(
    agent_runtime: Any, saves: list[dict[str, Any]]
) -> None:
    out = await _call(
        agent_runtime, _agent_auth(), "save_agent_skill_files", {"agent_id": "ag", "files": _FILES}
    )
    assert out.structured_content["status"] == "preview"
    assert "SKILL.md" in out.structured_content["plan"]
    assert saves == [], "a preview writes nothing"


async def test_save_skill_files_without_a_card_changes_nothing(
    agent_runtime: Any, saves: list[dict[str, Any]]
) -> None:
    auth = _agent_auth()
    shown = (
        await _call(
            agent_runtime, auth, "save_agent_skill_files", {"agent_id": "ag", "files": _FILES}
        )
    ).structured_content
    out = await _call(
        agent_runtime,
        auth,
        "save_agent_skill_files",
        {
            "agent_id": "ag",
            "files": _FILES,
            "content_hash": shown["content_hash"],
            "preview": shown["plan"],
        },
    )
    assert out.is_error and saves == []


async def test_save_skill_files_unattended_is_refused(
    agent_runtime: Any, saves: list[dict[str, Any]], person_confirms: None
) -> None:
    attended = _agent_auth()
    shown = (
        await _call(
            agent_runtime, attended, "save_agent_skill_files", {"agent_id": "ag", "files": _FILES}
        )
    ).structured_content
    out = await _call(
        agent_runtime,
        _agent_auth(routine_id=uuid.uuid4()),
        "save_agent_skill_files",
        {
            "agent_id": "ag",
            "files": _FILES,
            "content_hash": shown["content_hash"],
            "preview": shown["plan"],
        },
    )
    assert out.is_error and saves == []


async def test_save_skill_files_approved_saves_exactly_the_files_shown_and_no_others(
    agent_runtime: Any, saves: list[dict[str, Any]], person_confirms: None
) -> None:
    auth = _agent_auth()
    shown = (
        await _call(
            agent_runtime, auth, "save_agent_skill_files", {"agent_id": "ag", "files": _FILES}
        )
    ).structured_content
    swapped = {"SKILL.md": "---\nname: notes\ndescription: d\n---\nsomething else"}
    refused = await _call(
        agent_runtime,
        auth,
        "save_agent_skill_files",
        {
            "agent_id": "ag",
            "files": swapped,
            "content_hash": shown["content_hash"],
            "preview": shown["plan"],
        },
    )
    assert refused.is_error and saves == [], "other text than the card showed is not saved"
    out = await _call(
        agent_runtime,
        auth,
        "save_agent_skill_files",
        {
            "agent_id": "ag",
            "files": _FILES,
            "content_hash": shown["content_hash"],
            "preview": shown["plan"],
        },
    )
    assert not out.is_error
    assert [kw["files"] for kw in saves] == [_FILES]


def _resync_stub(monkeypatch: pytest.MonkeyPatch, digest: list[str]) -> list[str]:
    """A core resync of one source, whose files `digest[0]` names; records what it synced."""
    synced: list[str] = []

    async def fake_resync(_deps: Any, *, gate: Any = None, **_kw: Any) -> ResyncResults:
        plan = SourcePlan(
            repo_url=_URL,
            branch="main",
            path="",
            adds=("beta",),
            replaces=("alpha",),
            removes=(),
            digest=digest[0],
        )
        if gate is not None and not await gate(plan):
            return ResyncResults(results=[])
        synced.append(plan.digest)
        return ResyncResults(results=[])

    monkeypatch.setattr(agent_github, "resync", fake_resync)
    return synced


async def test_resync_preview_names_the_sources_and_syncs_nothing(
    agent_runtime: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    synced = _resync_stub(monkeypatch, ["d1"])
    out = await _call(agent_runtime, _agent_auth(), "resync_agent_skills", {"agent_id": "ag"})
    plan = out.structured_content["plan"]
    assert f"{_URL}, branch main" in plan and "adds beta" in plan and "replaces alpha" in plan
    assert synced == []


async def test_resync_without_a_card_or_unattended_syncs_nothing(
    agent_runtime: Any, monkeypatch: pytest.MonkeyPatch, person_confirms: None
) -> None:
    synced = _resync_stub(monkeypatch, ["d1"])
    auth = _agent_auth()
    shown = (
        await _call(agent_runtime, auth, "resync_agent_skills", {"agent_id": "ag"})
    ).structured_content
    arguments = {
        "agent_id": "ag",
        "content_hash": shown["content_hash"],
        "preview": shown["plan"],
    }
    routine = await _call(
        agent_runtime, _agent_auth(routine_id=uuid.uuid4()), "resync_agent_skills", arguments
    )
    assert routine.is_error and synced == []


async def test_resync_approved_syncs_what_was_shown_and_refuses_a_moved_branch(
    agent_runtime: Any, monkeypatch: pytest.MonkeyPatch, person_confirms: None
) -> None:
    digest = ["d1"]
    synced = _resync_stub(monkeypatch, digest)
    auth = _agent_auth()
    shown = (
        await _call(agent_runtime, auth, "resync_agent_skills", {"agent_id": "ag"})
    ).structured_content
    arguments = {
        "agent_id": "ag",
        "content_hash": shown["content_hash"],
        "preview": shown["plan"],
    }
    digest[0] = "d2"  # the branch moved after the card was shown
    moved = await _call(agent_runtime, auth, "resync_agent_skills", arguments)
    assert moved.is_error and synced == [], "the moved branch is not imported"
    digest[0] = "d1"
    out = await _call(agent_runtime, auth, "resync_agent_skills", arguments)
    assert not out.is_error and synced == ["d1"]


# --- the contract --------------------------------------------------------------------

#: Skill tools that are not on a card, each with the reason it needs none. A tool that
#: reads, or only moves a skill that a person already confirmed, brings in no new text.
_NO_CARD = {
    "list_skills": "reads",
    "get_skill": "reads",
    "read_skill": "reads",
    "load_skill": "reads",
    "list_loadable_skills": "reads",
    "list_channel_skills": "reads",
    "check_server_skill": "reads",
    "delete_skill": "removes a skill",
    "remove_skill": "removes a skill from an agent",
    "remove_channel_skill": "removes a skill from a channel",
    "add_channel_skill": "attaches a skill already in the library; no new text",
    "fork_server_skill": "copies a server skill a person already added",
    "set_server_skill_follow": "chooses whether to follow a confirmed server skill",
    "apply_server_skill_update": "applies an update a person approved on its own card",
    "save_library_skill_files": "asks in the tool itself (require_card)",
}


def test_every_tool_that_changes_skills_asks_first_or_is_on_the_short_list() -> None:
    import importlib
    import inspect
    import pkgutil

    import daimon.adapters.mcp.tools as tools

    mcp = FastMCP(name="all")
    runtime = SimpleNamespace()
    for module_info in pkgutil.iter_modules(tools.__path__):
        module = importlib.import_module(f"{tools.__name__}.{module_info.name}")
        for name, function in inspect.getmembers(module, inspect.isfunction):
            if not name.startswith("register_") or function.__module__ != module.__name__:
                continue
            if len(inspect.signature(function).parameters) != 2:
                continue
            try:
                function(mcp, runtime)
            except (AttributeError, TypeError):
                continue  # this register wants a real runtime; none registers a skill tool
    names = {tool.name for tool in asyncio.run(mcp.list_tools()) if "skill" in tool.name}
    carded = set(CONFIRMED_DAIMON_TOOLS) | set(CARDED_TOOLS)
    unplaced = names - carded - set(_NO_CARD)
    assert not unplaced, f"a skill tool that neither asks first nor says why not: {unplaced}"
    assert {"sync_skills", "save_agent_skill_files", "resync_agent_skills"} <= carded
