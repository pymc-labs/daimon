"""Every way to change an agent's skills asks first, and does what the card showed.

Each tool previews with no `content_hash` (nothing changes) and writes only on the call that
names the preview's hash, which a person approves on a card. A card is real here: the turn is
a live origin row, and a press is the host gate's consumed approval (`host_confirmed_call`).
"""

from __future__ import annotations

import asyncio
import io
import re
import uuid
import zipfile
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httpx
import pytest
from anthropic.types.beta import SkillListResponse
from anthropic.types.beta.skills import VersionCreateResponse
from cryptography.fernet import Fernet, MultiFernet
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import host_confirmed_call
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import agent_edits, skill_library_edits
from daimon.adapters.mcp.tools.skills import register_skill_tools
from daimon.core.config import Settings
from daimon.core.defaults.metadata import MA_METADATA_KEY_ACCOUNT
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault
from daimon.core.skills.fetch import FetchResult
from daimon.core.skills.write_lock import skill_import_lock
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import bind_origin_session
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from fastmcp import Client, FastMCP
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from mux.testing.isolated_sdk import build_async_anthropic
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..harness import auth_identity, discord_turn_origin
from .test_skills import _SeedAuthMiddleware  # pyright: ignore[reportPrivateUsage]

_URL = "https://github.com/org/repo"
_AGENT = "ag_w"
_NOW = "2026-01-01T00:00:00Z"


def _write_skill(root: Path, name: str, text: str = "Do the thing.") -> None:
    folder = root / name
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: Use for {name}.\n---\n{text}\n"
    )


def _skill_row(tenant_id: uuid.UUID, skill_id: str, name: str) -> dict[str, Any]:
    return SkillListResponse(
        id=skill_id,
        display_title=f"{str(tenant_id)[:8]}-{name}",
        source="custom",
        type="custom",
        created_at=_NOW,
        updated_at=_NOW,
        latest_version="1",
    ).model_dump(mode="json")


@dataclass
class World:
    factory: async_sessionmaker[AsyncSession]
    runtime: McpRuntime
    auth: AuthIdentity
    origin_id: str
    router: MARouter
    writes: list[str] = field(default_factory=list[str])

    @contextmanager
    def pressed(self) -> Iterator[AuthIdentity]:
        """The call the person approved on a card: the gate consumed their press."""
        call_id = uuid.uuid4()
        token = host_confirmed_call.set(call_id)
        try:
            yield replace(self.auth, confirmed_call_id=call_id)
        finally:
            host_confirmed_call.reset(token)

    def routine(self) -> AuthIdentity:
        """The same person's credential inside a routine's run."""
        return replace(self.auth, routine_id=uuid.uuid4())

    async def call(self, auth: AuthIdentity, tool: str, **arguments: Any) -> Any:
        arguments = {"origin_context_id": self.origin_id} | arguments
        mcp = FastMCP(name="t")
        mcp.add_middleware(_SeedAuthMiddleware(auth))
        register_skill_tools(mcp, self.runtime)
        agent_edits.register_agent_edit_tools(mcp, self.runtime)
        skill_library_edits.register_skill_library_edit_tools(mcp, self.runtime)
        async with Client(mcp) as client:
            return await client.call_tool(tool, arguments, raise_on_error=False)


@pytest.fixture
async def world(db_committing_engine: AsyncEngine, db_clean: None) -> AsyncIterator[World]:
    db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
        await set_role(db, account.id, Role.ADMIN)
        await make_platform_principal(
            db, platform="discord", external_id="123", tenant=tenant, account=account
        )
        await create_thread_session(
            db,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="T_THREAD",
            channel_id="C_PARENT",
            account_id=account.id,
            ma_session_id="session-bound",
            ma_agent_id=_AGENT,
        )
    router = MARouter()
    helper = ma_agent(
        id=_AGENT,
        tenant_id=str(tenant.id),
        name="helper",
        metadata={MA_METADATA_KEY_ACCOUNT: str(account.id)},
        skills=[
            {"type": "custom", "skill_id": "sk_h", "version": "latest"},
            {"type": "custom", "skill_id": "sk_r1", "version": "1"},
            {"type": "custom", "skill_id": "sk_r2", "version": "1"},
        ],
    )
    router.add_agent(helper)
    router.add_agent_list(helper)
    router.add(
        "POST",
        rf"/v1/agents/{_AGENT}",
        lambda _r, _m: httpx.Response(200, json=helper.model_dump(mode="json")),
    )
    router.add(
        "GET",
        r"/v1/skills",
        lambda _r, _m: list_response(
            [
                _skill_row(tenant.id, "sk_a", "alpha"),
                _skill_row(tenant.id, "sk_n", "notes"),
                _skill_row(tenant.id, "sk_h", "helper/journal"),
            ]
        ),
    )
    router.add("GET", r"/v1/skills/[^/]+/versions", lambda _r, _m: list_response([]))
    settings = Settings(
        _env_file=None,  # pyright: ignore[reportCallIssue]
        database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
        mcp={"public_url": "https://os.example/mcp"},  # pyright: ignore[reportArgumentType]
    )
    runtime = McpRuntime(
        session_factory=db_session_factory,
        client=build_fake_anthropic(router.dispatch),
        settings=settings,
        deployment_default=DeploymentDefault(),
    )
    async with (
        discord_turn_origin(
            db_session_factory,
            tenant,
            account,
            responder_ma_agent_id=_AGENT,
            responder_name="helper",
            chat_session_id="grant",
        ) as origin,
    ):
        async with db_session_factory.begin() as db:
            await bind_origin_session(
                db,
                origin_id=origin.id,
                chat_session_id="grant",
                human_invocation=True,
                attended=True,
            )
        auth = auth_identity(
            account.id,
            tenant.id,
            role=Role.ADMIN,
            platform="discord",
            platform_user_id="123",
            external_id=tenant.external_id,
            chat_session_id="grant",
            chat_agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_AGENT),
        )
        yield World(db_session_factory, runtime, auth, str(origin.id), router)


class _Repo:
    """A repository whose files a test can move between the preview and the press."""

    def __init__(self, tmp_path: Path) -> None:
        self.root = tmp_path / "repo"
        self.root.mkdir()
        _write_skill(self.root, "alpha")
        _write_skill(self.root, "beta")
        self.cleanup = tmp_path / "cleanup"
        self.fetched: asyncio.Event | None = None

    async def fetch(self, *_a: Any, **_k: Any) -> FetchResult:
        self.cleanup.mkdir(exist_ok=True)
        if self.fetched is not None:
            self.fetched.set()
        return FetchResult(path=self.root, cleanup_dir=self.cleanup)


@asynccontextmanager
async def _github(repo: _Repo, world: World) -> AsyncIterator[list[str]]:
    """The GitHub download is the only thing stood in; skills reach the provider fake."""
    created: list[str] = []

    def create(request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        created.append(request.url.path)
        return httpx.Response(
            200,
            json=_skill_row(uuid.uuid4(), f"sk_new{len(created)}", "beta")
            | {"latest_version": "1"},
        )

    def new_version(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        created.append(request.url.path)
        return httpx.Response(
            200,
            json=VersionCreateResponse(
                id="ver_2",
                skill_id=match.group(1),
                version="2",
                type="skill_version",
                name="SKILL.zip",
                directory="/",
                description="",
                created_at=_NOW,
            ).model_dump(mode="json"),
        )

    world.router.routes.insert(0, ("POST", re.compile(r"/v1/skills"), create))
    world.router.routes.insert(0, ("POST", re.compile(r"/v1/skills/([^/]+)/versions"), new_version))
    with patch("daimon.core.skills.pipeline.fetch_repo", repo.fetch):  # patch-ok: GitHub download
        yield created


async def _preview(world: World, repo: _Repo, **extra: Any) -> dict[str, Any]:
    async with _github(repo, world) as created:
        out = await world.call(world.auth, "sync_skills", url=_URL, **extra)
    assert not out.is_error, "a preview is not refused"
    assert created == [], "a preview imports nothing"
    return out.structured_content


def _confirm(shown: dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {"url": _URL, "content_hash": shown["content_hash"], "preview": shown["plan"], **extra}


async def test_sync_skills_preview_leads_with_replaced_and_names_the_source(
    world: World, tmp_path: Path
) -> None:
    shown = await _preview(world, _Repo(tmp_path))
    assert shown["status"] == "preview"
    plan = shown["plan"]
    assert plan.startswith("Replaces 1 skill, adds 1. Replaces 1: alpha. Adds 1: beta."), plan
    assert f"From {_URL}, branch main" in plan


async def test_sync_skills_without_a_card_imports_nothing(world: World, tmp_path: Path) -> None:
    repo = _Repo(tmp_path)
    shown = await _preview(world, repo)
    async with _github(repo, world) as created:
        out = await world.call(world.auth, "sync_skills", **_confirm(shown))
    assert out.is_error and created == [], "no person approved a card for this call"


async def test_sync_skills_a_routine_is_refused_even_with_a_press(
    world: World, tmp_path: Path
) -> None:
    repo = _Repo(tmp_path)
    shown = await _preview(world, repo)
    async with _github(repo, world) as created:
        with world.pressed() as pressed:
            out = await world.call(
                replace(pressed, routine_id=uuid.uuid4()), "sync_skills", **_confirm(shown)
            )
    assert out.is_error and created == []


async def test_sync_skills_approved_imports_exactly_what_was_shown(
    world: World, tmp_path: Path
) -> None:
    repo = _Repo(tmp_path)
    shown = await _preview(world, repo)
    async with _github(repo, world) as created:
        with world.pressed() as pressed:
            out = await world.call(pressed, "sync_skills", **_confirm(shown))
    assert not out.is_error, out.content
    assert len(created) == 2, "alpha replaced and beta added, the two the card named"


async def test_sync_skills_refuses_when_the_branch_moved_after_the_card(
    world: World, tmp_path: Path
) -> None:
    repo = _Repo(tmp_path)
    shown = await _preview(world, repo)
    _write_skill(repo.root, "beta", "Now it does something else.")
    async with _github(repo, world) as created:
        with world.pressed() as pressed:
            out = await world.call(pressed, "sync_skills", **_confirm(shown))
    assert out.is_error and "changed since it was shown" in out.content[0].text
    assert created == []


async def test_sync_skills_refuses_plan_text_that_is_not_the_one_hashed(
    world: World, tmp_path: Path
) -> None:
    repo = _Repo(tmp_path)
    shown = await _preview(world, repo)
    async with _github(repo, world) as created:
        with world.pressed() as pressed:
            out = await world.call(
                pressed, "sync_skills", **_confirm(shown) | {"preview": "Adds 1: nothing."}
            )
    assert out.is_error and created == []


def _library_serves(world: World, *, after: list[str]) -> None:
    """The library as the provider shows it: alpha at version 1 and no beta until an import
    has written (`after` is not empty), then alpha at version 2 and beta."""
    tenant = world.auth.tenant_id

    def listing(_r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        done = bool(after)
        return list_response(
            [
                _skill_row(tenant, "sk_a", "alpha") | {"latest_version": "2" if done else "1"},
                _skill_row(tenant, "sk_n", "notes"),
                _skill_row(tenant, "sk_h", "helper/journal"),
                *([_skill_row(tenant, "sk_new1", "beta")] if done else []),
            ]
        )

    world.router.routes.insert(0, ("GET", re.compile(r"/v1/skills$"), listing))


async def test_sync_skills_refuses_when_a_replaced_skill_got_a_new_version_after_the_card(
    world: World, tmp_path: Path
) -> None:
    repo = _Repo(tmp_path)
    shown = await _preview(world, repo)
    _library_serves(world, after=["another save landed"])
    async with _github(repo, world) as created:
        with world.pressed() as pressed:
            out = await world.call(pressed, "sync_skills", **_confirm(shown))
    assert out.is_error and "changed since it was shown" in out.content[0].text
    assert created == [], "alpha's newer version is not overwritten unseen"


async def test_sync_skills_waits_for_the_team_s_import_lock_and_never_imports_twice(
    world: World, tmp_path: Path
) -> None:
    repo = _Repo(tmp_path)
    shown = await _preview(world, repo)
    lock = skill_import_lock(world.runtime.session_factory, tenant_id=world.auth.tenant_id)
    async with _github(repo, world) as created:
        _library_serves(world, after=created)
        async with lock:  # another import is running
            with world.pressed() as pressed:
                task = asyncio.create_task(world.call(pressed, "sync_skills", **_confirm(shown)))
            await asyncio.sleep(0.1)
            assert created == [] and not task.done(), "it waits for the other import"
        first = await task
        with world.pressed() as pressed:
            replay = await world.call(pressed, "sync_skills", **_confirm(shown))
    assert not first.is_error, first.content
    assert replay.is_error, "the same card pressed again finds the skills already written"
    assert len(created) == 2, "alpha and beta were written once, not twice"


async def test_library_save_and_import_of_the_same_skill_cannot_both_publish(
    world: World, tmp_path: Path
) -> None:
    repo = _Repo(tmp_path)
    (repo.root / "beta" / "SKILL.md").unlink()
    library_files = {"SKILL.md": "---\nname: alpha\ndescription: d\n---\nedited"}
    async with _versions(world, latest="1"), _github(repo, world) as created:
        _library_serves(world, after=created)
        library_shown = (
            await world.call(
                world.auth,
                "save_library_skill_files",
                skill_id="sk_a",
                files=library_files,
                expected_version="1",
            )
        ).structured_content
        import_shown = (await world.call(world.auth, "sync_skills", url=_URL)).structured_content
        library_confirm = {
            "skill_id": "sk_a",
            "files": library_files,
            "expected_version": "1",
            "content_hash": library_shown["content_hash"],
            "preview": library_shown["plan"],
        }
        import_confirm = _confirm(import_shown)
        library_at_publish = asyncio.Event()
        release_library = asyncio.Event()
        import_at_publish = asyncio.Event()
        import_fetched = asyncio.Event()
        repo.fetched = import_fetched

        async def provider(request: httpx.Request) -> httpx.Response:
            if request.method == "POST" and request.url.path == "/v1/skills/sk_a/versions":
                if not library_at_publish.is_set():
                    library_at_publish.set()
                    await release_library.wait()
                else:
                    import_at_publish.set()
            return world.router.dispatch(request)

        world.runtime = replace(
            world.runtime,
            client=build_async_anthropic(transport=httpx.MockTransport(provider), api_key="test"),
        )
        with world.pressed() as pressed:
            library = asyncio.create_task(
                world.call(pressed, "save_library_skill_files", **library_confirm)
            )
        await asyncio.wait_for(library_at_publish.wait(), 2)
        with world.pressed() as pressed:
            imported = asyncio.create_task(world.call(pressed, "sync_skills", **import_confirm))
        await asyncio.wait_for(import_fetched.wait(), 2)
        try:
            await asyncio.wait_for(import_at_publish.wait(), 0.1)
        except TimeoutError:
            pass  # The import fetched its repo and waits before publishing.
        finally:
            release_library.set()
        library_result, import_result = await asyncio.wait_for(asyncio.gather(library, imported), 3)
    assert not library_result.is_error, library_result.content
    assert import_result.is_error and "changed since it was shown" in str(import_result.content)
    assert created == ["/v1/skills/sk_a/versions"]


# --- save_library_skill_files and save_agent_skill_files ---------------------------------

_NOTES = {"SKILL.md": "---\nname: notes\ndescription: d\n---\nbody"}
_JOURNAL = {"SKILL.md": "---\nname: journal\ndescription: d\n---\nbody"}


@asynccontextmanager
async def _versions(world: World, *, latest: str = "3") -> AsyncIterator[list[str]]:
    """The provider's skill versions: one published version per write."""
    written: list[str] = []

    def listed(_r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        return list_response(
            [
                {
                    "id": f"v{latest}",
                    "version": latest,
                    "skill_id": "sk_h",
                    "type": "skill_version",
                    "name": "notes",
                    "directory": "/",
                    "description": "",
                    "created_at": _NOW,
                }
            ]
        )

    def publish(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        written.append(request.url.path)
        return httpx.Response(
            200,
            json=VersionCreateResponse(
                id="ver_9",
                skill_id=match.group(1),
                version="9",
                type="skill_version",
                name="notes",
                directory="/",
                description="",
                created_at=_NOW,
            ).model_dump(mode="json"),
        )

    def content(_r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as bundle:
            bundle.writestr("journal/SKILL.md", _JOURNAL["SKILL.md"])
            bundle.writestr("journal/run.py", "print('hi')")
        return httpx.Response(200, content=archive.getvalue())

    def create(request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        written.append(request.url.path)
        return httpx.Response(
            200,
            json=_skill_row(world.auth.tenant_id, "sk_made", "helper/billing")
            | {"latest_version": "1"},
        )

    world.router.routes[:0] = [
        ("POST", re.compile(r"/v1/skills$"), create),
        ("GET", re.compile(r"/v1/skills/([^/]+)/versions"), listed),
        ("POST", re.compile(r"/v1/skills/([^/]+)/versions"), publish),
        ("GET", re.compile(r"/v1/skills/([^/]+)/versions/[^/]+/content"), content),
    ]
    yield written


async def test_library_save_preview_names_the_skill_and_writes_nothing(world: World) -> None:
    async with _versions(world) as written:
        out = await world.call(
            world.auth,
            "save_library_skill_files",
            skill_id="sk_n",
            files=_NOTES,
            expected_version="1",
        )
    assert not out.is_error and written == []
    plan = out.structured_content["plan"]
    assert '"notes"' in plan and "sk_n" not in plan, "the card names the skill, never its id"


async def test_library_save_by_a_non_admin_is_refused_at_the_preview_and_at_the_write(
    world: World,
) -> None:
    async with world.factory.begin() as db:
        await set_role(db, world.auth.account_id, Role.USER)
    other = replace(world.auth, role=Role.USER, is_admin=False, is_platform_admin=False)
    arguments: dict[str, Any] = {"skill_id": "sk_n", "files": _NOTES, "expected_version": "1"}
    async with _versions(world) as written:
        preview = await world.call(other, "save_library_skill_files", **arguments)
        with world.pressed() as pressed:
            write = await world.call(
                replace(pressed, role=Role.USER, is_admin=False, is_platform_admin=False),
                "save_library_skill_files",
                **arguments | {"content_hash": "h" * 32, "preview": "x"},
            )
    assert preview.is_error and write.is_error and written == []


async def test_agent_skill_save_can_rename_with_kept_files_and_the_card_names_where_they_come_from(
    world: World,
) -> None:
    renamed = {"SKILL.md": "---\nname: billing\ndescription: d\n---\nbody", "run.py": None}
    arguments: dict[str, Any] = {"agent_id": _AGENT, "skill_id": "sk_h", "files": renamed}
    tenant = world.auth.tenant_id
    async with _versions(world, latest="3") as written:
        world.router.routes.insert(
            0,
            (
                "GET",
                re.compile(r"/v1/skills$"),
                lambda _r, _m: list_response(
                    [
                        _skill_row(tenant, "sk_h", "helper/journal"),
                        *([_skill_row(tenant, "sk_made", "helper/billing")] if written else []),
                    ]
                ),
            ),
        )
        shown = (
            await world.call(world.auth, "save_agent_skill_files", **arguments)
        ).structured_content
        plan = shown["plan"]
        assert plan.startswith('Adds a new skill "helper/billing"'), plan
        assert 'Kept files come from skill "helper/journal", version 3' in plan
        with world.pressed() as pressed:
            out = await world.call(
                pressed,
                "save_agent_skill_files",
                **arguments | {"content_hash": shown["content_hash"], "preview": plan},
            )
    assert not out.is_error, out.content
    assert len(written) == 1


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("sync_skills", {"url": _URL}),
        ("save_agent_skill_files", {"agent_id": _AGENT, "skill_id": None, "files": _JOURNAL}),
        ("resync_agent_skills", {"agent_id": _AGENT}),
        (
            "save_library_skill_files",
            {"skill_id": "sk_n", "files": _NOTES, "expected_version": "1"},
        ),
    ],
)
async def test_with_approval_cards_off_a_skill_change_does_nothing_from_chat(
    world: World, tool: str, arguments: dict[str, Any]
) -> None:
    settings = world.runtime.settings
    off = settings.model_copy(
        update={"tool_safety": settings.tool_safety.model_copy(update={"enabled": False})}
    )
    object.__setattr__(world.runtime, "settings", off)
    async with _versions(world) as written:
        preview = await world.call(world.auth, tool, **arguments)
        with world.pressed() as pressed:
            write = await world.call(
                pressed, tool, **arguments | {"content_hash": "h" * 32, "preview": "x"}
            )
    assert preview.is_error and write.is_error and written == []


async def test_library_save_needs_a_card_and_writes_only_what_was_shown(world: World) -> None:
    arguments: dict[str, Any] = {"skill_id": "sk_n", "files": _NOTES, "expected_version": "1"}
    async with _versions(world) as written:
        shown = (
            await world.call(world.auth, "save_library_skill_files", **arguments)
        ).structured_content
        confirm = arguments | {"content_hash": shown["content_hash"], "preview": shown["plan"]}
        no_card = await world.call(world.auth, "save_library_skill_files", **confirm)
        routine = await world.call(world.routine(), "save_library_skill_files", **confirm)
        with world.pressed() as pressed:
            swapped = await world.call(
                pressed,
                "save_library_skill_files",
                **confirm | {"files": {"SKILL.md": "---\nname: notes\ndescription: d\n---\nother"}},
            )
        assert no_card.is_error and routine.is_error and swapped.is_error
        assert written == [], "no card, a routine, or other text writes nothing"
        with world.pressed() as pressed:
            done = await world.call(pressed, "save_library_skill_files", **confirm)
    assert not done.is_error, done.content
    assert len(written) == 1


async def test_library_save_stale_inside_lock_uses_the_shared_chat_refusal(world: World) -> None:
    arguments: dict[str, Any] = {"skill_id": "sk_n", "files": _NOTES, "expected_version": "1"}
    async with _versions(world) as written:
        shown = (
            await world.call(world.auth, "save_library_skill_files", **arguments)
        ).structured_content
        checked_before_lock = asyncio.Event()
        latest = "1"

        def listing(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
            response = list_response(
                [_skill_row(world.auth.tenant_id, "sk_n", "notes") | {"latest_version": latest}]
            )
            checked_before_lock.set()
            return response

        world.router.routes.insert(0, ("GET", re.compile(r"/v1/skills$"), listing))
        lock = skill_import_lock(world.runtime.session_factory, tenant_id=world.auth.tenant_id)
        async with lock:
            with world.pressed() as pressed:
                task = asyncio.create_task(
                    world.call(
                        pressed,
                        "save_library_skill_files",
                        **arguments
                        | {"content_hash": shown["content_hash"], "preview": shown["plan"]},
                    )
                )
            await asyncio.wait_for(checked_before_lock.wait(), 2)
            assert not task.done() and written == []
            latest = "2"
        out = await asyncio.wait_for(task, 2)
    assert out.is_error and written == []
    assert (
        "This changed since it was shown, so nothing was changed. Call "
        "save_library_skill_files without content_hash to see it again."
    ) in str(out.content)
    assert "Reload" not in str(out.content)


async def test_agent_skill_save_checks_the_same_rights_before_it_previews(world: World) -> None:
    other = replace(world.auth, role=Role.USER, is_admin=False, is_platform_admin=False)
    async with _versions(world):
        out = await world.call(
            other, "save_agent_skill_files", agent_id=_AGENT, skill_id="sk_h", files=_JOURNAL
        )
    assert out.is_error, "a person who may not edit the agent gets no preview and no hash"


async def test_agent_skill_save_preview_names_agent_and_skill_and_binds_the_kept_version(
    world: World,
) -> None:
    keeps = {"SKILL.md": _JOURNAL["SKILL.md"], "run.py": None}
    async with _versions(world, latest="3"):
        out = await world.call(
            world.auth, "save_agent_skill_files", agent_id=_AGENT, skill_id="sk_h", files=keeps
        )
        assert not out.is_error, out.content
        first = out.structured_content
    plan = first["plan"]
    assert 'skill "helper/journal" of agent "helper"' in plan and "version 3" in plan
    assert "sk_n" not in plan and _AGENT not in plan, "names, never ids"
    async with _versions(world, latest="4"):
        again = await world.call(
            world.auth, "save_agent_skill_files", agent_id=_AGENT, skill_id="sk_h", files=keeps
        )
    assert again.structured_content["content_hash"] != first["content_hash"], (
        "a kept file that moved to another version is another plan"
    )


async def test_agent_skill_save_needs_a_card_and_writes_only_what_was_shown(world: World) -> None:
    arguments: dict[str, Any] = {"agent_id": _AGENT, "skill_id": "sk_h", "files": _JOURNAL}
    async with _versions(world) as written:
        shown = (
            await world.call(world.auth, "save_agent_skill_files", **arguments)
        ).structured_content
        confirm = arguments | {"content_hash": shown["content_hash"], "preview": shown["plan"]}
        no_card = await world.call(world.auth, "save_agent_skill_files", **confirm)
        routine = await world.call(world.routine(), "save_agent_skill_files", **confirm)
        with world.pressed() as pressed:
            swapped = await world.call(
                pressed,
                "save_agent_skill_files",
                **confirm
                | {"files": {"SKILL.md": "---\nname: journal\ndescription: d\n---\nother"}},
            )
        assert no_card.is_error and routine.is_error and swapped.is_error
        assert written == []
        with world.pressed() as pressed:
            done = await world.call(pressed, "save_agent_skill_files", **confirm)
    assert not done.is_error, done.content
    assert len(written) == 1


async def test_agent_skill_save_when_the_skill_moved_after_the_card_saves_nothing(
    world: World,
) -> None:
    arguments: dict[str, Any] = {"agent_id": _AGENT, "skill_id": "sk_h", "files": _JOURNAL}
    async with _versions(world, latest="3"):
        shown = (
            await world.call(world.auth, "save_agent_skill_files", **arguments)
        ).structured_content
    confirm = arguments | {"content_hash": shown["content_hash"], "preview": shown["plan"]}
    async with _versions(world, latest="4") as written:  # another save landed meanwhile
        with world.pressed() as pressed:
            out = await world.call(pressed, "save_agent_skill_files", **confirm)
    assert out.is_error
    message = str(out.content)
    assert "nothing was changed" in message and "without content_hash" in message
    assert written == [], "no version was published"


async def test_two_confirmed_skill_saves_from_one_version_publish_once(world: World) -> None:
    arguments: dict[str, Any] = {"agent_id": _AGENT, "skill_id": "sk_h", "files": _JOURNAL}
    async with _versions(world, latest="3") as written:
        shown = (
            await world.call(world.auth, "save_agent_skill_files", **arguments)
        ).structured_content
        confirm = arguments | {"content_hash": shown["content_hash"], "preview": shown["plan"]}
        first_at_publish = asyncio.Event()
        release_first = asyncio.Event()
        second_at_publish = asyncio.Event()
        second_checked_outer_head = asyncio.Event()

        def versions(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
            latest = "9" if written else "3"
            return list_response(
                [
                    {
                        "id": f"v{latest}",
                        "version": latest,
                        "skill_id": "sk_h",
                        "type": "skill_version",
                        "name": "journal",
                        "directory": "/",
                        "description": "",
                        "created_at": _NOW,
                    }
                ]
            )

        world.router.routes.insert(0, ("GET", re.compile(r"/v1/skills/sk_h/versions"), versions))

        async def provider(request: httpx.Request) -> httpx.Response:
            if (
                first_at_publish.is_set()
                and request.method == "GET"
                and request.url.path == "/v1/skills/sk_h/versions"
            ):
                response = world.router.dispatch(request)
                second_checked_outer_head.set()
                return response
            if request.method == "POST" and request.url.path == "/v1/skills/sk_h/versions":
                if not first_at_publish.is_set():
                    first_at_publish.set()
                    await release_first.wait()
                else:
                    second_at_publish.set()
            return world.router.dispatch(request)

        client = build_async_anthropic(transport=httpx.MockTransport(provider), api_key="test")
        world.runtime = replace(world.runtime, client=client)
        with world.pressed() as pressed:
            first = asyncio.create_task(world.call(pressed, "save_agent_skill_files", **confirm))
        await asyncio.wait_for(first_at_publish.wait(), 2)
        with world.pressed() as pressed:
            second = asyncio.create_task(world.call(pressed, "save_agent_skill_files", **confirm))
        await asyncio.wait_for(second_checked_outer_head.wait(), 2)
        try:
            await asyncio.wait_for(second_at_publish.wait(), 0.1)
        except TimeoutError:
            pass  # The second passed its outer check and waits before publication.
        finally:
            release_first.set()
        first_result, second_result = await asyncio.gather(first, second)
    assert not first_result.is_error, first_result.content
    assert second_result.is_error
    assert (
        "This changed since it was shown, so nothing was changed. Call "
        "save_agent_skill_files without content_hash to see it again."
    ) in str(second_result.content)
    assert len(written) == 1, "the stale confirmation must not publish"


async def test_agent_skill_save_without_skill_id_still_binds_the_skill_it_replaces(
    world: World,
) -> None:
    arguments: dict[str, Any] = {"agent_id": _AGENT, "skill_id": None, "files": _JOURNAL}
    async with _versions(world, latest="3"):
        shown = (
            await world.call(world.auth, "save_agent_skill_files", **arguments)
        ).structured_content
    confirm = arguments | {"content_hash": shown["content_hash"], "preview": shown["plan"]}
    async with _versions(world, latest="4") as written:
        with world.pressed() as pressed:
            out = await world.call(pressed, "save_agent_skill_files", **confirm)
    assert out.is_error and "changed since it was shown" in out.content[0].text
    assert written == []


async def test_agent_skill_save_picks_the_skill_as_the_write_does_under_the_old_built_in_name(
    world: World,
) -> None:
    tenant = world.auth.tenant_id
    built_in = ma_agent(
        id="ag_d",
        tenant_id=str(tenant),
        name="default",
        metadata={MA_METADATA_KEY_ACCOUNT: str(world.auth.account_id)},
    )
    world.router.add_agent(built_in)
    world.router.routes.insert(
        0,
        (
            "GET",
            re.compile(r"/v1/skills$"),
            lambda _r, _m: list_response([_skill_row(tenant, "sk_old", "daimon/notes")]),
        ),
    )
    arguments: dict[str, Any] = {"agent_id": "ag_d", "skill_id": None, "files": _NOTES}
    async with _versions(world, latest="3") as written:
        shown = (
            await world.call(world.auth, "save_agent_skill_files", **arguments)
        ).structured_content
        assert shown["plan"].startswith('Replaces the skill "default/notes"'), shown["plan"]
        confirm = arguments | {"content_hash": shown["content_hash"], "preview": shown["plan"]}
        async with _versions(world, latest="4"):  # a save landed after the card
            with world.pressed() as pressed:
                out = await world.call(pressed, "save_agent_skill_files", **confirm)
    assert out.is_error and "changed since it was shown" in out.content[0].text
    assert written == []


async def test_agent_skill_save_preview_refuses_what_the_write_would_refuse(
    world: World,
) -> None:
    from daimon.core.stores.user_skills import upsert_user_skill

    async with world.factory.begin() as db:  # `journal` of this agent comes from a repository
        await upsert_user_skill(
            db,
            tenant_id=world.auth.tenant_id,
            principal_id=derive_agent_uuid(tenant_id=world.auth.tenant_id, ma_agent_id=_AGENT),
            agent_name="helper",
            name="journal",
            source_repo_url="https://github.com/acme/skills",
            source_repo_branch="main",
            source_path="",
            content_hash="old",
            anthropic_id="sk_h",
            anthropic_latest_version="1",
        )
    async with _versions(world) as written:
        out = await world.call(
            world.auth, "save_agent_skill_files", agent_id=_AGENT, skill_id=None, files=_JOURNAL
        )
    assert out.is_error and "comes from the skill repo" in out.content[0].text
    assert written == []


async def test_agent_skill_save_names_the_skill_the_files_really_write(world: World) -> None:
    other = {"SKILL.md": "---\nname: billing\ndescription: d\n---\nbody"}
    async with _versions(world) as written:
        added = await world.call(
            world.auth, "save_agent_skill_files", agent_id=_AGENT, skill_id=None, files=other
        )
        replaced = await world.call(
            world.auth, "save_agent_skill_files", agent_id=_AGENT, skill_id=None, files=_JOURNAL
        )
        wrong_one = await world.call(
            world.auth, "save_agent_skill_files", agent_id=_AGENT, skill_id="sk_h", files=other
        )
        unknown = await world.call(
            world.auth,
            "save_agent_skill_files",
            agent_id=_AGENT,
            skill_id="sk_nope",
            files=_JOURNAL,
        )
    assert added.structured_content["plan"].startswith('Adds a new skill "helper/billing"')
    assert replaced.structured_content["plan"].startswith('Replaces the skill "helper/journal"')
    assert wrong_one.structured_content["plan"].startswith('Adds a new skill "helper/billing"')
    assert unknown.is_error and "No such skill" in unknown.content[0].text
    assert written == [], "none of these wrote anything"


async def test_agent_skill_save_when_the_agent_changed_meanwhile_says_saved_but_not_used(
    world: World,
) -> None:
    arguments: dict[str, Any] = {"agent_id": _AGENT, "skill_id": "sk_h", "files": _JOURNAL}
    async with _versions(world) as written:
        shown = (
            await world.call(world.auth, "save_agent_skill_files", **arguments)
        ).structured_content
        world.router.routes.insert(
            0,
            (
                "POST",
                re.compile(rf"/v1/agents/{_AGENT}$"),
                lambda _r, _m: httpx.Response(
                    409,
                    json={
                        "type": "error",
                        "error": {"type": "conflict_error", "message": "version conflict"},
                    },
                ),
            ),
        )
        with world.pressed() as pressed:
            out = await world.call(
                pressed,
                "save_agent_skill_files",
                **arguments | {"content_hash": shown["content_hash"], "preview": shown["plan"]},
            )
    assert not out.is_error, out.content
    saved = out.structured_content
    assert saved["applied"] is False and len(written) == 1
    assert "saved as version 9" in saved["note"] and "does not use it yet" in saved["note"]
    assert "without content_hash" in saved["note"], "it says what to do"


async def test_agent_skill_save_published_before_a_stale_pin_says_saved_not_used(
    world: World,
) -> None:
    arguments: dict[str, Any] = {"agent_id": _AGENT, "skill_id": "sk_h", "files": _JOURNAL}
    async with _versions(world) as written:
        shown = (
            await world.call(world.auth, "save_agent_skill_files", **arguments)
        ).structured_content
        agent_path = f"/v1/agents/{_AGENT}"
        original = next(
            handler
            for method, pattern, handler in world.router.routes
            if method == "GET" and pattern.fullmatch(agent_path)
        )
        reads_after_publish = 0

        def moved_agent(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
            nonlocal reads_after_publish
            body = original(request, match).json()
            if written:
                reads_after_publish += 1
                if reads_after_publish > 1:
                    body["version"] = 102
            return httpx.Response(200, json=body)

        world.router.routes.insert(0, ("GET", re.compile(rf"{agent_path}$"), moved_agent))
        with world.pressed() as pressed:
            out = await world.call(
                pressed,
                "save_agent_skill_files",
                **arguments | {"content_hash": shown["content_hash"], "preview": shown["plan"]},
            )
    assert reads_after_publish > 1 and len(written) == 1
    assert not out.is_error, out.content
    saved = out.structured_content
    assert saved["applied"] is False
    assert "saved as version 9" in saved["note"]
    assert "does not use it yet" in saved["note"]
    assert "Nothing was changed" not in str(out.content)


# --- resync_agent_skills ------------------------------------------------------------------


@dataclass
class Repos:
    """Two repositories the agent syncs from, a GitHub that serves them, and the provider writes."""

    tarballs: dict[str, bytes]
    versions: list[str] = field(default_factory=list[str])
    downloads: list[str] = field(default_factory=list[str])
    timeouts: list[object] = field(default_factory=list[object])
    one: str = ""
    two: str = ""


async def _repo_sources(world: World, *, grant_two: bool = True) -> Repos:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from daimon.core.stores import github_access
    from daimon.core.stores.user_skills import upsert_user_skill
    from daimon.testing.archives import make_tarball
    from daimon.testing.factories import make_github_app_installation, make_tenant_github_repo

    tenant_id = world.auth.tenant_id
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=_AGENT)
    install = 7000 + uuid.uuid4().int % 1_000_000
    # A sync holds a database-wide lock named by repository, so parallel tests need their own.
    one, two = f"acme/one-{uuid.uuid4().hex[:8]}", f"acme/two-{uuid.uuid4().hex[:8]}"
    async with world.factory.begin() as db:
        await make_github_app_installation(
            db,
            installation_id=install,
            account_login="acme",
            repo_full_names=[one, two],
            github_repo_full_names=[one, two],
        )
        for repo_id, name, skill_id, bundled in (
            (1, one, "sk_r1", "one"),
            (2, two, "sk_r2", "two"),
        ):
            await upsert_user_skill(
                db,
                tenant_id=tenant_id,
                principal_id=agent_uuid,
                agent_name="helper",
                name=bundled,
                source_repo_url=f"https://github.com/{name}",
                source_repo_branch="main",
                source_path="",
                content_hash="old",
                anthropic_id=skill_id,
                anthropic_latest_version="1",
            )
            if repo_id == 2 and not grant_two:
                continue
            await make_tenant_github_repo(
                db,
                tenant_id=tenant_id,
                repo_id=repo_id,
                full_name=name,
                installation_id=install,
                scope_agent_id=agent_uuid,
                authorized_by_account_id=world.auth.account_id,
            )
            await github_access.stage_grant(
                db,
                tenant_id=tenant_id,
                agent_id=agent_uuid,
                repo_id=repo_id,
                baseline_access="write",
                ceiling_access="write",
                granted_by_account_id=world.auth.account_id,
            )
    key = (
        rsa.generate_private_key(public_exponent=65537, key_size=2048)
        .private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        .decode()
    )
    settings = Settings(
        _env_file=None,  # pyright: ignore[reportCallIssue]
        database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
        mcp={"public_url": "https://os.example/mcp"},  # pyright: ignore[reportArgumentType]
        github_app={"app_id": "1", "private_key": key},  # pyright: ignore[reportArgumentType]
    )
    object.__setattr__(world.runtime, "settings", settings)
    object.__setattr__(world.runtime, "fernet", MultiFernet([Fernet(Fernet.generate_key())]))
    repos = Repos(
        {
            one: make_tarball({"one-main/SKILL.md": b"---\nname: one\ndescription: d\n---\nbody"}),
            two: make_tarball({"two-main/SKILL.md": b"---\nname: two\ndescription: d\n---\nbody"}),
        }
    )

    def publish(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        repos.versions.append(match.group(1))
        return httpx.Response(
            200,
            json=VersionCreateResponse(
                id="ver_2",
                skill_id=match.group(1),
                version="2",
                type="skill_version",
                name="SKILL.zip",
                directory="/",
                description="",
                created_at=_NOW,
            ).model_dump(mode="json"),
        )

    world.router.routes[:0] = [
        ("POST", re.compile(r"/v1/skills/([^/]+)/versions"), publish),
        ("GET", re.compile(r"/v1/skills/([^/]+)/versions"), lambda _r, _m: list_response([])),
    ]
    repos.one, repos.two = one, two
    return repos


@contextmanager
def _github_serves(repos: Repos) -> Iterator[None]:
    """GitHub answers token requests and serves each repository's tarball."""

    def serve(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/access_tokens"):
            return httpx.Response(
                201, json={"token": "t", "expires_at": "2099-01-01T00:00:00Z", "permissions": {}}
            )
        for name, body in repos.tarballs.items():
            if f"/{name}/" in path or path.endswith(f"/{name}"):
                repos.downloads.append(name)
                return httpx.Response(200, content=body)
        return httpx.Response(404)

    real = httpx.AsyncClient

    def client(*_a: Any, **kwargs: Any) -> httpx.AsyncClient:
        repos.timeouts.append(kwargs.get("timeout"))
        return real(transport=httpx.MockTransport(serve), **kwargs)

    with patch(
        "daimon.adapters.mcp.tools.agent_edits.httpx.AsyncClient", client
    ):  # patch-ok: GitHub
        yield


async def _audited(world: World) -> set[str]:
    from daimon.core.stores import security_audit

    async with world.factory() as db:
        rows = await security_audit.list_recent(db, tenant_id=world.auth.tenant_id)
    return {row.tool_name for row in rows}


async def test_resync_preview_names_the_agent_and_each_source_and_changes_nothing(
    world: World,
) -> None:
    repos = await _repo_sources(world)
    with _github_serves(repos):
        out = await world.call(world.auth, "resync_agent_skills", agent_id=_AGENT)
    assert not out.is_error, out.content
    plan = out.structured_content["plan"]
    assert plan.startswith('Replaces 2 skills. Refreshes the skills of agent "helper"'), plan
    assert f"https://github.com/{repos.one}, branch main" in plan and "Replaces 1: one" in plan
    assert f"https://github.com/{repos.two}, branch main" in plan
    assert repos.versions == [] and "github_resync" not in await _audited(world)


@pytest.mark.parametrize("granted", [False, True], ids=["no-access", "github-fails"])
async def test_resync_preview_says_once_which_source_cannot_be_read(
    world: World, granted: bool
) -> None:
    repos = await _repo_sources(world, grant_two=granted)
    if granted:
        del repos.tarballs[repos.two]
    with _github_serves(repos):
        out = await world.call(world.auth, "resync_agent_skills", agent_id=_AGENT)
    plan = out.structured_content["plan"]
    assert f"Cannot read {repos.two}. " in plan, plan
    assert plan.count("Cannot read") == 1, "its skills are not named as unreadable too"
    assert ".." not in plan, plan


@pytest.mark.parametrize("confirming", [False, True], ids=["preview", "refused-card"])
async def test_an_unreadable_source_never_lets_a_preview_or_a_refused_card_change_the_agent(
    world: World, confirming: bool
) -> None:
    from daimon.core.stores.user_skills import upsert_user_skill

    repos = await _repo_sources(world)
    async with world.factory.begin() as db:  # a skill of repo two that someone detached
        await upsert_user_skill(
            db,
            tenant_id=world.auth.tenant_id,
            principal_id=derive_agent_uuid(tenant_id=world.auth.tenant_id, ma_agent_id=_AGENT),
            agent_name="helper",
            name="three",
            source_repo_url=f"https://github.com/{repos.two}",
            source_repo_branch="main",
            source_path="",
            content_hash="old",
            anthropic_id="sk_d",
            anthropic_latest_version="1",
        )
    del repos.tarballs[repos.two]  # GitHub fails for repo two
    writes: list[str] = []
    original = next(
        fn
        for method, rx, fn in world.router.routes
        if method == "POST" and rx.search(f"/v1/agents/{_AGENT}")
    )

    def watched(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        writes.append(request.url.path)
        return original(request, match)

    world.router.routes.insert(0, ("POST", re.compile(rf"/v1/agents/{_AGENT}$"), watched))
    arguments: dict[str, Any] = {"agent_id": _AGENT}
    if confirming:  # a card pressed for text that is not the plan
        arguments |= {"content_hash": "h" * 32, "preview": "not the plan"}
    with _github_serves(repos), world.pressed() as pressed:
        await world.call(pressed if confirming else world.auth, "resync_agent_skills", **arguments)
    assert writes == [], "the agent is not pinned, attached or re-consented"
    assert repos.versions == []


async def test_resync_syncs_only_the_sources_the_card_could_read(world: World) -> None:
    repos = await _repo_sources(world, grant_two=False)
    with _github_serves(repos):
        shown = (
            await world.call(world.auth, "resync_agent_skills", agent_id=_AGENT)
        ).structured_content
        with world.pressed() as pressed:
            out = await world.call(
                pressed,
                "resync_agent_skills",
                agent_id=_AGENT,
                content_hash=shown["content_hash"],
                preview=shown["plan"],
            )
    assert not out.is_error, out.content
    assert repos.versions == ["sk_r1"], "the source the card could not read is left alone"
    assert any(
        r["name"] == repos.two and r["action"] == "skipped"
        for r in out.structured_content["results"]
    )
    assert all(repos.two not in name for name in repos.downloads)


async def test_resync_without_a_card_or_in_a_routine_changes_nothing(world: World) -> None:
    repos = await _repo_sources(world)
    with _github_serves(repos):
        shown = (
            await world.call(world.auth, "resync_agent_skills", agent_id=_AGENT)
        ).structured_content
        confirm = {
            "agent_id": _AGENT,
            "content_hash": shown["content_hash"],
            "preview": shown["plan"],
        }
        no_card = await world.call(world.auth, "resync_agent_skills", **confirm)
        routine = await world.call(world.routine(), "resync_agent_skills", **confirm)
    assert no_card.is_error and routine.is_error
    assert repos.versions == [] and "github_resync" not in await _audited(world)


async def test_resync_approved_syncs_every_source_shown(world: World) -> None:
    repos = await _repo_sources(world)
    with _github_serves(repos):
        shown = (
            await world.call(world.auth, "resync_agent_skills", agent_id=_AGENT)
        ).structured_content
        with world.pressed() as pressed:
            out = await world.call(
                pressed,
                "resync_agent_skills",
                agent_id=_AGENT,
                content_hash=shown["content_hash"],
                preview=shown["plan"],
            )
    assert not out.is_error, out.content
    assert sorted(repos.versions) == ["sk_r1", "sk_r2"]
    assert set(repos.timeouts) == {30.0}, "the download has the time sync_skills gives it"
    assert len(repos.downloads) == 4, (
        "each repository is downloaded once per call, the write reusing what the card read"
    )
    assert "github_resync" in await _audited(world)


async def test_resync_by_the_agent_s_owner_who_is_not_an_admin_syncs_and_answers_with_data(
    world: World,
) -> None:
    from daimon.core.agent_ownership import record_agent_creator

    async with world.factory.begin() as db:
        await set_role(db, world.auth.account_id, Role.USER)
    owner = replace(world.auth, role=Role.USER, is_admin=False, is_platform_admin=False)
    assert await record_agent_creator(
        world.factory,
        tenant_id=world.auth.tenant_id,
        agent_id=derive_agent_uuid(tenant_id=world.auth.tenant_id, ma_agent_id=_AGENT),
        account_id=world.auth.account_id,
    )
    repos = await _repo_sources(world)
    with _github_serves(repos):
        first = await world.call(owner, "resync_agent_skills", agent_id=_AGENT)
        assert not first.is_error, first.content
        shown = first.structured_content
        with world.pressed() as pressed:
            out = await world.call(
                replace(pressed, role=Role.USER, is_admin=False, is_platform_admin=False),
                "resync_agent_skills",
                agent_id=_AGENT,
                content_hash=shown["content_hash"],
                preview=shown["plan"],
            )
    assert not out.is_error, out.content
    done = out.structured_content
    assert sorted(repos.versions) == ["sk_r1", "sk_r2"]
    assert {r["action"] for r in done["results"]} <= {"updated", "created", "unchanged"}
    assert done["results"], "the results are data, not text"


async def test_resync_changes_nothing_when_any_source_moved_after_the_card(world: World) -> None:
    from daimon.testing.archives import make_tarball

    repos = await _repo_sources(world)
    with _github_serves(repos):
        shown = (
            await world.call(world.auth, "resync_agent_skills", agent_id=_AGENT)
        ).structured_content
        repos.tarballs[repos.two] = make_tarball(
            {"two-main/SKILL.md": b"---\nname: two\ndescription: d\n---\nchanged"}
        )
        with world.pressed() as pressed:
            out = await world.call(
                pressed,
                "resync_agent_skills",
                agent_id=_AGENT,
                content_hash=shown["content_hash"],
                preview=shown["plan"],
            )
    assert out.is_error and "changed since it was shown" in out.content[0].text
    assert repos.versions == [], "the first source was not uploaded either"
    assert "github_resync" not in await _audited(world)


def _direct(world: World) -> AuthIdentity:
    """A person on a direct connection (Claude Code, say): signed in, but in no chat."""
    return replace(world.auth, platform=None, chat_agent_id=None, chat_session_id=None)


async def test_a_direct_connection_is_told_where_to_make_each_change_instead(
    world: World, tmp_path: Path
) -> None:
    direct = _direct(world)
    repos = await _repo_sources(world)
    repo = _Repo(tmp_path)
    async with _versions(world) as written:
        saved = await world.call(
            direct,
            "save_agent_skill_files",
            agent_id=_AGENT,
            skill_id=None,
            files=_JOURNAL,
            origin_context_id=None,
        )
        library = await world.call(
            direct,
            "save_library_skill_files",
            skill_id="sk_n",
            files=_NOTES,
            expected_version="1",
            origin_context_id=None,
        )
        with _github_serves(repos):
            resync = await world.call(
                direct, "resync_agent_skills", agent_id=_AGENT, origin_context_id=None
            )
        async with _github(repo, world) as created:
            sync = await world.call(direct, "sync_skills", url=_URL, origin_context_id=None)
            confirm = await world.call(
                direct, "sync_skills", **_confirm(sync.structured_content), origin_context_id=None
            )
    notes = [
        saved.structured_content["note"],
        library.structured_content["note"],
        resync.structured_content["note"],
        sync.structured_content["summary"],
    ]
    for note in notes:
        assert "a direct connection, for example" in note, "the same words add_skill says"
        assert "ask Daimon for it in a chat, where the card shows" in note, "and where instead"
    assert confirm.is_error and created == [] and written == [], "it still cannot be written"


async def test_a_chat_preview_without_its_origin_still_shows_the_plan(
    world: World, tmp_path: Path
) -> None:
    repo = _Repo(tmp_path)
    async with _github(repo, world) as created:
        for origin in (None, str(uuid.uuid4())):
            out = await world.call(world.auth, "sync_skills", url=_URL, origin_context_id=origin)
            summary = out.structured_content["summary"]
            assert "call sync_skills again" in summary and "your origin_context_id" in summary
            assert "add_skill" not in summary, summary
    assert created == []


# --- the contract ----------------------------------------------------------------------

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
    "restore_library_skill_version": "carded (CARDED_TOOLS)",
}

#: Tools that bring in skill text with no card, left open on purpose.
_OPEN_GAPS = {
    "create_agent": (
        "skill_repos imports skills from a repository when the agent is made. It needs a "
        "preview that reads the repositories before the agent exists, and a confirming call "
        "that carries the hash; the shape of these tools carries over, but the agent does "
        "not exist yet to name, check or attach to."
    ),
}


#: Tools without "skill" in their name that take skills, each with the decision.
_TAKES_SKILLS = {
    "update_agent": "attaches skills already in the library by name; no new text",
    "change_connection": "names library skills a connection may use; no new text",
    "review_connection": "names library skills a connection may use; no new text",
    "decide_connection_request": "names library skills a connection may use; no new text",
}

#: Register functions that need more than a runtime to run here, so their tools are not read.
#: Each registers tools that take no skill (chat turns, company data, hub, evals, uploads of
#: other files, repo memory); a new entry must be looked at by a person before it is listed.
_NOT_READ = {
    "agent_chat.register_agent_chat_tools",
    "agent_company_data.register_agent_company_data_tools",
    "artifacts.register_hub_artifact_tools",
    "evals.register_eval_tools",
    "hub.register_hub_tools",
    "media.register_upload_tool",
    "repo_memory.register_repo_memory_tools",
}


def test_every_tool_that_changes_skills_asks_first_or_is_on_the_short_list() -> None:
    import asyncio
    import importlib
    import inspect
    import pkgutil
    from unittest.mock import MagicMock

    import daimon.adapters.mcp.tools as tools
    from daimon.core.tool_safety import CARDED_TOOLS, CONFIRMED_DAIMON_TOOLS

    mcp = FastMCP(name="all")
    not_read: set[str] = set()
    for module_info in pkgutil.iter_modules(tools.__path__):
        module = importlib.import_module(f"{tools.__name__}.{module_info.name}")
        for name, function in inspect.getmembers(module, inspect.isfunction):
            if not name.startswith("register_") or function.__module__ != module.__name__:
                continue
            if list(inspect.signature(function).parameters)[:2] != ["mcp", "runtime"]:
                continue
            try:
                function(mcp, MagicMock())
            except (AttributeError, TypeError, ValueError):
                not_read.add(f"{module_info.name}.{name}")
    assert not_read == _NOT_READ, (
        f"a register function that is not read, or no longer skipped: {not_read ^ _NOT_READ}"
    )
    listed = asyncio.run(mcp.list_tools())
    registered = {tool.name for tool in listed}
    takes = {
        tool.name
        for tool in listed
        if "skill" in tool.name
        or any("skill" in each for each in (tool.parameters or {}).get("properties", {}))
    }
    carded = set(CONFIRMED_DAIMON_TOOLS) | set(CARDED_TOOLS)
    decided = carded | set(_NO_CARD) | set(_TAKES_SKILLS) | set(_OPEN_GAPS)
    assert not takes - decided, f"a tool that takes skills with no decision: {takes - decided}"
    assert {
        "sync_skills",
        "save_agent_skill_files",
        "resync_agent_skills",
        "save_library_skill_files",
    } <= carded
    for gap in _OPEN_GAPS:
        assert gap in registered and gap not in carded, (
            f"{gap} is carded now: drop it from the gaps"
        )
    assert not set(_NO_CARD) & carded - set(CARDED_TOOLS), "a carded tool is not also exempt"


def test_a_file_edit_says_both_totals_before_any_file_name() -> None:
    from daimon.adapters.mcp.tools._skill_change import files_text

    text = files_text({"SKILL.md": "new", "a.py": "new", "b.py": None})
    assert text == "Writes 2 files, keeps 1 file as before. Written: SKILL.md, a.py. Kept: b.py."
