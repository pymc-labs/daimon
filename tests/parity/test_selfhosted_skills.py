"""Executable record: where a self-hosted agent's skills are written and read from.

A skill, a channel skill or a new version goes to Daimon's own catalog (`neutral_skill_versions`),
never to a provider. Every way to add a skill to an agent ends in `add_agent_skill`, which routes a
self-hosted agent to `skills.selfhosted`; every way to add one to a channel ends in
`add_skill_to_channel`. A new caller of either is a new path: decide it here. A library skill an
agent pins is copied into the catalog once (`pin_library_skills`); a server skill is kept there too
and its followers repinned (`server_skills.selfhosted`). Skills synced from a GitHub repo go to the
catalog and are pinned on the record (`skill_sync.selfhosted`); every way to sync ends in
`sync_agent_skills`.

The library lists and reads them with or without an Anthropic key (`skill_listing.library_rows`):
the web app, the CLI, the MCP tools and the agent's GitHub panel read one listing. A catalog skill,
or any skill with no key, is also saved, restored, forked, deleted and imported from GitHub in the
catalog (`run_skill_sync` takes the sessions for it), and its versions are listed and counted from
the catalog rows. Change this record with the behaviour.

Sizes count decoded bytes everywhere (28 MiB a skill, 56 MiB a reply): a skill is refused when it
is added, and a reply that still holds too many leaves the last ones out with a notice.
"""

from __future__ import annotations

import ast
import datetime as dt
import inspect
import uuid
from pathlib import Path

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core import channel_skills, skill_library
from daimon.core.agent_editing import AgentActor, AgentEditDeps
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER, without_anthropic
from daimon.core.authz import Subject, Surface
from daimon.core.mux_backend import resource_scope
from daimon.core.skill_library_files import (
    create_custom_skill,
    read_library_files,
    restore_library_version,
    save_library_files,
)
from daimon.core.skill_sync.orchestrator import sync_agent_skills
from daimon.core.skills.add import add_agent_skill
from daimon.core.skills.ingest import SkillBundle, bundle_from_files
from daimon.core.skills.pipeline import run_skill_sync
from daimon.core.skills.selfhosted import add_selfhosted_skill, catalog_of
from daimon.core.specs import SkillRepo
from daimon.core.stores.domain import ChannelSkillRow
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.turn.selfhosted_tools import build_turn_tools, load_turn_skill_bundles
from daimon.testing.archives import make_tarball
from daimon.testing.crypto import make_fernet
from daimon.testing.db import (  # noqa: F401
    db_clean,
    db_engine,
    db_schema,
)
from daimon.testing.db import (
    db_session_factory as db_session_factory,
)
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ModelRef, Revision, SkillRef
from mux.contracts.resources import AgentPatch, AgentSpec
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

PACKAGES = Path(channel_skills.__file__).parents[3]

#: Modules that add a skill to an agent: all through `add_agent_skill`.
AGENT_SKILL_PATHS = {
    "adapters/cli/daimon/adapters/cli/commands/skills.py",
    "adapters/discord/daimon/adapters/discord/agent_setup/add_skill.py",
    "adapters/mcp/daimon/adapters/mcp/tools/skill_uploads.py",
    "adapters/slack/daimon/adapters/slack/agent_setup/add_skill.py",
    "adapters/teams/daimon/adapters/teams/add_skill.py",
    "core/daimon/core/agent_convert.py",
    "core/daimon/core/agent_fork.py",
    "core/daimon/core/agent_skill_files.py",
    "testing/daimon/testing/admin_resources.py",
}
#: Modules that add a skill to a channel: all through `add_skill_to_channel`.
CHANNEL_SKILL_PATHS = {
    "adapters/cli/daimon/adapters/cli/commands/channels.py",
    "adapters/discord/daimon/adapters/discord/agent_setup/channel_skills_view.py",
    "adapters/mcp/daimon/adapters/mcp/tools/channel_skills.py",
    "adapters/slack/daimon/adapters/slack/agent_setup/channel_skills.py",
    "adapters/teams/daimon/adapters/teams/channel_settings.py",
    "core/daimon/core/channel_settings.py",
    "testing/daimon/testing/admin_resources.py",
}
#: Modules that sync an agent's repo skills: all through `sync_agent_skills`, which takes a
#: self-hosted agent by its id or name and, for one, the account its skills are written as.
SYNC_PATHS = {
    "adapters/cli/daimon/adapters/cli/commands/skills.py",
    "adapters/mcp/daimon/adapters/mcp/tools/agents.py",
    "core/daimon/core/agent_github.py",
    "core/daimon/core/skill_sync/resync.py",
}


def callers(name: str) -> set[str]:
    found: set[str] = set()
    for path in PACKAGES.glob("*/**/*.py"):
        relative = path.relative_to(PACKAGES)
        if "tests" in relative.parts or relative.parts[0] == "alembic":
            continue
        tree = ast.parse(path.read_text())
        if any(
            isinstance(node, ast.Call)
            and getattr(node.func, "id", getattr(node.func, "attr", None)) == name
            for node in ast.walk(tree)
        ):
            found.add(relative.as_posix())
    return found


@pytest.mark.parametrize(
    ("name", "expected", "definer"),
    [
        ("add_agent_skill", AGENT_SKILL_PATHS, "core/daimon/core/skills/add.py"),
        ("add_skill_to_channel", CHANNEL_SKILL_PATHS, "core/daimon/core/channel_skills.py"),
        ("sync_agent_skills", SYNC_PATHS, "core/daimon/core/skill_sync/orchestrator.py"),
    ],
)
def test_every_add_path_is_a_recorded_one(name: str, expected: set[str], definer: str) -> None:
    assert callers(name) - {definer} == expected


async def test_an_agent_skill_is_added_without_any_anthropic_call(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    scope = resource_scope(tenant_id=str(tenant.id), account_id=str(account.id))
    record = await SelfHostedAgents(db_session_factory).create(
        scope,
        AgentSpec(name="helper", model=ModelRef(provider="selfhosted", id="gpt-6-luna")),
        key="create",
    )

    class NoAnthropic:
        def __getattribute__(self, name: str) -> object:
            raise AssertionError(f"selfhosted skill add accessed Anthropic.{name}")

    async def allow(_facts: object) -> None:
        return None

    with without_anthropic():
        added = await add_agent_skill(
            NoAnthropic(),  # type: ignore[arg-type]
            db_session_factory,
            tenant_id=tenant.id,
            agent=ma_agent(id=record.ref.id, name="helper"),
            agent_name="helper",
            bundle=bundle_from_files(
                {"SKILL.md": b"---\nname: notes\ndescription: Notes.\n---\nTake notes."}
            ),
            origin="test",
            added_by_account_id=account.id,
            recheck=allow,  # type: ignore[arg-type]
        )

    assert added.action == "created" and added.skill_id.startswith("sh_skill_")


def compressible(name: str, size: int) -> SkillBundle:
    """`size` decoded bytes that zip to a few hundred: the zipped size says nothing."""
    manifest = f"---\nname: {name}\ndescription: Notes.\n---\nTake notes.".encode()
    return bundle_from_files({"SKILL.md": manifest, "data.bin": b"0" * (size - len(manifest))})


async def test_sizes_count_decoded_bytes_at_the_channel_add_and_the_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    mib = 1024 * 1024
    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    scope = resource_scope(tenant_id=str(tenant.id), account_id=str(account.id))
    record = await SelfHostedAgents(db_session_factory).create(
        scope,
        AgentSpec(name="helper", model=ModelRef(provider="selfhosted", id="gpt-6-luna")),
        key="create",
    )

    async def allow(_facts: object) -> None:
        return None

    async def store(bundle: SkillBundle, *, attach: bool):
        return await add_selfhosted_skill(
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=record.ref.id,
            account_id=account.id,
            bundle=bundle,
            recheck=allow,  # type: ignore[arg-type]
            attach=attach,
        )

    bundles = {name: compressible(name, 20 * mib) for name in ("one", "two", "three")}
    held = [await store(bundles["one"], attach=True), await store(bundles["two"], attach=True)]
    by_id = {item.skill_id: bundles[name] for item, name in zip(held, ("one", "two"), strict=True)}
    third = await store(bundles["three"], attach=False)
    assert third.version is not None
    pins = [{"type": "custom", "skill_id": item.skill_id, "version": item.version} for item in held]
    async with db_session_factory() as db:
        refused = await channel_skills.choose_channel_skill(
            db,
            None,  # type: ignore[arg-type]
            tenant_id=tenant.id,
            channel_id="C1",
            skill="helper/three",
            agent=ma_agent(id=record.ref.id, name="helper", skills=pins),
            current=(),
            platform="slack",
            platform_skills={},
            settings=None,
        )
    assert refused == "too_large", "40 MiB held plus 20 MiB added is over 56 MiB decoded"

    channel = ChannelSkillRow(
        tenant_id=tenant.id,
        platform="slack",
        channel_id="C1",
        skill_id=third.skill_id,
        version=third.version,
        name="three",
        owner_agent_name=None,
        added_by_account_id=None,
        added_at=dt.datetime(2026, 10, 20, tzinfo=dt.UTC),
    )
    tools = build_turn_tools(
        daimon_mcp_url="https://mcp.example/mcp",
        tenant_id=tenant.id,
        platform="slack",
        channel_id="C1",
        agent_names=("helper",),
        skill_bundles={
            **{(item.skill_id, item.version): by_id[item.skill_id] for item in held},
            (third.skill_id, third.version): bundles["three"],
        },
        agent_skills=tuple(SkillRef(id=item.skill_id, version=item.version) for item in held),
        channel_skills=(channel,),
    )
    assert [skill.name for skill in tools.skills] == ["one", "two"]
    assert [(skip.reason, skip.name) for skip in tools.skipped] == [("too_large", "three")]


def skill_md(name: str) -> bytes:
    return f"---\nname: {name}\ndescription: Does {name}.\n---\nDo {name}.".encode()


async def test_library_and_github_skills_load_and_are_listed_with_no_anthropic_key(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """One agent holds a library skill and a repo's skill; the turn loads both, the listing shows both."""
    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    scope = resource_scope(tenant_id=str(tenant.id), account_id=str(account.id))
    records = SelfHostedAgents(db_session_factory)
    record = await records.create(
        scope,
        AgentSpec(name="helper", model=ModelRef(provider="selfhosted", id="gpt-6-luna")),
        key="create",
    )
    keyless = AsyncAnthropic(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
    deps = AgentEditDeps(
        door_names=frozenset(), client=keyless, session_factory=db_session_factory, public_url=None
    )
    actor = AgentActor(
        tenant_id=tenant.id,
        account_id=account.id,
        subject=Subject(is_admin=True, platform_user_id=str(account.id)),
        surface=Surface.WEB,
    )
    tarball = make_tarball({"r-main/deploy/SKILL.md": skill_md("deploy")})
    http = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=tarball))
    )

    with without_anthropic():
        # A library skill, as the library page and a server skill's sync store it.
        library = await create_custom_skill(
            deps, actor=actor, files={"SKILL.md": skill_md("notes")}
        )
        synced = await sync_agent_skills(
            principal_id=uuid.uuid4(),
            tenant_id=tenant.id,
            agent_name="helper",
            target_ma_agent_id=record.ref.id,
            account_id=account.id,
            repos=[SkillRepo(url="https://github.com/o/r", branch="main", split=True)],
            sessionmaker=db_session_factory,
            fernet=make_fernet(),
            http_client=http,
            anthropic_client=keyless,
        )
        held = await records.retrieve(scope, record.ref)
        await records.update(
            scope,
            record.ref,
            AgentPatch(skills=(*(held.spec.skills or ()), SkillRef(id=library.id, version="1"))),
            expected=Revision(local=held.revision.local),
            key="pin",
        )
        agent = await records.retrieve(scope, record.ref)
        loaded = await load_turn_skill_bundles(
            tmp_path,
            agent.spec.skills or (),
            scope=scope,
            catalog=catalog_of(db_session_factory, tenant.id),
            agent=agent,
        )
    listed = await skill_library.list_library(deps, actor=actor, descriptions={})

    assert synced.synced == 1
    assert sorted(bundle.preview.name for bundle in loaded.values()) == ["deploy", "notes"]
    assert sorted(skill.name for skill in listed) == ["helper/deploy", "notes"]


def test_every_library_import_names_the_catalog_sessions() -> None:
    """With no Anthropic key an import stores into the catalog, which needs the sessions."""
    sessions = inspect.signature(run_skill_sync).parameters["sessions"]
    assert sessions.default is inspect.Parameter.empty, "a caller cannot leave the sessions out"
    for path in PACKAGES.glob("*/**/*.py"):
        relative = path.relative_to(PACKAGES)
        if "tests" in relative.parts or relative.parts[0] == "alembic":
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if (
                isinstance(node, ast.Call)
                and getattr(node.func, "id", getattr(node.func, "attr", None)) == "run_skill_sync"
                and relative.name != "pipeline.py"
            ):
                assert "sessions" in {kw.arg for kw in node.keywords}, relative.as_posix()


async def test_library_skill_versions_are_saved_restored_and_counted_with_no_anthropic_key(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The library keeps every version, restores an old one as the next, and lists them newest first."""
    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    keyless = AsyncAnthropic(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
    deps = AgentEditDeps(
        door_names=frozenset(), client=keyless, session_factory=db_session_factory, public_url=None
    )
    actor = AgentActor(
        tenant_id=tenant.id,
        account_id=account.id,
        subject=Subject(is_admin=True, platform_user_id=str(account.id)),
        surface=Surface.WEB,
    )
    with without_anthropic():
        created = await create_custom_skill(
            deps, actor=actor, files={"SKILL.md": skill_md("notes")}
        )
        changed = skill_md("notes").replace(b"Do notes.", b"Do notes, dated.").decode()
        saved = await save_library_files(
            deps,
            actor=actor,
            skill_id=created.id,
            files={"SKILL.md": changed},
            expected_version="1",
        )
        restored = await restore_library_version(
            deps, actor=actor, skill_id=created.id, version="1"
        )
        versions = await skill_library.skill_versions(deps, actor=actor, skill_id=created.id)
        latest = await read_library_files(deps, actor=actor, skill_id=created.id)

    assert (created.version, saved.version, restored.version) == ("1", "2", "3")
    assert [v.version for v in versions] == ["3", "2", "1"]
    assert latest.files[0].content == skill_md("notes").decode()
