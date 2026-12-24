"""`daimon artifacts import` and `lock`: a dry run writes nothing, --apply keeps each page."""

import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from cryptography.fernet import Fernet
from daimon.adapters.cli.commands import artifacts as commands
from daimon.adapters.cli.main import app
from daimon.core.artifact_pages.access import PageChange
from daimon.core.config import ArtifactPagesSettings
from daimon.core.stores import artifact_pages, workflows
from daimon.core.stores.artifact_pages import get_by_public_id
from daimon.core.stores.domain import LockWriter
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.testing.factories import make_tenant
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import async_sessionmaker
from typer.testing import CliRunner

GUILD = "777"
LINK = "legacy-link-value-0123456789"


def _bundle(guild: str = GUILD) -> dict[str, object]:
    return {
        "version": 1,
        "guild_id": guild,
        "exported_at": "2026-03-01T00:00:00Z",
        "page": {
            "legacy_url": "https://pages.example.org/a/q3-plan",
            "public_id": "abcdefgh23",
            "slug": "q3-plan",
            "title": "Q3 plan",
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-02-01T00:00:00Z",
            "owner": {"discord_id": "1001"},
            "access": "public",
            "link_secret": LINK,
            "current_version": 1,
            "versions": [
                {
                    "version": 1,
                    "html": '<img src="https://tracker.example.com/p.png">',
                    "created_at": "2026-01-01T00:00:00Z",
                }
            ],
        },
    }


@pytest.fixture
async def operator(db_nullpool_engine, db_clean, monkeypatch):
    factory = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with factory.begin() as db:
        tenant = await make_tenant(db, platform="discord", workspace_id=GUILD)
    settings = SimpleNamespace(
        artifact_pages=ArtifactPagesSettings(workspaces="*"),
        features={"artifacts": "on"},
        crypto=SimpleNamespace(keys=[SecretStr(Fernet.generate_key().decode())]),
        web=SimpleNamespace(artifact_asset_hosts=(), artifact_content_url=None),
    )

    @asynccontextmanager
    async def runtime(_settings, *, role="app"):
        yield SimpleNamespace(sessionmaker=factory, anthropic=object(), settings=settings)

    async def agent(*_args, **_kwargs):
        return SimpleNamespace(id="agent-1")

    monkeypatch.setattr(commands, "build_runtime", runtime)
    monkeypatch.setattr(commands, "load_settings", lambda: None)
    monkeypatch.setattr(commands, "find_agent_by_daimon_tag", agent)
    return SimpleNamespace(tenant=tenant, factory=factory, settings=settings)


async def run(operator, folder: Path, *extra: str):
    args = [
        "artifacts",
        "import",
        str(folder),
        "--tenant",
        str(operator.tenant.id),
        "--agent",
        "analyst",
    ]
    return await asyncio.to_thread(CliRunner().invoke, app, [*args, *extra])


async def test_a_dry_run_writes_nothing_and_apply_keeps_the_page(operator, tmp_path):
    (tmp_path / "q3-plan.json").write_text(json.dumps(_bundle()))

    dry = await run(operator, tmp_path)
    assert dry.exit_code == 0, dry.output
    assert "q3-plan" in dry.output and "create" in dry.output
    assert "tracker.example.com" in dry.output and "Dry run" in dry.output
    assert LINK not in dry.output
    async with operator.factory() as db:
        assert await get_by_public_id(db, "abcdefgh23") is None

    done = await run(operator, tmp_path, "--apply")
    assert done.exit_code == 0, done.output
    async with operator.factory() as db:
        page = await get_by_public_id(db, "abcdefgh23")
    assert page is not None and page.link_secret == LINK

    again = await run(operator, tmp_path, "--apply")
    assert "replace" in again.output and again.exit_code == 0, again.output


async def test_files_for_another_server_or_a_bad_file_write_nothing(operator, tmp_path):
    (tmp_path / "a.json").write_text(json.dumps(_bundle(guild="888")))
    wrong = await run(operator, tmp_path, "--apply")
    assert wrong.exit_code != 0 and "888" in wrong.output

    (tmp_path / "a.json").write_text(json.dumps({**_bundle(), "extra": LINK}))
    bad = await run(operator, tmp_path, "--apply")
    assert bad.exit_code != 0 and LINK not in bad.output, bad.output
    async with operator.factory() as db:
        assert await get_by_public_id(db, "abcdefgh23") is None


async def test_a_server_the_deployment_leaves_out_of_artifacts_is_refused(operator, tmp_path):
    (tmp_path / "a.json").write_text(json.dumps(_bundle()))
    operator.settings.artifact_pages = ArtifactPagesSettings(workspaces=(uuid.uuid4(),))
    refused = await run(operator, tmp_path)
    assert refused.exit_code != 0 and "DAIMON_ARTIFACT_PAGES__WORKSPACES" in refused.output


async def test_a_provisional_export_can_be_previewed_but_not_applied(operator, tmp_path):
    (tmp_path / "a.json").write_text(json.dumps({**_bundle(), "provisional": True}))

    preview = await run(operator, tmp_path)
    assert preview.exit_code == 0, preview.output
    refused = await run(operator, tmp_path, "--apply")
    assert refused.exit_code != 0 and "re-export with --apply first" in refused.output
    async with operator.factory() as db:
        assert await get_by_public_id(db, "abcdefgh23") is None


async def test_each_file_is_read_once_so_what_was_checked_is_imported(
    operator, tmp_path, monkeypatch
):
    (tmp_path / "q3-plan.json").write_text(json.dumps(_bundle()))
    reads: list[str] = []
    read = commands._read
    monkeypatch.setattr(commands, "_read", lambda path: reads.append(path.name) or read(path))

    done = await run(operator, tmp_path, "--apply")

    assert done.exit_code == 0, done.output
    assert reads == ["q3-plan.json"], "a file changed after the checks is never imported"


async def test_a_lock_pins_only_a_sealed_private_workflow_version(operator, tmp_path):
    """`--writer` names a published version; one not sealed and private is refused."""
    tenant = operator.tenant.id
    async with operator.factory.begin() as db:
        owner = await get_or_create_platform_principal(
            db, tenant_id=tenant, platform="discord", external_id="1001"
        )
        await artifact_pages.publish(
            db, tenant_id=tenant, agent_id="agent-1", account_id=owner.account_id,
            is_admin=False, slug="feed", title="Feed", html="<p>f</p>",
            change=PageChange(access="people"), origin=None, new_link=False,
            now=datetime.now(UTC), limits=ArtifactPagesSettings(),
        )  # fmt: skip
        pins = {}
        for name, sealed in (("sealed", True), ("open", False)):
            spec = {"name": name, "visibility": "private", "sealed": sealed}
            flow = await workflows.create_workflow(
                db, tenant_id=tenant, owner_account_id=owner.account_id, name=name, spec=spec
            )
            await workflows.publish_version(
                db, tenant_id=tenant, workflow_id=flow.id, spec=spec, spec_hash="h",
                source="web", published_by=owner.account_id,
            )  # fmt: skip
            pins[name] = f"{flow.id}@1"
    readers = tmp_path / "readers.json"
    readers.write_text(
        json.dumps([{"email": "a@example.com", "google_sub": "a", "discord_id": "1001"}])
    )
    until = (datetime.now(UTC) + timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%S")

    async def lock(writer: str):
        args = ["artifacts", "lock", "feed", "--tenant", str(tenant), "--readers", str(readers),
                "--until", until, "--writer", writer]  # fmt: skip
        return await asyncio.to_thread(CliRunner().invoke, app, args)

    refused = await lock(pins["open"])
    assert refused.exit_code != 0 and "sealed and private" in refused.output, refused.output
    done = await lock(pins["sealed"])
    assert done.exit_code == 0, done.output
    async with operator.factory() as db:
        page = await artifact_pages.get_by_slug(db, tenant_id=tenant, slug="feed")
    flow_id, _, _ = pins["sealed"].partition("@")
    assert page is not None and page.lock is not None, page
    assert page.lock.writer == LockWriter(workflow_id=uuid.UUID(flow_id), version=1)


async def test_a_lock_takes_the_bundles_iso_time_and_a_writer_a_reader_owns(operator, tmp_path):
    """`--until` reads the export bundle's ISO 8601 form (an offset, fractional seconds, or
    `Z`); `--writer` names a workflow owned by a reader who manages the page."""
    tenant = operator.tenant.id
    async with operator.factory.begin() as db:
        owner, stranger = [
            await get_or_create_platform_principal(
                db, tenant_id=tenant, platform="discord", external_id=discord_id
            )
            for discord_id in ("1001", "1002")
        ]
        await artifact_pages.publish(
            db, tenant_id=tenant, agent_id="agent-1", account_id=owner.account_id,
            is_admin=False, slug="feed", title="Feed", html="<p>f</p>",
            change=PageChange(access="people"), origin=None, new_link=False,
            now=datetime.now(UTC), limits=ArtifactPagesSettings(),
        )  # fmt: skip
        pins = {}
        spec = {"name": "w", "visibility": "private", "sealed": True}
        for name, account in (("mine", owner), ("theirs", stranger)):
            flow = await workflows.create_workflow(
                db, tenant_id=tenant, owner_account_id=account.account_id, name=name, spec=spec
            )
            await workflows.publish_version(
                db, tenant_id=tenant, workflow_id=flow.id, spec=spec, spec_hash="h",
                source="web", published_by=account.account_id,
            )  # fmt: skip
            pins[name] = f"{flow.id}@1"
    readers = tmp_path / "readers.json"
    readers.write_text(
        json.dumps(
            [
                {"email": "a@example.com", "google_sub": "a", "discord_id": "1001"},
                {"email": "b@example.com", "google_sub": "b", "discord_id": "1002"},
            ]
        )
    )
    soon = datetime.now(UTC) + timedelta(days=7)

    async def lock(until: str, writer: str):
        args = ["artifacts", "lock", "feed", "--tenant", str(tenant), "--readers", str(readers),
                "--until", until, "--writer", writer]  # fmt: skip
        return await asyncio.to_thread(CliRunner().invoke, app, args)

    refused = await lock(soon.isoformat(), pins["theirs"])
    assert refused.exit_code != 0 and "owner must be a reader" in refused.output, refused.output
    bad = await lock("next week", pins["mine"])
    assert bad.exit_code != 0 and "ISO 8601" in bad.output, bad.output
    for until in (soon.isoformat(), soon.strftime("%Y-%m-%dT%H:%M:%S.%fZ")):
        done = await lock(until, pins["mine"])
        assert done.exit_code == 0, (until, done.output)
    async with operator.factory() as db:
        page = await artifact_pages.get_by_slug(db, tenant_id=tenant, slug="feed")
    assert page is not None and page.lock is not None, page
    assert page.lock.until == soon, "the bundle's own form, microseconds and all"

    unlocked = await asyncio.to_thread(
        CliRunner().invoke, app, ["artifacts", "unlock", "feed", "--tenant", str(tenant)]
    )
    assert unlocked.exit_code == 0, unlocked.output
    async with operator.factory() as db:
        page = await artifact_pages.get_by_slug(db, tenant_id=tenant, slug="feed")
    assert page is not None and page.lock is None and page.expires_at == soon
