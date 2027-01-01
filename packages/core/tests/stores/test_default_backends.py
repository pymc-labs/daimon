"""A provider is on in every team exactly when the deployment has it configured."""

from __future__ import annotations

import json
import re
import uuid
from pathlib import Path

import pytest
from daimon.core.provider_keys import DEFAULT_KEY_ENV, deployment_keyed_providers
from daimon.core.stores.access_policy import configured_providers, load_backend_policy
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

ANTHROPIC_KEY = "DAIMON_ANTHROPIC__API_KEY"


@pytest.fixture(autouse=True)
def no_deployment_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    for env in (*DEFAULT_KEY_ENV.values(), ANTHROPIC_KEY):
        monkeypatch.delenv(env, raising=False)
    monkeypatch.delenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", raising=False)


@pytest.mark.parametrize("blank", ["", "   "])
def test_a_provider_counts_as_keyed_only_when_its_deployment_key_is_set(
    monkeypatch: pytest.MonkeyPatch, blank: str
) -> None:
    assert deployment_keyed_providers() == {"anthropic"}
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", blank)
    assert deployment_keyed_providers() == {"anthropic"}, "a blank key is no key"
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "set")
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "set")
    assert deployment_keyed_providers() == {"anthropic", "openai", "gemini"}


async def test_a_runtime_row_turns_a_provider_on_for_its_own_team_only(
    db_session: AsyncSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mine = await make_tenant(db_session)
    other = await make_tenant(db_session)
    manifest = tmp_path / "runtime.json"
    row = {
        "tenant_id": str(mine.id),
        "profile": "gemini.inline_reuse",
        "api_key_env": "TENANT_A_GEMINI_KEY",
    }
    manifest.write_text(json.dumps([row]))
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(manifest))
    monkeypatch.setenv("TENANT_A_GEMINI_KEY", "set")

    assert await configured_providers(db_session, tenant_id=mine.id) == ("anthropic", "gemini")
    assert await configured_providers(db_session, tenant_id=other.id) == ("anthropic",)


async def _narrow(session: AsyncSession, tenant_id: uuid.UUID) -> None:
    """A list an admin narrowed on the release that had one."""
    await session.execute(
        text(
            "INSERT INTO tenant_access_policies "
            "(tenant_id, policy, enabled_backends, enabled_backends_explicit) "
            "VALUES (:t, '{}', '[\"anthropic\"]', true)"
        ),
        {"t": tenant_id},
    )


async def test_a_team_with_a_narrowed_list_gets_every_configured_provider(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    for env in DEFAULT_KEY_ENV.values():
        monkeypatch.setenv(env, "set")
    narrowed, fresh = await make_tenant(db_session), await make_tenant(db_session)
    await _narrow(db_session, narrowed.id)

    for tenant in (narrowed, fresh):
        policy = await load_backend_policy(db_session, tenant_id=tenant.id)
        assert policy.providers == ("anthropic", "openai", "gemini")


async def test_saving_the_policy_leaves_the_stored_list_to_the_previous_release(
    db_session: AsyncSession,
) -> None:
    from daimon.core.access_policy import TenantAccessPolicy

    tenant = await make_tenant(db_session)
    await _narrow(db_session, tenant.id)
    await seed_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(invoker_user_ids=("u1",))
    )
    stored = await db_session.execute(
        text(
            "SELECT enabled_backends, enabled_backends_explicit FROM tenant_access_policies "
            "WHERE tenant_id = :t"
        ),
        {"t": tenant.id},
    )
    assert stored.one() == (["anthropic"], True)


def test_nothing_reads_the_stored_provider_list() -> None:
    """The columns stay for the previous release; only the model that maps them, and the
    migrations, name them. The CLI names the key once, to drop it from an older snapshot."""
    root = Path(__file__).parents[4]
    named = re.compile(r"enabled_backends|backends_explicit")
    sources = (
        path
        for tree in ("packages", "web/src", "scripts")
        for suffix in ("*.py", "*.ts", "*.tsx")
        for path in (root / tree).rglob(suffix)
        if not {"tests", "alembic", "node_modules", ".venv"} & set(path.parts)
    )
    dropped = '_RETIRED_SNAPSHOT_KEYS = frozenset({"enabled_backends", "explicit"})'
    found = {
        str(p.relative_to(root))
        for p in sources
        if named.search(p.read_text("utf-8").replace(dropped, ""))
    }
    assert found == {"packages/core/daimon/core/_models.py"}
