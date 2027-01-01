"""The agent's keys file on an OpenAI or Gemini reply (`provider_env`)."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core.credential_env import assemble_env_bytes
from daimon.core.features import snapshot
from daimon.core.self_helpers import self_helper_thread_key
from daimon.core.session_compat import ReplaceSession
from daimon.core.session_snapshot import hash_env_bytes
from daimon.core.stores.agent_files import delete_agent_file
from daimon.core.stores.domain import AgentFileRow, FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.turn import provider_env
from daimon.core.turn.replace_binding import BindingFacts, binding_decision
from daimon.core.turn_keys import answering_env_sha256
from daimon.testing.builders import new_agent_file
from daimon.testing.factories import make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

TENANT, AGENT = uuid.uuid4(), uuid.uuid4()


def row(key: str, content: str) -> AgentFileRow:
    now = datetime.now(UTC)
    return AgentFileRow(
        tenant_id=TENANT, agent_id=AGENT, key=key, content=content, created_at=now, updated_at=now
    )


@pytest.mark.asyncio
async def test_the_file_is_claudes_bytes_and_hash_without_github_tokens(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    rows = [row("API_KEY", "s3cret"), row("CUSTOM_KEY", "ghs_" + "a" * 20)]
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        await new_agent_file(session, tenant, agent_id=AGENT, key="API_KEY", content="s3cret")
        await new_agent_file(
            session, tenant, agent_id=AGENT, key="CUSTOM_KEY", content="ghs_" + "a" * 20
        )
    env = await provider_env.agent_env_file(
        committing_sessionmaker, tenant_id=tenant.id, agent_id=AGENT
    )
    assert env is not None and env.body == assemble_env_bytes(rows, github="keep")
    assert env.sha256 == hash_env_bytes(env.body)
    assert "s3cret" not in repr(env), "the value never reaches a log line"
    async with committing_sessionmaker.begin() as session:
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
    personal = await provider_env.agent_env_file(
        committing_sessionmaker, tenant_id=tenant.id, agent_id=AGENT
    )
    assert personal is not None and personal.body == b"API_KEY=s3cret\n"
    async with committing_sessionmaker.begin() as session:
        await delete_agent_file(session, tenant_id=tenant.id, agent_id=AGENT, key="API_KEY")
    assert (
        await provider_env.agent_env_file(
            committing_sessionmaker, tenant_id=tenant.id, agent_id=AGENT
        )
        is None
    )


@pytest.mark.parametrize("mode", ("off", "shadow"))
async def test_old_lowercase_github_row_keeps_provider_file_and_hash(
    committing_sessionmaker: async_sessionmaker[AsyncSession], mode: str
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        agent_id = uuid.uuid4()
        await session.execute(
            text("""
            INSERT INTO agent_files (tenant_id, agent_id, key, content)
            VALUES (:tenant, :agent, 'gh_token', 'old')
        """),
            {"tenant": tenant.id, "agent": agent_id},
        )
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value=mode,
            set_by=None,
            surface="cli",
        )
    env = await provider_env.agent_env_file(
        committing_sessionmaker, tenant_id=tenant.id, agent_id=agent_id
    )
    assert env is not None
    assert env.body == b"" and env.sha256 == hash_env_bytes(b"")
    recorded = BindingFacts(
        profile="openai.persistent_workspace",
        provider="openai",
        config_revision=1,
        agent="a",
        account_scope="s",
        model="m",
        plan_digest="p",
        env_sha256=hash_env_bytes(b""),
    )
    assert not isinstance(
        binding_decision(recorded, replace(recorded, env_sha256=env.sha256)), ReplaceSession
    )


def request(*, env_file: bool = True, thread: str = "th", contained: object = None) -> Any:
    return SimpleNamespace(
        admission=SimpleNamespace(
            toolset=SimpleNamespace(env_file=env_file), request=None, contained=contained
        ),
        thread_id=thread,
        deps=SimpleNamespace(settings=object()),
        answers_on=("discord",),
        platform="discord",
    )


@pytest.mark.parametrize(
    ("case", "carried"),
    [
        ("on", True),
        ("env_file_off", False),
        ("self_helper", False),
        ("feature_off", False),
        ("contained", False),
    ],
)
def test_keys_go_where_claude_mounts_them_unless_an_admin_turns_them_off(
    monkeypatch, case, carried
) -> None:
    on = case != "feature_off"
    monkeypatch.setattr(snapshot, "deployment_on_everywhere", lambda _s, key, _p: on)
    built = request(
        env_file=case != "env_file_off",
        thread=self_helper_thread_key("th", "a") if case == "self_helper" else "th",
        contained=object() if case == "contained" else None,
    )
    assert provider_env.carries_keys(built) is carried


def test_a_provider_session_names_keys_by_the_file_it_holds() -> None:
    live = cast(Any, SimpleNamespace(effective_config=SimpleNamespace(env_sha256="claude")))
    claude = cast(Any, SimpleNamespace(session_ref=None, env_sha256=None))
    provider = cast(Any, SimpleNamespace(session_ref=object(), env_sha256="openai"))
    assert answering_env_sha256(claude, live) == "claude"
    assert answering_env_sha256(claude, None) is None
    assert answering_env_sha256(provider, live) == "openai"


def test_a_changed_keys_file_replaces_an_openai_session() -> None:
    facts = BindingFacts(
        profile="openai.persistent_workspace",
        provider="openai",
        config_revision=1,
        agent="a",
        account_scope="s",
        model="m",
        plan_digest="p",
        env_sha256="old",
    )
    assert not isinstance(binding_decision(facts, facts), ReplaceSession)
    changed = binding_decision(facts, replace(facts, env_sha256="new"))
    assert isinstance(changed, ReplaceSession)


def sh_request(
    *, thread: str = "th", tenant_id: uuid.UUID = TENANT, sessionmaker: Any = None
) -> Any:
    built = request(thread=thread)
    built.tenant_id = tenant_id
    built.admission.agent = SimpleNamespace(id="agent-1")
    built.deps = SimpleNamespace(settings=object(), sessionmaker=sessionmaker)
    return built


@pytest.mark.asyncio
async def test_a_selfhosted_reply_carries_only_its_agents_keys_in_its_own_tenant(
    monkeypatch,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.turn.selfhosted_host import _keys_file  # pyright: ignore[reportPrivateUsage]

    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        agent = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-1")
        await new_agent_file(session, tenant, agent_id=agent, key="API_KEY", content="s3cret")
        await new_agent_file(
            session,
            tenant,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-2"),
            key="OTHER_AGENT",
            content="other-agent-secret",
        )
        other_tenant = await make_tenant(session)
        await new_agent_file(
            session,
            other_tenant,
            agent_id=derive_agent_uuid(tenant_id=other_tenant.id, ma_agent_id="agent-1"),
            key="OTHER_TENANT",
            content="other-tenant-secret",
        )
    monkeypatch.setattr(snapshot, "deployment_on_everywhere", lambda _s, _k, _p: True)
    text = await _keys_file(sh_request(tenant_id=tenant.id, sessionmaker=committing_sessionmaker))
    assert text == "API_KEY=s3cret\n"
    assert "OTHER_AGENT" not in text and "OTHER_TENANT" not in text


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["feature_off", "self_helper", "env_file_off", "no_keys", "huge"])
async def test_a_selfhosted_reply_carries_no_keys_where_openai_carries_none(
    monkeypatch,
    case,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.turn.selfhosted_host import _keys_file  # pyright: ignore[reportPrivateUsage]

    big = "x" * (64 * 1024)

    from daimon.core.ma_identity import derive_agent_uuid

    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        if case != "no_keys":
            await new_agent_file(
                session,
                tenant,
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-1"),
                key="API_KEY",
                content=big if case == "huge" else "s3cret",
            )
    monkeypatch.setattr(
        snapshot, "deployment_on_everywhere", lambda _s, _k, _p: case != "feature_off"
    )
    built = sh_request(
        thread=self_helper_thread_key("th", "a") if case == "self_helper" else "th",
        tenant_id=tenant.id,
        sessionmaker=committing_sessionmaker,
    )
    built.admission.toolset.env_file = case != "env_file_off"
    assert await _keys_file(built) is None
