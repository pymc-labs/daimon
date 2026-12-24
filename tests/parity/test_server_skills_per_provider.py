"""Executable record: how a followed server skill update reaches each provider.

A web agent is a Managed Agents record, so the one sync target repins it there,
with no consent to check. An agent switched to OpenAI or Gemini runs that record
on its next turn, without custom skills unless an operator representation pins
the exact source. A repin outdates that pin, so the operator updates it. Self-hosted
runs a web agent only on a model its tenant's harness offers, so a tenant without an
offer cannot pick it. Change this record with the behaviour, never delete it.
"""

from __future__ import annotations

import dataclasses
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import cast

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.web.runtime import WebRuntime
from daimon.adapters.web.server_skills import sync_deps
from daimon.core.channel_backend import AgentBackendRefused
from daimon.core.config import Settings, WebSettings
from daimon.core.github_credentials import build_multifernet
from daimon.core.server_skills.anthropic import ManagedAgentsTarget
from daimon.core.server_skills.node import SkillsNode
from daimon.core.server_skills.selfhosted import SelfHostedTarget
from daimon.core.stores.domain import BackendAgent, SourceRepresentation
from daimon.core.turn.runtime_manifest import preview_source_drops, source_preservation_pin
from mux.contracts.ids import ModelRef, ResourceRef, Revision, Scope, SkillRef
from mux.contracts.resources import Agent, AgentSpec, Environment, EnvironmentSpec
from mux.errors import UnsupportedCapability
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy.ext.asyncio import async_sessionmaker

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def with_skill_version(source: BackendAgent, skill_id: str, version: str) -> BackendAgent:
    """The captured source as it reads once the skill is pinned to `version`."""

    def swap(skills: tuple[SkillRef, ...] | None) -> tuple[SkillRef, ...] | None:
        if skills is None:
            return None
        return tuple(
            s.model_copy(update={"version": version, "digest": None}) if s.id == skill_id else s
            for s in skills
        )

    update: dict[str, object] = {}
    for field in ("effective_spec", "ungated_spec", "owner_spec"):
        spec: AgentSpec | None = getattr(source, field)
        if spec is not None:
            update[field] = spec.model_copy(update={"skills": swap(spec.skills)})
    if source.source is not None:
        native = source.source
        spec = native.spec.model_copy(update={"skills": swap(native.spec.skills)})
        update["source"] = native.model_copy(update={"spec": spec})
    return source.model_copy(update=update)


def _source() -> BackendAgent:
    tenant = uuid.uuid4()
    skills = (SkillRef(id="skill_1", version="1", source="custom"),)
    spec = AgentSpec(
        name="helper",
        model=ModelRef(provider="anthropic", id="claude-haiku-5-5"),
        system="Help.",
        skills=skills,
    )
    ref = ResourceRef(
        provider="anthropic",
        kind="agent",
        id="agent",
        account_scope_id="workspace",
        tenant_id=str(tenant),
        account_id="a",
    )
    environment = Environment(
        ref=ref.model_copy(update={"kind": "environment", "id": "env"}),
        revision=Revision(local=1, native="1"),
        spec=EnvironmentSpec(name="box"),
        created_at=NOW,
    )
    return BackendAgent(
        tenant_id=tenant,
        agent_id=uuid.uuid4(),
        name="helper",
        configuration_digest="digest",
        source=Agent(ref=ref, revision=Revision(local=1, native="1"), spec=spec, created_at=NOW),
        effective_spec=spec,
        resource_scope=Scope(
            tenant_id=str(tenant), account_id="a", principal_id="p", authorization_id="s"
        ),
        environment=environment,
        memory_required=False,
        memory_read_only=True,
        asks_before_publishing=False,
    )


async def test_the_managed_agents_target_holds_no_consent_beside_the_self_hosted_one() -> None:
    """Every follower is repinned on its record, Claude's or a self-hosted agent's; nothing asks
    its owner first."""
    async with httpx.AsyncClient() as http:
        runtime = WebRuntime(
            settings=Settings(_env_file=None, database={"url": "postgresql+asyncpg://u:p@h/db"}),  # pyright: ignore[reportCallIssue, reportArgumentType]
            web=WebSettings(public_url="https://web.example.com"),  # pyright: ignore[reportCallIssue, reportArgumentType]
            sessionmaker=async_sessionmaker(),
            http_client=http,
            fernet=build_multifernet((Fernet.generate_key().decode(),)),
            anthropic=build_fake_anthropic(MARouter().dispatch),
        )
        node = SimpleNamespace(server=SimpleNamespace(name="data"))
        deps = sync_deps(runtime, cast(SkillsNode, node))
    assert [type(t) for t in deps.targets] == [ManagedAgentsTarget, SelfHostedTarget]
    target = cast(ManagedAgentsTarget, deps.targets[0])
    fields = [field.name for field in dataclasses.fields(target)]
    assert fields == ["client"], "the target holds no consent keeper"


@pytest.mark.parametrize("provider", ["openai", "gemini"])
def test_other_providers_drop_custom_skills_so_a_version_keeps_their_drops(provider: str) -> None:
    """What is off names skills, never a version, so a repin leaves it the same."""
    source = _source()
    model = ModelRef(provider=provider, id="model")
    before = preview_source_drops(source, model)
    after = preview_source_drops(with_skill_version(source, "skill_1", "2"), model)
    assert before.skills == () and "skills" in before.declared_drops, "custom skills are dropped"
    assert after.declared_drops == before.declared_drops, "a new version keeps the same drops"


@pytest.mark.parametrize("provider", ["openai", "gemini"])
def test_an_operator_representation_is_outdated_by_any_repin(provider: str) -> None:
    """A representation pins the exact source, so a repin outdates it for the operator."""
    source = _source()
    model = ModelRef(provider=provider, id="model")
    spec = source.effective_spec
    assert spec is not None
    represented = SourceRepresentation(
        target=AgentSpec(name=spec.name, model=model, system=spec.system, skills=spec.skills),
        source_pin=source_preservation_pin(source),
    )
    held = source.model_copy(update={"representations": (represented,)})
    assert preview_source_drops(held, model).skills == spec.skills, "it maps skills as pinned"
    with pytest.raises(UnsupportedCapability, match="source_representation"):
        preview_source_drops(with_skill_version(held, "skill_1", "2"), model)


def test_self_hosted_refuses_a_web_agent_without_the_tenants_offer() -> None:
    """Self-hosted is an agent model only where the tenant's harness offers one."""
    from daimon.core.selfhosted_models import ModelOffer, offered_model
    from daimon.core.stores.domain import TenantBackendPolicy

    policy = TenantBackendPolicy(
        tenant_id=uuid.uuid4(), revision="1", enabled_backends=("anthropic", "selfhosted")
    )
    for model in (None, "gateway/model"):
        with pytest.raises(AgentBackendRefused, match="model not selectable"):
            offered_model(ModelOffer(policy, None), "selfhosted", model)
