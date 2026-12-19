"""A seeded self-hosted record keeps the agent's own skills; platform ones come per turn."""

from __future__ import annotations

from daimon.core.defaults.metadata import build_metadata
from daimon.core.defaults.owned import owned_agent_spec, owned_scope, reconcile_owned_agent
from daimon.core.defaults.report import Action
from daimon.core.specs import AgentSpec, SkillRef
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.factories import make_tenant
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentPatch
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

SPEC = AgentSpec(
    name="daimon",
    model="claude-sonnet-5-5",
    system="Help.",
    skills=[
        SkillRef(type="custom", skill_id="marimo_notebooks"),
        SkillRef(type="anthropic", skill_id="pdf"),
        SkillRef(type="anthropic", skill_id="docx", platforms=("teams",)),
    ],
)
SELFHOSTED = ModelRef(provider="selfhosted", id="gpt-6-luna")


def test_a_selfhosted_record_keeps_only_the_unrestricted_skills() -> None:
    record = owned_agent_spec(SPEC, default=SELFHOSTED, metadata={})
    assert [(skill.id, skill.version) for skill in record.skills or ()] == [
        ("marimo_notebooks", None),
        ("pdf", None),
    ]


def test_an_openai_record_attaches_its_skills_later() -> None:
    record = owned_agent_spec(SPEC, default=ModelRef(provider="openai", id="gpt-6"), metadata={})
    assert record.skills is None


async def test_apply_gives_a_seeded_record_its_skills_once(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    scope = owned_scope(tenant.id, None)
    agents = SelfHostedAgents(db_session_factory)
    metadata = build_metadata(tenant_id=tenant.id, name="daimon", managed=True)
    bare = owned_agent_spec(SPEC, default=SELFHOSTED, metadata=metadata)
    created = await agents.create(
        scope, bare.model_copy(update={"skills": None}), key=f"{tenant.id}:daimon"
    )

    async def apply(*, managed: bool = True, dry_run: bool = False) -> Action:
        outcome = await reconcile_owned_agent(
            db_session_factory,
            SPEC,
            tenant_id=tenant.id,
            dry_run=dry_run,
            account_id=None,
            managed=managed,
            create_only=False,
            door_names=frozenset(),
        )
        return outcome.action

    assert await apply(dry_run=True) is Action.UPDATED
    assert (await agents.retrieve(scope, created.ref)).spec.skills is None
    assert await apply() is Action.UPDATED
    skills = (await agents.retrieve(scope, created.ref)).spec.skills
    assert [skill.id for skill in skills or ()] == ["marimo_notebooks", "pdf"]
    assert await apply() is Action.SKIPPED
    # A person's own edit is never overwritten.
    live = await agents.retrieve(scope, created.ref)
    await agents.update(
        scope, live.ref, AgentPatch(skills=()), expected=live.revision, key="emptied"
    )
    assert await apply() is Action.SKIPPED
