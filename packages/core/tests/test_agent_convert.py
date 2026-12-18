"""Converting a Managed Agents agent to a Daimon record: copy, then delete the MA twin."""

import io
import re
import uuid
import zipfile
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import anthropic
import httpx
import pytest
from daimon.core import agent_convert, agent_lifecycle
from daimon.core._models import NeutralSkillVersion
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.agent_convert import convert_agent_to_anthropic, convert_agent_to_daimon
from daimon.core.authz import Subject
from daimon.core.defaults.ma_index import SkillVersionNotFoundError
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_CONVERTED_FROM,
    MA_METADATA_KEY_READER_OF,
    MA_METADATA_KEY_READER_SOURCE,
)
from daimon.core.defaults.owned import owned_scope
from daimon.core.errors import UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.memory_store import selfhosted_store
from daimon.core.mux_backend import resource_scope
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.selfhosted_models import catalog_row
from daimon.core.skills import selfhosted
from daimon.core.skills.add import SkillAddResult
from daimon.core.stores import agent_memory_stores as bindings
from daimon.core.stores import selfhosted_catalog
from daimon.core.stores.access_policy import load_access_policy, set_access_policy
from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog
from daimon.core.stores.selfhosted_memory import SHARED_SCOPE, channel_scope, personal_scope
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn import session_skills
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ModelRef, Provider, SkillRef
from mux.drivers.selfhosted.wire import ModelEntry
from mux.errors import ProviderError
from mux.profiles import PERSISTENT_WORKSPACE
from mux.profiles.selfhosted import LOOP
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    MARouter,
    build_fake_anthropic,
    combine_handlers,
    make_fake_memory_store_handler,
)
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .stores.test_selfhosted_resources import agent_spec
from .test_selfhosted_models import FLASH
from .test_selfhosted_models import _entry as entry  # pyright: ignore[reportPrivateUsage]
from .test_selfhosted_models import (
    _setup as selfhosted_setup,  # pyright: ignore[reportPrivateUsage]
)


@pytest.fixture(autouse=True)
def openai_key(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in DEFAULT_KEY_ENV.values():
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(DEFAULT_KEY_ENV["openai"], "test-key")


async def test_convert_keeps_rules_and_archives_the_twin_raw(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The record takes the name and rules; the MA twin is archived, never forgotten."""
    tenant = await make_tenant(db_session)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_rules={"analyst": AgentRule(invoker_role_ids=("111",))}),
    )
    await db_session.commit()
    source = ma_agent(id="agent_ma1", name="analyst", tenant_id=tenant.id, system="Analyse.")
    archived: list[str] = []

    def archive(_req: httpx.Request, match: re.Match[str]) -> httpx.Response:
        archived.append(match.group(1))
        body = source.model_dump(mode="json") | {"archived_at": "2026-11-10T00:00:00Z"}
        return httpx.Response(200, json=body)

    async def forget(*_args: object, **_kwargs: object) -> tuple[str, ...]:
        raise AssertionError("convert must not run lifecycle archive")

    monkeypatch.setattr(agent_lifecycle, "forget_archived_agent", forget)
    router = MARouter()
    router.add_agent_list(source)
    router.add("POST", r"/v1/agents/([^/]+)/archive", archive)
    converted = await convert_agent_to_daimon(
        build_fake_anthropic(router.dispatch),
        db_session_factory,
        tenant_id=tenant.id,
        name="analyst",
        subject=Subject(is_admin=True),
    )

    assert converted.agent.id.startswith("dm_agent_"), "the copy is a Daimon record"
    record = await SelfHostedAgents(db_session_factory).resolve(
        resource_scope(tenant_id=str(tenant.id)), "analyst"
    )
    assert record.spec.model.provider == "openai", "the record runs on the keyed provider"
    assert record.spec.system == "Analyse.", "the definition carries over"
    assert record.spec.metadata.get(MA_METADATA_KEY_CONVERTED_FROM) == "agent_ma1", (
        "the record names its old id, so tokens signed for it keep working"
    )
    assert archived == ["agent_ma1"], f"the MA twin is archived once: {archived}"
    db_session.expire_all()
    policy = await load_access_policy(db_session, tenant_id=tenant.id)
    assert "analyst" in policy.agent_rules, "the name's rule survives the conversion"


async def test_convert_is_admin_only(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A non-admin is refused before any provider call."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    with pytest.raises(UserFacingError, match="admin"):
        await convert_agent_to_daimon(
            build_fake_anthropic(MARouter().dispatch),
            db_session_factory,
            tenant_id=tenant.id,
            name="analyst",
            subject=Subject(is_admin=False),
        )


_READER_STAMPS = {MA_METADATA_KEY_READER_OF: "hash", MA_METADATA_KEY_READER_SOURCE: "analyst"}


@pytest.mark.parametrize("way", ["away", "back"])
async def test_an_agent_stamped_as_a_reader_is_never_converted(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    way: str,
) -> None:
    """Converting away and back would make a new agent whose first version carries the
    stamps, which publish reuses and a skill update exempts (`daimon_made_readers`).

    `back` is a record moved before conversion refused readers.
    """
    tenant = await make_tenant(db_session)
    await db_session.commit()
    scope = resource_scope(tenant_id=str(tenant.id))
    adopted = ma_agent(
        id="agent_ma1", name="analyst-reader", tenant_id=tenant.id, metadata=_READER_STAMPS
    )
    writes: list[str] = []

    def archive(_req: httpx.Request, match: re.Match[str]) -> httpx.Response:
        writes.append(f"archive {match.group(1)}")
        return httpx.Response(200, json=adopted.model_dump(mode="json"))

    async def create(_client: object, payload: dict[str, Any], **_k: object) -> object:
        writes.append(f"create {payload['metadata']}")
        return adopted

    router = MARouter()
    router.add("POST", r"/v1/agents/([^/]+)/archive", archive)
    monkeypatch.setattr(agent_convert, "create_agent", create)
    if way == "away":
        router.add_agent_list(adopted)
        convert = convert_agent_to_daimon(
            build_fake_anthropic(router.dispatch),
            db_session_factory,
            tenant_id=tenant.id,
            name="analyst-reader",
            subject=Subject(is_admin=True),
        )
    else:
        metadata = dict(adopted.metadata) | {MA_METADATA_KEY_CONVERTED_FROM: adopted.id}
        await SelfHostedAgents(db_session_factory).create(
            owned_scope(tenant.id, None),
            agent_spec("analyst-reader").model_copy(update={"metadata": metadata}),
            key="convert:agent_ma1",
        )
        convert = convert_agent_to_anthropic(
            build_fake_anthropic(router.dispatch),
            db_session_factory,
            tenant_id=tenant.id,
            name="analyst-reader",
            subject=Subject(is_admin=True),
            public_url=None,
        )

    with pytest.raises(UserFacingError, match="answers another agent's published reports"):
        await convert
    assert writes == [], f"nothing is created or archived: {writes}"
    record = SelfHostedAgents(db_session_factory).resolve(scope, "analyst-reader")
    if way == "away":
        with pytest.raises(ProviderError):
            await record
    else:
        assert (await record).spec.metadata.get(MA_METADATA_KEY_READER_OF) == "hash", (
            "the record stays where it was"
        )


def _skill_zip(name: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(
            f"{name}/SKILL.md", f"---\nname: {name}\ndescription: Do {name}.\n---\nBody"
        )
    return buffer.getvalue()


_SKILLS = (
    {"type": "custom", "skill_id": "skill_a", "version": "1"},
    {"type": "custom", "skill_id": "skill_b", "version": "2"},
    {"type": "anthropic", "skill_id": "xlsx", "version": "latest"},
)


def _skill_router(tenant_id: uuid.UUID, *, fail_archive: int = 0) -> MARouter:
    source = ma_agent(id="agent_ma1", name="analyst", tenant_id=tenant_id, skills=_SKILLS)
    left = [fail_archive]

    def archive(_req: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        if left[0]:
            left[0] -= 1
            return httpx.Response(400, json={"error": {"type": "invalid_request_error"}})
        body = source.model_dump(mode="json") | {"archived_at": "2026-11-10T00:00:00Z"}
        return httpx.Response(200, json=body)

    router = MARouter()
    router.add_agent_list(source)
    router.add("POST", r"/v1/agents/([^/]+)/archive", archive)
    return router


def _downloads(monkeypatch: pytest.MonkeyPatch, *, refuse: str | None = None) -> None:
    async def download(_client: object, *, skill_id: str, version: str, scope: object) -> bytes:
        if skill_id == refuse:
            raise SkillVersionNotFoundError(skill_id)
        return _skill_zip(f"{skill_id.replace('_', '-')}-v{version}")

    monkeypatch.setattr(selfhosted, "download_skill_version", download)


async def _to_daimon(
    sessions: async_sessionmaker[AsyncSession],
    router: MARouter,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    provider: Provider | None = None,
) -> agent_convert.ConvertedAgent:
    return await convert_agent_to_daimon(
        build_fake_anthropic(router.dispatch),
        sessions,
        tenant_id=tenant_id,
        name="analyst",
        subject=Subject(is_admin=True),
        provider=provider,
        account_id=account_id,
    )


async def _catalog_rows(db: AsyncSession) -> list[tuple[str, str, uuid.UUID]]:
    db.expire_all()
    rows = await db.execute(
        select(
            NeutralSkillVersion.skill_id,
            NeutralSkillVersion.version,
            NeutralSkillVersion.account_id,
        )
    )
    return sorted(tuple(row) for row in rows)


async def test_convert_copies_custom_skills_as_the_person_and_survives_a_rerun(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Custom skills land in the catalog as the person's, pinned once even after a crash."""
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    _downloads(monkeypatch)
    router = _skill_router(tenant.id, fail_archive=1)

    with pytest.raises(anthropic.BadRequestError):
        await _to_daimon(db_session_factory, router, tenant.id, person.id)
    converted = await _to_daimon(db_session_factory, router, tenant.id, person.id)

    assert converted.copied_skills == ("skill-a-v1", "skill-b-v2"), (
        f"both custom skills are copied: {converted.copied_skills}"
    )
    assert converted.dropped_skills == ("xlsx (built in)",), (
        f"the built-in one is named: {converted.dropped_skills}"
    )
    assert await _catalog_rows(db_session) == [
        ("skill_a", "1", person.id),
        ("skill_b", "2", person.id),
    ], "one catalog copy each, owned by the person, after the re-run"
    scope = resource_scope(tenant_id=str(tenant.id))
    record = await SelfHostedAgents(db_session_factory).resolve(scope, "analyst")
    assert record.spec.skills == (
        SkillRef(id="skill_a", version="1", source="custom"),
        SkillRef(id="skill_b", version="2", source="custom"),
    ), f"the record pins each skill once: {record.spec.skills}"
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant.id)
    )
    pin = next(iter(record.spec.skills or ()))
    person_scope = resource_scope(tenant_id=str(tenant.id), account_id=str(person.id))
    stored = await catalog.get_agent_skill(person_scope, record, pin)
    assert stored is not None, "the record's pin is attached, so its turns load the skill"


async def test_convert_lists_a_skill_it_could_not_download(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One refused download is named; the others still copy and the move finishes."""
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    _downloads(monkeypatch, refuse="skill_b")

    converted = await _to_daimon(db_session_factory, _skill_router(tenant.id), tenant.id, person.id)

    assert converted.agent.id.startswith("dm_agent_"), "the move finishes"
    assert converted.copied_skills == ("skill-a-v1",), f"the other copies: {converted}"
    assert converted.dropped_skills == (
        "xlsx (built in)",
        "skill_b (couldn't be downloaded)",
    ), f"the refused one is named in plain words: {converted.dropped_skills}"


async def test_convert_to_a_self_hosted_model_carries_skills_as_to_openai(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`--to selfhosted` lands on the team's default self-hosted model, and custom skills
    are copied and named in the receipt as on a move to OpenAI or Gemini."""
    setup = await selfhosted_setup(db_session)
    row = catalog_row(
        ModelEntry.model_validate(entry(FLASH)),
        tenant_id=setup.tenant_id,
        environment_id=setup.environment_id,
        now=datetime.now(UTC),
    )
    await selfhosted_catalog.replace_models(
        db_session, tenant_id=setup.tenant_id, environment_id=setup.environment_id, rows=[row]
    )
    person = await make_account(db_session, tenant=await get_tenant(db_session, setup.tenant_id))
    await db_session.commit()
    _downloads(monkeypatch)
    router = _skill_router(setup.tenant_id)

    converted = await _to_daimon(
        db_session_factory, router, setup.tenant_id, person.id, provider=LOOP.provider
    )

    assert converted.agent.id.startswith("sh_agent_"), f"a self-hosted record: {converted}"
    record = await SelfHostedAgents(db_session_factory).resolve(
        resource_scope(tenant_id=str(setup.tenant_id)), "analyst"
    )
    assert record.spec.model == ModelRef(provider=LOOP.provider, id=FLASH["id"])
    assert agent_convert.move_receipt(converted) == (
        "No memory to copy.",
        "Skills copied: skill-a-v1, skill-b-v2.",
        "Skills left off: xlsx (built in).",
    ), "the receipt names what came along and what did not"


async def test_convert_without_a_person_only_lists_the_skills(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Run as the operator, no one would own a copy: the skills are listed, not copied."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    _downloads(monkeypatch, refuse="skill_a")

    converted = await _to_daimon(db_session_factory, _skill_router(tenant.id), tenant.id, None)

    assert converted.copied_skills == (), "nothing is copied"
    assert converted.dropped_skills == (
        "skill_a (not copied: no person ran the move)",
        "skill_b (not copied: no person ran the move)",
        "xlsx (built in)",
    ), f"each skill is listed with why: {converted.dropped_skills}"
    assert await _catalog_rows(db_session) == [], "no catalog copy without an owner"
    assert agent_convert.move_receipt(converted)[-1].startswith("Skills left off: skill_a"), (
        "the receipt names them"
    )


async def test_convert_back_adds_the_records_skills_to_claude_as_the_person(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Daimon to Claude: each catalog skill is added to the new agent, owned by the person."""
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    _downloads(monkeypatch, refuse="skill_b")
    await _to_daimon(db_session_factory, _skill_router(tenant.id), tenant.id, person.id)
    created = ma_agent(id="agent_ma2", name="analyst", tenant_id=tenant.id)
    added: list[tuple[str, str, uuid.UUID | None]] = []

    async def no_tagged(*_a: object, **_k: object) -> list[object]:
        return []

    async def create(*_a: object, **_k: object) -> object:
        return created

    async def retrieve(*_a: object, **_k: object) -> object:
        return created

    async def add(
        *_a: object, agent: Any, bundle: Any, added_by_account_id: uuid.UUID | None, **_k: object
    ) -> SkillAddResult:
        added.append((agent.id, bundle.preview.name, added_by_account_id))
        return SkillAddResult(
            name=bundle.preview.name,
            skill_id="skill_new",
            version="1",
            action="created",
            newly_attached=True,
        )

    monkeypatch.setattr(agent_convert, "find_agents_by_daimon_tag", no_tagged)
    monkeypatch.setattr(agent_convert, "create_agent", create)
    monkeypatch.setattr(agent_convert, "retrieve_agent", retrieve)
    monkeypatch.setattr(agent_convert, "add_agent_skill", add)
    converted = await convert_agent_to_anthropic(
        build_fake_anthropic(MARouter().dispatch),
        db_session_factory,
        tenant_id=tenant.id,
        name="analyst",
        subject=Subject(is_admin=True),
        public_url=None,
        account_id=person.id,
    )

    assert added == [("agent_ma2", "skill-a-v1", person.id)], f"added as the person: {added}"
    assert converted.copied_skills == ("skill-a-v1",), f"the receipt names it: {converted}"


async def test_a_rerun_by_another_admin_keeps_the_first_copy(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Copying onto a record that already holds the skills, as someone else, writes nothing."""
    tenant = await make_tenant(db_session)
    first = await make_account(db_session, tenant=tenant)
    second = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    _downloads(monkeypatch)
    router = _skill_router(tenant.id)
    converted = await _to_daimon(db_session_factory, router, tenant.id, first.id)
    source = ma_agent(id="agent_ma1", name="analyst", tenant_id=tenant.id, skills=_SKILLS)

    copied, kept, dropped = await agent_convert._copy_skills_to_record(  # pyright: ignore[reportPrivateUsage]
        build_fake_anthropic(router.dispatch),
        db_session_factory,
        tenant_id=tenant.id,
        name="analyst",
        source=source,
        record_id=converted.agent.id,
        account_id=second.id,
    )

    assert (copied, kept) == ((), ("skill-a-v1", "skill-b-v2")), "nothing is copied twice"
    assert dropped == ("xlsx (built in)",)
    receipt = agent_convert.move_receipt(
        agent_convert.ConvertedAgent(converted.agent, dropped, copied, kept)
    )
    assert receipt == (
        "Skills already copied: skill-a-v1, skill-b-v2.",
        "Skills left off: xlsx (built in).",
    ), receipt
    assert await _catalog_rows(db_session) == [
        ("skill_a", "1", first.id),
        ("skill_b", "2", first.id),
    ], "the first copies stay the only ones"


async def test_pinning_a_skill_again_replaces_its_other_version(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One pin per skill: a newer version replaces the held one instead of adding a second."""
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    _downloads(monkeypatch)
    converted = await _to_daimon(db_session_factory, _skill_router(tenant.id), tenant.id, person.id)
    person_scope = resource_scope(tenant_id=str(tenant.id), account_id=str(person.id))
    newer = SkillRef(id="skill_a", version="3", source="custom")

    await agent_convert._pin_record_skills(  # pyright: ignore[reportPrivateUsage]
        db_session_factory, person_scope, converted.agent.id, (newer,)
    )

    record = await SelfHostedAgents(db_session_factory).resolve(
        resource_scope(tenant_id=str(tenant.id)), "analyst"
    )
    assert record.spec.skills == (SkillRef(id="skill_b", version="2", source="custom"), newer), (
        f"skill_a is pinned once, at the new version: {record.spec.skills}"
    )


async def test_a_rerun_after_the_first_admin_is_deleted_attaches_the_copy_to_the_new_one(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The unchanged pin's copy went with its admin: the rerun copies and attaches it again."""
    from daimon.core.purge import purge_account

    tenant = await make_tenant(db_session)
    first = await make_account(db_session, tenant=tenant)
    second = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    _downloads(monkeypatch)
    router = _skill_router(tenant.id)
    converted = await _to_daimon(db_session_factory, router, tenant.id, first.id)
    await purge_account(sm=db_session_factory, account_id=first.id)
    source = ma_agent(id="agent_ma1", name="analyst", tenant_id=tenant.id, skills=_SKILLS)

    copied, kept, _ = await agent_convert._copy_skills_to_record(  # pyright: ignore[reportPrivateUsage]
        build_fake_anthropic(router.dispatch),
        db_session_factory,
        tenant_id=tenant.id,
        name="analyst",
        source=source,
        record_id=converted.agent.id,
        account_id=second.id,
    )

    assert (copied, kept) == (("skill-a-v1", "skill-b-v2"), ()), "both are copied anew"
    assert await _catalog_rows(db_session) == [
        ("skill_a", "1", second.id),
        ("skill_b", "2", second.id),
    ], "the copies belong to the admin who converted"
    scope = resource_scope(tenant_id=str(tenant.id))
    record = await SelfHostedAgents(db_session_factory).resolve(scope, "analyst")
    assert record.spec.skills == (
        SkillRef(id="skill_a", version="1", source="custom"),
        SkillRef(id="skill_b", version="2", source="custom"),
    ), f"the pins are unchanged: {record.spec.skills}"
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant.id)
    )
    person_scope = resource_scope(tenant_id=str(tenant.id), account_id=str(second.id))
    for pin in record.spec.skills or ():
        assert await catalog.get_agent_skill(person_scope, record, pin) is not None, (
            f"{pin.id} loads again through the new admin"
        )


async def test_a_converted_record_loads_its_skills_after_the_original_is_gone(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Measure and copy for another provider read the record's catalog copy, not the MA one."""
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    _downloads(monkeypatch)
    await _to_daimon(db_session_factory, _skill_router(tenant.id), tenant.id, person.id)

    async def deleted(*_a: object, skill_id: str, **_k: object) -> bytes:
        raise SkillVersionNotFoundError(skill_id)

    uploaded: list[tuple[str, ...]] = []

    class Skills:
        async def create(self, _scope: object, upload: Any, **_k: object) -> SimpleNamespace:
            uploaded.append(tuple(item.path for item in upload.files))
            return SimpleNamespace(id="copy-a", latest_version=SimpleNamespace(version="1"))

    monkeypatch.setattr(session_skills, "download_skill_version", deleted)
    record = await SelfHostedAgents(db_session_factory).resolve(
        resource_scope(tenant_id=str(tenant.id)), "analyst"
    )
    person_scope = resource_scope(tenant_id=str(tenant.id), account_id=str(person.id))
    anthropic_client = build_fake_anthropic(MARouter().dispatch)
    sizes = await session_skills.measure_skills(
        db_session_factory,
        anthropic_client,
        scope=person_scope,
        tenant_id=tenant.id,
        pins=(("skill_a", "1"),),
        record=record,
    )
    assert ("skill_a", "1") in sizes, "the size is measured from the catalog copy"
    copies, losses = await session_skills.copy_skills(
        db_session_factory,
        anthropic_client,
        cast(Any, Skills()),
        scope=person_scope,
        tenant_id=tenant.id,
        profile=PERSISTENT_WORKSPACE,
        account_scope_id="project",
        pins=(SkillRef(id="skill_a", version="1"),),
        record=record,
    )
    assert (copies, losses) == ((SkillRef(id="copy-a", version="1"),), ()), (
        "the copy uploads without the Managed Agents original"
    )
    assert uploaded == [("SKILL.md",)], f"the catalog bundle's files upload: {uploaded}"


async def test_a_turn_reads_a_converted_records_skills_from_its_catalog_copy(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`turn_session_skills` hands the captured record on, so a gone original still uploads."""
    from daimon.core.turn import runtime_manifest

    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    _downloads(monkeypatch)
    await _to_daimon(db_session_factory, _skill_router(tenant.id), tenant.id, person.id)

    async def deleted(*_a: object, skill_id: str, **_k: object) -> bytes:
        raise SkillVersionNotFoundError(skill_id)

    uploaded: list[tuple[str, ...]] = []

    class Skills:
        async def create(self, _scope: object, upload: Any, **_k: object) -> SimpleNamespace:
            uploaded.append(tuple(item.path for item in upload.files))
            return SimpleNamespace(id="copy-a", latest_version=SimpleNamespace(version="1"))

    record = await SelfHostedAgents(db_session_factory).resolve(
        resource_scope(tenant_id=str(tenant.id)), "analyst"
    )
    pins = (SkillRef(id="skill_a", version="1"),)
    monkeypatch.setattr(session_skills, "download_skill_version", deleted)
    monkeypatch.setattr(
        runtime_manifest,
        "represented_source",
        lambda *_a: SimpleNamespace(session_skills=pins, skill_names={}),
    )
    request = SimpleNamespace(
        admission=SimpleNamespace(backend_revision_origin="agent"),
        source=SimpleNamespace(source=record),
        target_spec=None,
        tenant_id=tenant.id,
        deps=SimpleNamespace(
            sessionmaker=db_session_factory, anthropic=build_fake_anthropic(MARouter().dispatch)
        ),
    )

    copies = await session_skills.turn_session_skills(
        cast(Any, request),
        lambda: cast(Any, Skills()),
        profile=PERSISTENT_WORKSPACE,
        scope=resource_scope(tenant_id=str(tenant.id), account_id=str(person.id)),
        account_scope_id="project",
    )

    assert copies == (SkillRef(id="copy-a", version="1"),), f"the copy still uploads: {copies}"
    assert uploaded == [("SKILL.md",)], f"from the catalog bundle: {uploaded}"


async def test_convert_carries_every_memory_both_ways_and_names_it(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One memory per agent: a convert copies the shared, personal and channel memory to the
    new record's side, retires the old stores and tells the person what came along."""
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    state = FakeMemoryStoreState()
    router = _skill_router(tenant.id)
    client = build_fake_anthropic(
        combine_handlers(make_fake_memory_store_handler(state), router.dispatch)
    )
    old = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_ma1")
    seeded: dict[str, str] = {}
    for scope, content in (
        (SHARED_SCOPE, "team"),
        (personal_scope(person.id), "mine"),
        (channel_scope("discord", "c1"), "room\x00"),
    ):
        store = await client.beta.memory_stores.create(name=scope)
        await client.beta.memory_stores.memories.create(store.id, path="/m.md", content=content)
        seeded[scope] = store.id
    keys = {"tenant_id": tenant.id, "agent_id": old}
    await bindings.insert_memory_store(db_session, memory_store_id=seeded[SHARED_SCOPE], **keys)
    await bindings.insert_personal_memory_store(
        db_session,
        account_id=person.id,
        memory_store_id=seeded[personal_scope(person.id)],
        **keys,
    )
    await bindings.insert_channel_memory_store(
        db_session,
        platform="discord",
        channel_id="c1",
        memory_store_id=seeded[channel_scope("discord", "c1")],
        **keys,
    )
    await db_session.commit()
    _downloads(monkeypatch)
    moved = await convert_agent_to_daimon(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        name="analyst",
        subject=Subject(is_admin=True),
        account_id=person.id,
    )

    assert agent_convert.move_receipt(moved)[0] == (
        "Memory copied: shared memory (1 file), personal memory of 1 person (1 file),"
        " memory of 1 channel (1 file)."
    ), moved
    new = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=moved.agent.id)
    for scope, content in (
        (SHARED_SCOPE, "team"),
        (personal_scope(person.id), "mine"),
        (channel_scope("discord", "c1"), "room\ufffd"),
    ):
        store = await selfhosted_store(
            db_session_factory, tenant_id=tenant.id, agent_id=new, scope=scope
        )
        assert store is not None, f"copied into Daimon's store: {scope}"
        [record] = await store.records()
        assert await store.read(record) == content, scope
    assert state.stores[seeded[SHARED_SCOPE]]["archived_at"], "the shared store is archived"
    assert seeded[personal_scope(person.id)] not in state.stores, "a person's is deleted"
    async with db_session_factory() as session:
        assert (
            await bindings.get_memory_store_id(session, tenant_id=tenant.id, agent_id=new) is None
        )

    created = ma_agent(id="agent_ma2", name="analyst", tenant_id=tenant.id)

    async def none(*_a: object, **_k: object) -> list[object]:
        return []

    async def agent(*_a: object, **_k: object) -> object:
        return created

    monkeypatch.setattr(agent_convert, "find_agents_by_daimon_tag", none)
    monkeypatch.setattr(agent_convert, "create_agent", agent)
    monkeypatch.setattr(agent_convert, "retrieve_agent", agent)
    back = await convert_agent_to_anthropic(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        name="analyst",
        subject=Subject(is_admin=True),
        public_url=None,
    )

    assert agent_convert.move_receipt(back)[0] == agent_convert.move_receipt(moved)[0]
    claude = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_ma2")
    async with db_session_factory() as session:
        shared = await bindings.get_memory_store_id(session, tenant_id=tenant.id, agent_id=claude)
    assert shared is not None and [m["content"] for m in state.memories[shared]] == ["team"]
    assert (
        await selfhosted_store(
            db_session_factory, tenant_id=tenant.id, agent_id=claude, scope=SHARED_SCOPE
        )
        is None
    ), "Daimon's copy is retired"
