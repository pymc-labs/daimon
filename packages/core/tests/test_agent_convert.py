"""Converting a Managed Agents agent to a Daimon record: copy, then delete the MA twin."""

import io
import re
import uuid
import zipfile
from collections.abc import Mapping
from datetime import UTC, datetime
from types import MappingProxyType, SimpleNamespace
from typing import Any, cast

import anthropic
import httpx
import pytest
from daimon.core import agent_convert, agent_lifecycle, memory_carry, memory_store
from daimon.core._models import NeutralSkillVersion, WriteProof
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.agent_convert import convert_agent_to_anthropic, convert_agent_to_daimon
from daimon.core.agent_ownership import agent_owner, record_agent_creator
from daimon.core.authz import Subject
from daimon.core.config import Settings
from daimon.core.defaults.ma_index import SkillVersionNotFoundError
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_CONVERTED_FROM,
    MA_METADATA_KEY_READER_OF,
    MA_METADATA_KEY_READER_SOURCE,
    tenant_scoped_display_title,
)
from daimon.core.defaults.owned import create_owned_record, owned_scope
from daimon.core.errors import UserFacingError
from daimon.core.features.deployment import env_features
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.memory_store import AnthropicMemoryStore, keeps_daimon_memory, selfhosted_store
from daimon.core.memory_view import (
    ChannelAgent,
    get_own_personal_memory_store,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import archive_memory_store
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.selfhosted_models import catalog_row
from daimon.core.skills import selfhosted
from daimon.core.skills.add import SkillAddResult
from daimon.core.skills.ingest import SkillIngestError, bundle_from_upload
from daimon.core.stores import agent_backends, selfhosted_catalog, selfhosted_memory
from daimon.core.stores import agent_memory_stores as bindings
from daimon.core.stores.access_policy import load_access_policy, set_access_policy
from daimon.core.stores.domain import HostRule
from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog, library_owner
from daimon.core.stores.selfhosted_memory import SHARED_SCOPE, channel_scope, personal_scope
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn import session_skills
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.settings_mock import bare_settings
from mux.contracts.ids import ModelRef, Provider, SkillRef
from mux.contracts.resources import AgentSpec as RecordAgentSpec
from mux.drivers.selfhosted.wire import ModelEntry
from mux.errors import ProviderError
from mux.profiles import PERSISTENT_WORKSPACE
from mux.profiles.selfhosted import LOOP
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    MARouter,
    build_fake_anthropic,
    build_no_retry_anthropic,
    combine_handlers,
    json_body,
    list_response,
    make_fake_memory_store_handler,
    skill_response,
)
from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .factories.write_proofs import proof_values
from .stores.test_selfhosted_resources import agent_spec
from .test_selfhosted_models import FLASH, selfhosted_setup
from .test_selfhosted_models import _entry as entry  # pyright: ignore[reportPrivateUsage]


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

    async def archive_with_cleanup(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("convert must not run lifecycle archive")

    monkeypatch.setattr(agent_lifecycle, "archive_agent_and_cleanup", archive_with_cleanup)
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
    assert (record.spec.metadata or {}).get(MA_METADATA_KEY_CONVERTED_FROM) == "agent_ma1", (
        "the record names its old id, so tokens signed for it keep working"
    )
    assert archived == ["agent_ma1"], f"the MA twin is archived once: {archived}"
    db_session.expire_all()
    policy = await load_access_policy(db_session, tenant_id=tenant.id)
    assert "analyst" in policy.agent_rules, "the name's rule survives the conversion"


@pytest.mark.parametrize("to_daimon", [True, False], ids=["to-daimon", "to-claude"])
async def test_lost_source_archive_reply_keeps_the_replacement(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    to_daimon: bool,
) -> None:
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    name = "analyst"
    scope = resource_scope(tenant_id=str(tenant.id))
    records = SelfHostedAgents(sessions)
    remote = [ma_agent(id="agent_source", name=name, tenant_id=tenant.id)]
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response([agent.model_dump(mode="json") for agent in remote]),
    )

    def remote_archive(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        assert to_daimon and [agent.id for agent in remote] == [match.group(1)]
        remote.clear()
        raise httpx.ReadError("archive reply lost", request=request)

    def remote_create(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        assert not to_daimon and not remote
        replacement = ma_agent(
            id="agent_replacement",
            name=name,
            tenant_id=tenant.id,
            metadata=json_body(request)["metadata"],
        )
        remote.append(replacement)
        return httpx.Response(200, json=replacement.model_dump(mode="json"))

    router.add("POST", r"/v1/agents/([^/]+)/archive", remote_archive)
    router.add("POST", r"/v1/agents", remote_create)
    if to_daimon:
        source_id = remote[0].id
    else:
        remote.clear()
        writer = owned_scope(tenant.id, None)
        source = await create_owned_record(
            sessions,
            RecordAgentSpec(name=name, model=ModelRef(provider="openai", id="gpt-6-astra")),
            scope=writer,
            tenant_id=tenant.id,
        )
        source_id = source.id
        local_archive = SelfHostedAgents.archive

        async def lose_local_reply(self: SelfHostedAgents, *args: Any, **kwargs: Any) -> None:
            await local_archive(self, *args, **kwargs)
            raise RuntimeError("archive reply lost")

        monkeypatch.setattr(SelfHostedAgents, "archive", lose_local_reply)
    old_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=source_id)
    assert await record_agent_creator(
        sessions, tenant_id=tenant.id, agent_id=old_id, account_id=person.id
    )
    async with build_no_retry_anthropic(router) as client:

        async def convert() -> None:
            if to_daimon:
                await convert_agent_to_daimon(
                    client,
                    sessions,
                    tenant_id=tenant.id,
                    name=name,
                    subject=Subject(is_admin=True),
                )
            else:
                await convert_agent_to_anthropic(
                    client,
                    sessions,
                    tenant_id=tenant.id,
                    name=name,
                    subject=Subject(is_admin=True),
                    public_url=None,
                )

        expected_error = anthropic.APIConnectionError if to_daimon else RuntimeError
        with pytest.raises(expected_error):
            await convert()

        with pytest.raises(
            UserFacingError, match="already runs on Daimon|No (Daimon )?agent named"
        ):
            await convert()

    if to_daimon:
        record = await records.resolve(scope, name)
        assert not remote
        metadata = record.spec.metadata or {}
        new_id = record.ref.id
    else:
        [agent] = remote
        metadata = agent.metadata
        new_id = agent.id
        with pytest.raises(ProviderError) as missing:
            await records.resolve(scope, name)
        assert missing.value.category == "not_found"
    assert metadata.get(MA_METADATA_KEY_CONVERTED_FROM) == source_id
    assert await agent_owner(sessions, tenant_id=tenant.id, agent_id=old_id) is None
    assert (
        await agent_owner(
            sessions,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=new_id),
        )
        == person.id
    )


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
        assert ((await record).spec.metadata or {}).get(MA_METADATA_KEY_READER_OF) == "hash", (
            "the record stays where it was"
        )


async def test_an_agent_held_to_hosts_is_not_converted(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The new record could not keep the rule, so the agent stays as it is."""
    tenant = await make_tenant(db_session)
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_ma1"),
        local=1,
        backend="selfhosted",
        digest="d",
        previous_local=None,
        agent_name="analyst",
        preview_digest="p",
        model="gateway/a",
        hosts=HostRule(no_retention=True),
    )
    await db_session.commit()
    router = MARouter()  # No archive route: archiving the source would fail loudly.
    router.add_agent_list(ma_agent(id="agent_ma1", name="analyst", tenant_id=tenant.id))
    with pytest.raises(UserFacingError, match="only runs on the hosts chosen for it"):
        await _to_daimon(db_session_factory, router, tenant.id, None)
    with pytest.raises(ProviderError):
        await SelfHostedAgents(db_session_factory).resolve(owned_scope(tenant.id, None), "analyst")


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


def _downloads(
    monkeypatch: pytest.MonkeyPatch,
    *,
    refuse: str | None = None,
    names: Mapping[str, str] = MappingProxyType({}),
) -> None:
    async def download(_client: object, *, skill_id: str, version: str, scope: object) -> bytes:
        if skill_id == refuse:
            raise SkillVersionNotFoundError(skill_id)
        return _skill_zip(names.get(skill_id, f"{skill_id.replace('_', '-')}-v{version}"))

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
    assert converted.dropped_skills == (), f"nothing is left off: {converted.dropped_skills}"
    assert await _catalog_rows(db_session) == [
        ("skill_a", "1", person.id),
        ("skill_b", "2", person.id),
    ], "one catalog copy each, owned by the person, after the re-run"
    scope = resource_scope(tenant_id=str(tenant.id))
    record = await SelfHostedAgents(db_session_factory).resolve(scope, "analyst")
    assert record.spec.skills == (
        SkillRef(id="skill_a", version="1", source="custom"),
        SkillRef(id="skill_b", version="2", source="custom"),
        SkillRef(id="xlsx", version="latest", source="anthropic"),
    ), f"the record pins each skill once, and keeps the office one: {record.spec.skills}"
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
    assert converted.dropped_skills == ("skill_b (couldn't be downloaded)",), (
        f"the refused one is named in plain words: {converted.dropped_skills}"
    )


async def test_convert_keeps_a_stored_skills_name_and_says_what_it_left_off(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Daimon's own `marimo_notebooks` has a name a new upload may not take; a copy keeps it."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    _downloads(monkeypatch, names={"skill_a": "marimo_notebooks", "skill_b": "-up"})
    router = _skill_router(tenant.id)
    title = tenant_scoped_display_title(tenant_id=tenant.id, name="old-one")
    listed = list_response([skill_response("skill_b", title)])
    router.add("GET", r"/v1/skills", lambda _req, _match: listed)

    converted = await _to_daimon(db_session_factory, router, tenant.id, None)

    assert converted.copied_skills == ("marimo_notebooks",), converted.dropped_skills
    [left_off] = converted.dropped_skills
    assert left_off == "old-one (SKILL.md name '-up' can't name a folder)"
    with pytest.raises(SkillIngestError):
        bundle_from_upload(_skill_zip("marimo_notebooks"), filename="new.zip")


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
    await selfhosted_catalog.replace_models(db_session, setup, [row])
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
    ), "the receipt names what came along"


async def test_convert_without_a_person_copies_the_skills_to_the_team_library(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Run as the operator, no one would own a copy: the team library holds it instead."""
    tenant = await make_tenant(db_session)
    reader = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    _downloads(monkeypatch, refuse="skill_a")

    converted = await _to_daimon(db_session_factory, _skill_router(tenant.id), tenant.id, None)

    assert converted.copied_skills == ("skill-b-v2",), f"the readable one is copied: {converted}"
    assert converted.dropped_skills == ("skill_a (couldn't be downloaded)",), (
        f"the other is listed with why: {converted.dropped_skills}"
    )
    assert await _catalog_rows(db_session) == [("skill_b", "2", library_owner(tenant.id))], (
        "the copy is the team library's"
    )
    record = await SelfHostedAgents(db_session_factory).resolve(
        resource_scope(tenant_id=str(tenant.id)), "analyst"
    )
    pin = SkillRef(id="skill_b", version="2", source="custom")
    assert record.spec.skills == (pin, SkillRef(id="xlsx", version="latest", source="anthropic")), (
        record.spec.skills
    )
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant.id)
    )
    reader_scope = resource_scope(tenant_id=str(tenant.id), account_id=str(reader.id))
    assert await catalog.get_agent_skill(reader_scope, record, pin) is not None, (
        "the pin is attached, so the record's turns load the skill"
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
    payloads: list[Any] = []

    async def no_tagged(*_a: object, **_k: object) -> list[object]:
        return []

    async def create(_client: object, payload: Any, **_k: object) -> object:
        payloads.append(payload)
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
    assert payloads[0]["skills"] == [
        {"type": "anthropic", "skill_id": "xlsx", "version": "latest"}
    ], "Anthropic's office skill goes back as it is"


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
    assert dropped == ()
    receipt = agent_convert.move_receipt(
        agent_convert.ConvertedAgent(converted.agent, dropped, copied, kept)
    )
    assert receipt == ("Skills already copied: skill-a-v1, skill-b-v2.",), receipt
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
    assert record.spec.skills == (
        SkillRef(id="skill_b", version="2", source="custom"),
        SkillRef(id="xlsx", version="latest", source="anthropic"),
        newer,
    ), f"skill_a is pinned once, at the new version: {record.spec.skills}"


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
    await purge_account(doors=(), confirmation=None, sm=db_session_factory, account_id=first.id)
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
        SkillRef(id="xlsx", version="latest", source="anthropic"),
    ), f"the pins are unchanged: {record.spec.skills}"
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant.id)
    )
    person_scope = resource_scope(tenant_id=str(tenant.id), account_id=str(second.id))
    for pin in (record.spec.skills or ())[:2]:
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

    def represented(*_a: object) -> SimpleNamespace:
        return SimpleNamespace(session_skills=pins, skill_names={})

    monkeypatch.setattr(runtime_manifest, "represented_source", represented)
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


_SEEDED = {
    SHARED_SCOPE: "team",
    channel_scope("discord", "c1"): "room\x00",
}


async def _memory_on_anthropic(
    db: AsyncSession,
    router: MARouter,
    tenant_id: uuid.UUID,
    person: uuid.UUID,
    agent: str = "agent_ma1",
) -> tuple[anthropic.AsyncAnthropic, FakeMemoryStoreState, dict[str, str]]:
    """`agent` with a shared, a personal and a channel store on Anthropic."""
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(
        combine_handlers(make_fake_memory_store_handler(state), router.dispatch)
    )
    seeded: dict[str, str] = {}
    for scope, content in (*_SEEDED.items(), (personal_scope(person), "mine")):
        store = await client.beta.memory_stores.create(name=scope)
        await client.beta.memory_stores.memories.create(store.id, path="/m.md", content=content)
        seeded[scope] = store.id
    keys = {
        "tenant_id": tenant_id,
        "agent_id": derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent),
    }
    await bindings.insert_memory_store(db, memory_store_id=seeded[SHARED_SCOPE], **keys)
    await bindings.insert_personal_memory_store(
        db, account_id=person, memory_store_id=seeded[personal_scope(person)], **keys
    )
    await bindings.insert_channel_memory_store(
        db,
        platform="discord",
        channel_id="c1",
        memory_store_id=seeded[channel_scope("discord", "c1")],
        **keys,
    )
    await db.commit()
    return client, state, seeded


async def _selfhosted_tenant(db: AsyncSession) -> tuple[uuid.UUID, uuid.UUID]:
    """A tenant whose default self-hosted model is set up, and a person in it."""
    setup = await selfhosted_setup(db)
    row = catalog_row(
        ModelEntry.model_validate(entry(FLASH)),
        tenant_id=setup.tenant_id,
        environment_id=setup.environment_id,
        now=datetime.now(UTC),
    )
    await selfhosted_catalog.replace_models(db, setup, [row])
    person = await make_account(db, tenant=await get_tenant(db, setup.tenant_id))
    await db.commit()
    return setup.tenant_id, person.id


async def _to(
    client: anthropic.AsyncAnthropic,
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    person: uuid.UUID,
    provider: Provider,
    settings: Settings | None = None,
) -> agent_convert.ConvertedAgent:
    return await convert_agent_to_daimon(
        client,
        sessions,
        tenant_id=tenant_id,
        name="analyst",
        subject=Subject(is_admin=True),
        provider=provider,
        account_id=person,
        settings=settings,
    )


async def test_convert_to_and_from_self_hosted_carries_every_memory_and_names_it(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One memory per agent: a move to self-hosted copies the shared, personal and channel
    memory into Daimon's database, retires the Anthropic stores and names what came along;
    a move back copies it to Anthropic again."""
    tenant_id, person = await _selfhosted_tenant(db_session)
    client, state, seeded = await _memory_on_anthropic(
        db_session, _skill_router(tenant_id), tenant_id, person
    )
    _downloads(monkeypatch)
    moved = await _to(client, db_session_factory, tenant_id, person, LOOP.provider)

    assert agent_convert.move_receipt(moved)[0] == (
        "Memory copied: shared memory (1 file), personal memory of 1 person (1 file),"
        " memory of 1 channel (1 file)."
    ), moved
    new = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=moved.agent.id)
    for scope, content in (
        (SHARED_SCOPE, "team"),
        (personal_scope(person), "mine"),
        (channel_scope("discord", "c1"), "room\ufffd"),
    ):
        store = await selfhosted_store(
            db_session_factory, tenant_id=tenant_id, agent_id=new, scope=scope
        )
        assert store is not None, f"copied into Daimon's store: {scope}"
        [record] = await store.records()
        assert await store.read(record) == content, scope
    assert state.stores[seeded[SHARED_SCOPE]]["archived_at"], "the shared store is archived"
    assert seeded[personal_scope(person)] not in state.stores, "a person's is deleted"
    async with db_session_factory() as session:
        assert (
            await bindings.get_memory_store_id(session, tenant_id=tenant_id, agent_id=new) is None
        )

    created = ma_agent(id="agent_ma2", name="analyst", tenant_id=tenant_id)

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
        tenant_id=tenant_id,
        name="analyst",
        subject=Subject(is_admin=True),
        public_url=None,
    )

    assert agent_convert.move_receipt(back)[0] == agent_convert.move_receipt(moved)[0]
    claude = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="agent_ma2")
    async with db_session_factory() as session:
        shared = await bindings.get_memory_store_id(session, tenant_id=tenant_id, agent_id=claude)
    assert shared is not None and [m["content"] for m in state.memories[shared]] == ["team"]
    assert (
        await selfhosted_store(
            db_session_factory, tenant_id=tenant_id, agent_id=claude, scope=SHARED_SCOPE
        )
        is None
    ), "Daimon's copy is retired"


@pytest.mark.parametrize("kind", ["shared", "personal", "channel"])
@pytest.mark.parametrize("source", ["environment", "settings"])
async def test_convert_to_self_hosted_locked_memory_keeps_source_and_makes_no_target(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    kind: str,
    source: str,
) -> None:
    tenant_id, person = await _selfhosted_tenant(db_session)
    client, state, seeded = await _memory_on_anthropic(
        db_session, _skill_router(tenant_id), tenant_id, person
    )
    settings = bare_settings() if source == "settings" else None
    if settings is not None:
        settings.features[f"memory_{kind}"] = "off:locked"
    else:
        monkeypatch.setenv(f"DAIMON_FEATURES__MEMORY_{kind.upper()}", "off:locked")
    env_features.cache_clear()
    request.addfinalizer(env_features.cache_clear)
    _downloads(monkeypatch)
    moved = await _to(client, db_session_factory, tenant_id, person, LOOP.provider,
                      settings=settings)  # fmt: skip
    assert moved.memory is not None and moved.memory.creation_blocked
    assert "old memory was left in place" in agent_convert.move_receipt(moved)[0]
    scope = {
        "shared": SHARED_SCOPE,
        "personal": personal_scope(person),
        "channel": channel_scope("discord", "c1"),
    }[kind]
    new = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=moved.agent.id)
    assert (
        await selfhosted_store(db_session_factory, tenant_id=tenant_id, agent_id=new, scope=scope)
        is None
    )
    assert seeded[scope] in state.stores and not state.stores[seeded[scope]]["archived_at"]
    async with db_session_factory() as session:
        if kind == "shared":
            found = await bindings.get_memory_store_id(session, tenant_id=tenant_id, agent_id=new)
        elif kind == "personal":
            found = await bindings.get_personal_memory_store_id(
                session, tenant_id=tenant_id, agent_id=new, account_id=person
            )
        else:
            found = await bindings.get_channel_memory_store_id(
                session, tenant_id=tenant_id, agent_id=new, platform="discord", channel_id="c1"
            )
    assert found == seeded[scope]


@pytest.mark.parametrize("source", ["environment", "settings"])
async def test_convert_to_provider_locked_memory_keeps_self_hosted_source(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    source: str,
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    claude = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_ma2")
    old = await selfhosted_store(
        db_session_factory, tenant_id=tenant.id, agent_id=claude, scope=SHARED_SCOPE, create=True
    )
    assert old is not None
    await old.create("/a.md", "one")
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))
    settings = bare_settings() if source == "settings" else None
    if settings is not None:
        settings.features["memory_shared"] = "off:locked"
    else:
        monkeypatch.setenv("DAIMON_FEATURES__MEMORY_SHARED", "off:locked")
    env_features.cache_clear()
    request.addfinalizer(env_features.cache_clear)
    carried = await memory_carry.carry_memory(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        old_ma_agent_id="sh_agent_1",
        ma_agent_id="agent_ma2",
        agent_name="analyst",
        settings=settings,
    )
    assert carried is not None and carried.creation_blocked
    assert memory_carry.memory_receipt(carried) == (
        "Memory is off here, so the old memory was left in place."
    )
    assert state.stores == {}, "no provider store created"
    assert await old.records(), "the source remains live"
    async with db_session_factory() as session:
        assert (
            await selfhosted_memory.get_store_id(
                session, tenant_id=tenant.id, agent_id=claude, scope=SHARED_SCOPE
            )
            is not None
        )


async def test_convert_between_claude_and_openai_leaves_every_memory_on_anthropic(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An OpenAI agent keeps its memory on Anthropic: the move copies and retires nothing,
    and the new record reads every store it had."""
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    client, state, seeded = await _memory_on_anthropic(
        db_session, _skill_router(tenant.id), tenant.id, person.id
    )
    _downloads(monkeypatch)
    moved = await _to(client, db_session_factory, tenant.id, person.id, "openai")

    assert moved.agent.id.startswith("dm_agent_") and moved.memory is None, moved
    assert not any("emory" in line for line in agent_convert.move_receipt(moved))
    assert all(not store.get("archived_at") for store in state.stores.values()), "none retired"
    agent = ChannelAgent(
        "analyst",
        tenant.id,
        derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=moved.agent.id),
        person.id,
        daimon_memory=keeps_daimon_memory(moved.agent.id),
    )
    async with db_session_factory() as session:
        shared_id = await bindings.get_memory_store_id(
            session, tenant_id=tenant.id, agent_id=agent.agent_id
        )
    assert shared_id is not None
    for store in (
        AnthropicMemoryStore(client, shared_id),
        await get_own_personal_memory_store(db_session_factory, client, agent),
    ):
        assert store is not None and store.id in seeded.values(), "the same Anthropic store"
        [record] = await store.records()
        assert await store.read(record) in ("team", "mine")


@pytest.mark.parametrize("failed_kind", ["shared", "personal", "channel"])
@pytest.mark.parametrize("locked_retry", [False, True], ids=["retry-finishes", "retry-locked"])
async def test_a_carry_that_fails_part_way_loses_nothing_and_a_rerun_finishes_it(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    failed_kind: str,
    locked_retry: bool,
) -> None:
    """A failed retire leaves a source bound; a locked retry leaves its existing copy alone."""
    tenant = await make_tenant(db_session)
    person = (await make_account(db_session, tenant=tenant)).id
    await db_session.commit()
    client, state, seeded = await _memory_on_anthropic(
        db_session, _skill_router(tenant.id), tenant.id, person, agent="sh_agent_1"
    )
    failed_scope = {
        "shared": SHARED_SCOPE,
        "personal": personal_scope(person),
        "channel": channel_scope("discord", "c1"),
    }[failed_kind]
    failed_id = seeded[failed_scope]
    failed: list[str] = []
    settings: Settings | None = None

    async def fail_once_archive(*args: Any, **kwargs: Any) -> None:
        if args[1] == failed_id and not failed:
            failed.append(args[1])
            raise RuntimeError("cut")
        await archive_memory_store(*args, **kwargs)

    real_delete = memory_carry.delete_memory_store

    async def fail_once_delete(*args: Any, **kwargs: Any) -> None:
        if args[1] == failed_id and not failed:
            failed.append(args[1])
            raise RuntimeError("cut")
        await real_delete(*args, **kwargs)

    async def carry() -> memory_carry.CarriedMemory | None:
        return await memory_carry.carry_memory(
            client,
            db_session_factory,
            tenant_id=tenant.id,
            old_ma_agent_id="agent_ma1",
            ma_agent_id="sh_agent_1",
            agent_name="analyst",
            settings=settings,
        )

    monkeypatch.setattr(memory_carry, "archive_memory_store", fail_once_archive)
    monkeypatch.setattr(memory_carry, "delete_memory_store", fail_once_delete)
    with pytest.raises(RuntimeError, match="cut"):
        await carry()
    assert failed == [failed_id]
    assert not state.stores[failed_id].get("archived_at"), "the store whose retire failed stays"
    source_before = {m["path"]: m["content"] for m in state.memories[failed_id]}
    new = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="sh_agent_1")
    destination = await selfhosted_store(
        db_session_factory, tenant_id=tenant.id, agent_id=new, scope=failed_scope
    )
    assert destination is not None, "the failed attempt already made the destination"
    destination_before = await _contents(destination)
    async with db_session_factory() as session:
        if failed_kind == "shared":
            bound = await bindings.get_memory_store_id(session, tenant_id=tenant.id, agent_id=new)
        elif failed_kind == "personal":
            bound = await bindings.get_personal_memory_store_id(
                session, tenant_id=tenant.id, agent_id=new, account_id=person
            )
        else:
            bound = await bindings.get_channel_memory_store_id(
                session, tenant_id=tenant.id, agent_id=new, platform="discord", channel_id="c1"
            )
    assert bound == failed_id, "the source record stays bound so a rerun finds it"

    if locked_retry:
        settings = bare_settings()
        settings.features.update(
            {f"memory_{kind}": "off:locked" for kind in ("shared", "personal", "channel")}
        )
        carried = await carry()
        assert carried is not None
        assert memory_carry.memory_receipt(carried) == (
            "Memory is off here, so the old memory was left in place."
        )
        assert await _contents(destination) == destination_before, "the old copy is unchanged"
        assert not state.stores[failed_id].get("archived_at"), "the source stays live"
        assert {m["path"]: m["content"] for m in state.memories[failed_id]} == source_before, (
            "the source content is unchanged"
        )
        async with db_session_factory() as session:
            if failed_kind == "shared":
                still_bound = await bindings.get_memory_store_id(
                    session, tenant_id=tenant.id, agent_id=new
                )
            elif failed_kind == "personal":
                still_bound = await bindings.get_personal_memory_store_id(
                    session, tenant_id=tenant.id, agent_id=new, account_id=person
                )
            else:
                still_bound = await bindings.get_channel_memory_store_id(
                    session,
                    tenant_id=tenant.id,
                    agent_id=new,
                    platform="discord",
                    channel_id="c1",
                )
        assert still_bound == failed_id, "the source record stays reachable"
        return

    await carry()

    for scope, content in (
        (SHARED_SCOPE, "team"),
        (channel_scope("discord", "c1"), "room\ufffd"),
        (personal_scope(person), "mine"),
    ):
        store = await selfhosted_store(
            db_session_factory, tenant_id=tenant.id, agent_id=new, scope=scope
        )
        assert store is not None, scope
        [record] = await store.records()
        assert await store.read(record) == content, f"copied once: {scope}"
    assert all(state.stores[seeded[s]]["archived_at"] for s in _SEEDED), "the rerun retires"
    async with db_session_factory() as session:
        assert not await bindings.list_channel_memory_stores_for_agent(
            session, tenant_id=tenant.id, agent_id=new
        ), "no store is left bound"


async def _contents(store: Any) -> dict[str, str | None]:
    return {record.path: await store.read(record) for record in await store.records()}


async def test_a_rerun_after_the_new_record_wrote_memory_finishes_and_keeps_both_versions(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """To self-hosted: a run fails part-way, the new record then writes to a store not yet
    copied and edits one already copied. The rerun finishes; every version is kept once."""
    tenant = await make_tenant(db_session)
    person = (await make_account(db_session, tenant=tenant)).id
    await db_session.commit()
    client, state, seeded = await _memory_on_anthropic(
        db_session, _skill_router(tenant.id), tenant.id, person, agent="sh_agent_1"
    )
    failed: list[str] = []

    async def fail_once(*args: Any, **kwargs: Any) -> None:
        if not failed:
            failed.append(args[1])
            raise RuntimeError("cut")
        await archive_memory_store(*args, **kwargs)

    async def carry() -> memory_carry.CarriedMemory | None:
        return await memory_carry.carry_memory(
            client,
            db_session_factory,
            tenant_id=tenant.id,
            old_ma_agent_id="agent_ma1",
            ma_agent_id="sh_agent_1",
            agent_name="analyst",
        )

    monkeypatch.setattr(memory_carry, "archive_memory_store", fail_once)
    with pytest.raises(RuntimeError, match="cut"):
        await carry()
    assert failed == [seeded[channel_scope("discord", "c1")]], "the channel store's retire"
    new = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="sh_agent_1")

    async def daimon(scope: str) -> Any:
        return await selfhosted_store(
            db_session_factory, tenant_id=tenant.id, agent_id=new, scope=scope, create=True
        )

    assert await (await daimon(SHARED_SCOPE)).create("/m.md", "new"), "not copied yet"
    room = await daimon(channel_scope("discord", "c1"))
    [copied] = await room.records()
    assert await room.update(copied, "room edited"), "an edit of the copy"

    carried = await carry()

    assert carried is not None
    assert await _contents(await daimon(SHARED_SCOPE)) == {
        "/m.md": "new",
        "/m (before the move).md": "team",
    }
    assert await _contents(room) == {
        "/m.md": "room edited",
        "/m (before the move).md": "room�",
    }
    assert await _contents(await daimon(personal_scope(person))) == {"/m.md": "mine"}
    assert "Both versions of /m.md kept" in memory_carry.memory_receipt(carried), carried
    assert all(state.stores[seeded[s]]["archived_at"] for s in _SEEDED), "the rerun retires"
    assert seeded[personal_scope(person)] not in state.stores


@pytest.mark.parametrize("failed_kind", ["shared", "channel"])
@pytest.mark.parametrize("locked_retry", [False, True], ids=["retry-finishes", "retry-locked"])
@pytest.mark.parametrize("store_order", ["shared-first", "channel-first"])
async def test_a_rerun_back_to_claude_after_the_new_agent_wrote_memory_finishes(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    failed_kind: str,
    locked_retry: bool,
    store_order: str,
) -> None:
    """A retry keeps the new agent's edit and leaves a locked source reachable."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    client = build_fake_anthropic(make_fake_memory_store_handler(state := FakeMemoryStoreState()))
    claude = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_ma2")
    list_live = selfhosted_memory.list_live_stores_for_agent

    async def ordered_stores(*args: Any, **kwargs: Any) -> Any:
        stores = await list_live(*args, **kwargs)
        return sorted(
            stores,
            key=lambda row: row[0] != SHARED_SCOPE,
            reverse=store_order == "channel-first",
        )

    monkeypatch.setattr(  # patch-ok: force both possible database row orders for the retry
        selfhosted_memory, "list_live_stores_for_agent", ordered_stores
    )
    for scope, memories in (
        (SHARED_SCOPE, {"/a.md": "one", "/b.md": "two"}),
        (channel_scope("discord", "c1"), {"/c.md": "three"}),
    ):
        store = await selfhosted_store(
            db_session_factory, tenant_id=tenant.id, agent_id=claude, scope=scope, create=True
        )
        assert store is not None
        for path, content in memories.items():
            await store.create(path, content)
    failed_path = "/c.md" if failed_kind == "channel" else "/b.md"
    failed = False
    real_create = memory_store.create_memory  # pyright: ignore[reportPrivateImportUsage]
    settings: Settings | None = None

    async def fail_selected_path(*args: Any, **kwargs: Any) -> Any:
        nonlocal failed
        if args[2] == failed_path and not failed:
            failed = True
            raise RuntimeError("cut")
        return await real_create(*args, **kwargs)

    async def carry() -> memory_carry.CarriedMemory | None:
        return await memory_carry.carry_memory(
            client,
            db_session_factory,
            tenant_id=tenant.id,
            old_ma_agent_id="sh_agent_1",
            ma_agent_id="agent_ma2",
            agent_name="analyst",
            settings=settings,
        )

    monkeypatch.setattr(memory_store, "create_memory", fail_selected_path)
    with pytest.raises(RuntimeError, match="cut"):
        await carry()
    assert failed, f"the selected {failed_kind} file caused the failure"
    async with db_session_factory() as session:
        if failed_kind == "shared":
            target_id = await bindings.get_memory_store_id(
                session, tenant_id=tenant.id, agent_id=claude
            )
        else:
            target_id = await bindings.get_channel_memory_store_id(
                session, tenant_id=tenant.id, agent_id=claude, platform="discord", channel_id="c1"
            )
    assert target_id is not None, "the failed attempt already made the destination"
    await client.beta.memory_stores.memories.create(
        target_id, path="/b.md" if failed_kind == "shared" else "/new.md", content="theirs"
    )

    def held(store_id: str) -> dict[str, str]:
        return {m["path"]: m["content"] for m in state.memories[store_id]}

    if locked_retry:
        destination_before = {store_id: held(store_id) for store_id in state.stores}
        async with db_session_factory() as session:
            shared_before = await bindings.get_memory_store_id(
                session, tenant_id=tenant.id, agent_id=claude
            )
            channel_before = await bindings.list_channel_memory_stores_for_agent(
                session, tenant_id=tenant.id, agent_id=claude
            )
            live_before = await selfhosted_memory.list_live_stores_for_agent(
                session, tenant_id=tenant.id, agent_id=claude
            )
        assert any(
            scope == (SHARED_SCOPE if failed_kind == "shared" else channel_scope("discord", "c1"))
            for scope, _, _ in live_before
        ), "the failed kind's source is still live"
        source_before = {}
        for scope, _, _ in live_before:
            source = await selfhosted_store(
                db_session_factory, tenant_id=tenant.id, agent_id=claude, scope=scope
            )
            assert source is not None
            source_before[scope] = await _contents(source)
        settings = bare_settings()
        settings.features.update({"memory_shared": "off:locked", "memory_channel": "off:locked"})
        carried = await carry()
        assert carried is not None
        assert memory_carry.memory_receipt(carried) == (
            "Memory is off here, so the old memory was left in place."
        )
        assert {store_id: held(store_id) for store_id in state.stores} == destination_before, (
            "the existing destinations are unchanged"
        )
        async with db_session_factory() as session:
            assert (
                await bindings.get_memory_store_id(session, tenant_id=tenant.id, agent_id=claude)
                == shared_before
            )
            assert set(
                await bindings.list_channel_memory_stores_for_agent(
                    session, tenant_id=tenant.id, agent_id=claude
                )
            ) == set(channel_before), "no destination binding changed"
            live = await selfhosted_memory.list_live_stores_for_agent(
                session, tenant_id=tenant.id, agent_id=claude
            )
        assert set(live) == set(live_before), "the source rows remain live"
        for scope, _, store_id in live:
            source = await selfhosted_store(
                db_session_factory, tenant_id=tenant.id, agent_id=claude, scope=scope
            )
            assert source is not None and source.id == str(store_id)
            assert await _contents(source) == source_before[scope], (
                "the source content remains reachable and unchanged"
            )
        assert set(state.stores) == set(destination_before), "no new provider store was made"
        return

    await carry()

    async with db_session_factory() as session:
        shared = await bindings.get_memory_store_id(session, tenant_id=tenant.id, agent_id=claude)
        [(_, _, room)] = await bindings.list_channel_memory_stores_for_agent(
            session, tenant_id=tenant.id, agent_id=claude
        )
        assert not await selfhosted_memory.list_live_stores_for_agent(
            session, tenant_id=tenant.id, agent_id=claude
        ), "Daimon's stores are retired"
    assert shared is not None
    assert held(shared) == (
        {"/a.md": "one", "/b.md": "theirs", "/b (before the move).md": "two"}
        if failed_kind == "shared"
        else {"/a.md": "one", "/b.md": "two"}
    )
    assert held(room) == (
        {"/c.md": "three"} if failed_kind == "shared" else {"/c.md": "three", "/new.md": "theirs"}
    )


async def test_a_write_to_a_daimon_store_just_before_it_is_retired_is_carried(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """To Claude: a late write lands before the store's archive takes its lock, so the carry
    copies it; after the archive, the store takes no write."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    client = build_fake_anthropic(make_fake_memory_store_handler(state := FakeMemoryStoreState()))
    claude = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_ma2")
    old = await selfhosted_store(
        db_session_factory, tenant_id=tenant.id, agent_id=claude, scope=SHARED_SCOPE, create=True
    )
    assert old is not None
    await old.create("/a.md", "one")
    real_archive = selfhosted_memory.archive_store
    late: list[str] = []

    async def write_first(session: AsyncSession, **kwargs: Any) -> None:
        if not late:
            late.append("/late.md")
            assert await old.create("/late.md", "late")
        await real_archive(session, **kwargs)

    monkeypatch.setattr(selfhosted_memory, "archive_store", write_first)
    carried = await memory_carry.carry_memory(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        old_ma_agent_id="sh_agent_1",
        ma_agent_id="agent_ma2",
        agent_name="analyst",
    )

    assert carried is not None and carried.shared == 2, carried
    async with db_session_factory() as session:
        shared = await bindings.get_memory_store_id(session, tenant_id=tenant.id, agent_id=claude)
    assert shared is not None
    assert {m["path"]: m["content"] for m in state.memories[shared]} == {
        "/a.md": "one",
        "/late.md": "late",
    }
    with pytest.raises(selfhosted_memory.MemoryWriteRefused):
        await old.create("/after.md", "lost")


async def test_a_write_to_an_anthropic_store_during_the_copy_is_carried(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """To self-hosted: a file written to the old store after it was listed is copied too."""
    tenant_id, person = await _selfhosted_tenant(db_session)
    client, _, seeded = await _memory_on_anthropic(
        db_session, MARouter(), tenant_id, person, agent="sh_agent_1"
    )  # its rows already moved to the new record, as a convert moves them first
    real_create = memory_store.SelfHostedMemoryStore.create
    late: list[str] = []

    async def write_first(
        self: memory_store.SelfHostedMemoryStore, path: str, content: str
    ) -> bool:
        if not late:
            late.append(path)
            await client.beta.memory_stores.memories.create(
                seeded[SHARED_SCOPE], path="/late.md", content="late"
            )
        return await real_create(self, path, content)

    monkeypatch.setattr(memory_store.SelfHostedMemoryStore, "create", write_first)
    carried = await memory_carry.carry_memory(
        client,
        db_session_factory,
        tenant_id=tenant_id,
        old_ma_agent_id="agent_ma1",
        ma_agent_id="sh_agent_1",
        agent_name="analyst",
    )

    assert carried is not None
    new = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="sh_agent_1")
    store = await selfhosted_store(
        db_session_factory, tenant_id=tenant_id, agent_id=new, scope=SHARED_SCOPE
    )
    assert store is not None
    assert "/late.md" in await _contents(store), "the late file came along"


@pytest.mark.parametrize("status", ["pending", "approved", "claimed"])
@pytest.mark.parametrize("to_anthropic", [False, True])
async def test_conversion_refuses_and_asks_to_retry_with_an_open_signed_approval(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    status: str,
    to_anthropic: bool,
) -> None:
    tenant = await make_tenant(db_session)
    principal = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="requester"
    )
    source = ma_agent(id="agent_ma1", name="analyst", tenant_id=tenant.id, system="Analyse.")
    agent_id = source.id
    if to_anthropic:
        await db_session.commit()
        agent = await SelfHostedAgents(db_session_factory).create(
            owned_scope(tenant.id, None),
            agent_spec("analyst"),
            key="approval-test",
        )
        agent_id = agent.ref.id
    record = proof_values(tenant.id, principal.account_id, principal.id)
    record.update(
        status=status, agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id)
    )
    if status != "pending":
        record.update(
            card={"posted": True, "message_ids": ["card"]}, answered_at=record["created_at"]
        )
    if status == "claimed":
        record.update(claimed_at=record["answered_at"])
    await db_session.execute(insert(WriteProof.__table__).values(record))  # pyright: ignore[reportArgumentType]
    await db_session.commit()
    router = MARouter()
    router.add_agent_list(source)

    client = build_fake_anthropic(router.dispatch)
    with pytest.raises(UserFacingError, match="still working.*Try again"):
        if to_anthropic:
            await convert_agent_to_anthropic(
                client,
                db_session_factory,
                tenant_id=tenant.id,
                name="analyst",
                subject=Subject(is_admin=True),
                public_url=None,
            )
        else:
            await convert_agent_to_daimon(
                client,
                db_session_factory,
                tenant_id=tenant.id,
                name="analyst",
                subject=Subject(is_admin=True),
            )
    assert (
        await db_session.scalar(select(WriteProof.status).where(WriteProof.id == record["id"]))
        == status
    )
