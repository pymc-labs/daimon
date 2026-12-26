"""An install with only an OpenAI or Gemini key: defaults, create, edit, fork, archive, purge, turns.

Every Anthropic HTTP request fails the test: the client carries the keyless
placeholder and a transport that records and refuses each call.
"""

from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core import agent_fork, agent_lifecycle, channel_backend, channel_rules
from daimon.core._models import SelfHostedAgentRecord
from daimon.core.access_policy import OPEN_ACCESS_POLICY, TenantAccessPolicy
from daimon.core.agent_admin import archive as archive_agent_as_admin
from daimon.core.agent_editing import (
    AgentActor,
    AgentEditDeps,
    AgentPatch,
    create_agent,
    update_agent,
)
from daimon.core.agent_fork import fork_agent
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.authz import Subject, Surface
from daimon.core.channel_rules import set_agent_rule
from daimon.core.defaults.owned import create_owned_record, owned_scope
from daimon.core.defaults.provisioning import derive_guild_account_uuid, reconcile_tenant_defaults
from daimon.core.defaults.report import Action
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import TurnRuntime, resource_scope
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.purge import purge_account
from daimon.core.roster import load_roster
from daimon.core.routine_service import (
    CallView,
    NewRoutine,
    RoutineCaller,
    RoutineEnv,
    create_routine,
)
from daimon.core.rule_views import RuleViewer
from daimon.core.scope import DeploymentDefault
from daimon.core.specs import AgentSpec
from daimon.core.stores import agent_backends
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.neutral_catalog import AgentRevision
from daimon.core.stores.selfhosted_resources import SelfHostedAgents, SelfHostedEnvironments
from daimon.core.stores.tenants import set_funding_mode
from daimon.core.turn.admission import AdmissionDenied
from daimon.core.turn.notices import RefusalNouns, admission_refusal_text
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn.prepare import ProviderPreparationRequest
from daimon.testing.builders import admit_chat
from daimon.testing.factories import make_account, make_tenant, make_tenant_config
from daimon.testing.turn_fakes import deps_for_pinned_mux
from mux.contracts.ids import Provider, ResourceRef, Revision
from mux.contracts.resources import Agent
from mux.errors import ProviderError
from mux.profiles import backend_selection, selectable_models
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

DEFAULTS_ROOT = Path(__file__).resolve().parents[3] / "defaults"
# Every provider with a deployment key, read from the key registry.
PROVIDERS = tuple(DEFAULT_KEY_ENV)


class AnthropicCalls:
    """A transport that records every Anthropic request and refuses it."""

    def __init__(self) -> None:
        self.requests: list[str] = []

    def client(self) -> AsyncAnthropic:
        def refuse(request: httpx.Request) -> httpx.Response:
            self.requests.append(f"{request.method} {request.url.path}")
            return httpx.Response(401, json={"error": {"type": "authentication_error"}})

        transport = httpx.MockTransport(refuse)
        return AsyncAnthropic(
            api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER,
            max_retries=0,
            http_client=httpx.AsyncClient(transport=transport),
        )


@pytest.fixture
def only_key(monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest) -> str:
    provider: str = request.param
    for name in ("DAIMON_ANTHROPIC__API_KEY", "ANTHROPIC_API_KEY", *DEFAULT_KEY_ENV.values()):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(DEFAULT_KEY_ENV[provider], "test-key")  # type: ignore[index]
    return provider


@pytest.mark.parametrize("only_key", PROVIDERS, indirect=True)
async def test_defaults_create_and_edit_without_anthropic(db_session, db_session_factory, only_key):
    calls = AnthropicCalls()
    client = calls.client()
    tenant = await make_tenant(db_session)
    await make_account(db_session, tenant=tenant, id=derive_guild_account_uuid(tenant.id))
    editor = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    scope = resource_scope(tenant_id=str(tenant.id))

    report = await reconcile_tenant_defaults(
        client,
        db_session_factory,
        DEFAULTS_ROOT,
        tenant_id=tenant.id,
        door_names=frozenset(),
    )
    actions = {(o.kind, o.name): o.action for o in [*report.environments, *report.agents]}
    assert actions == {
        ("environment", "default"): Action.CREATED,
        ("agent", "default"): Action.CREATED,
    }, f"keyless defaults must seed Daimon records: {report}"
    seeded = await SelfHostedAgents(db_session_factory).resolve(scope, "default")
    default_model = selectable_models(only_key)[0]  # type: ignore[arg-type]
    assert (seeded.spec.model.provider, seeded.spec.model.id) == (only_key, default_model), (
        "the seeded agent runs on the keyed provider's default model"
    )
    assert seeded.ref.id.startswith("dm_agent_"), "an owned agent has a Daimon id"
    await SelfHostedEnvironments(db_session_factory).resolve(scope, "default")
    async with db_session_factory() as session:
        born = await agent_backends.current(
            session,
            tenant.id,
            derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=seeded.ref.id),
        )
    assert born is not None and born.backend == only_key, (
        "a Daimon agent carries its provider's backend revision, never Managed Agents"
    )

    again = await reconcile_tenant_defaults(
        client,
        db_session_factory,
        DEFAULTS_ROOT,
        tenant_id=tenant.id,
        door_names=frozenset(),
    )
    assert {o.action for o in [*again.environments, *again.agents]} == {Action.SKIPPED}, (
        "a rerun changes nothing"
    )

    deps = AgentEditDeps(
        door_names=frozenset(), client=client, session_factory=db_session_factory, public_url=None
    )
    actor = AgentActor(
        tenant_id=tenant.id,
        account_id=editor.id,
        subject=Subject(is_admin=True),
        surface=Surface.WEB,
    )
    created_id = await create_agent(
        deps,
        actor=actor,
        spec=AgentSpec(name="helper", model="claude-sonnet-5-5", system="Help."),
        owner=False,
    )
    created = await SelfHostedAgents(db_session_factory).resolve(scope, created_id)
    assert created.spec.model.provider == only_key, "a keyless create picks the keyed provider"

    await update_agent(
        deps,
        actor=actor,
        ma_agent_id=created_id,
        patch=AgentPatch(system="Help briefly."),
        expected_version=None,
    )
    edited = await SelfHostedAgents(db_session_factory).resolve(scope, "helper")
    assert edited.spec.system is not None and "Help briefly." in edited.spec.system, (
        "an edit reaches the Daimon record"
    )
    assert calls.requests == [], f"no Anthropic request on a keyless install: {calls.requests}"


@pytest.mark.parametrize("only_key", PROVIDERS, indirect=True)
async def test_fork_archive_and_purge_without_anthropic(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    only_key: Provider,
) -> None:
    """A Daimon record forks, archives and purges with no Anthropic request."""
    calls = AnthropicCalls()
    client = calls.client()
    tenant = await make_tenant(db_session)
    await make_account(db_session, tenant=tenant, id=derive_guild_account_uuid(tenant.id))
    member = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    scope = resource_scope(tenant_id=str(tenant.id))
    await reconcile_tenant_defaults(
        client, db_session_factory, DEFAULTS_ROOT, tenant_id=tenant.id, door_names=frozenset()
    )

    copy = await fork_agent(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        source_name="default",
        new_name="helper",
        public_url=None,
        subject=Subject(is_admin=True),
        default_agent_name="default",
    )
    assert copy.agent.id.startswith("dm_agent_"), "a fork of a Daimon record is a Daimon record"
    forked = await SelfHostedAgents(db_session_factory).resolve(scope, "helper")
    assert forked.spec.model.provider == only_key, "the fork stays on the keyed provider"

    deps = AgentEditDeps(
        door_names=frozenset(), client=client, session_factory=db_session_factory, public_url=None
    )
    actor = AgentActor(
        tenant_id=tenant.id,
        account_id=member.id,
        subject=Subject(is_admin=True),
        surface=Surface.WEB,
    )
    name = await archive_agent_as_admin(deps, actor=actor, ma_agent_id=copy.agent.id)
    assert name == "helper", "the archive names the agent it retired"
    with pytest.raises(ProviderError):
        await SelfHostedAgents(db_session_factory).resolve(scope, "helper")

    result = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=member.id, anthropic=client
    )
    assert result.db.accounts == 1, f"the account purge finishes with no Anthropic key: {result}"
    assert calls.requests == [], f"no Anthropic request on a keyless install: {calls.requests}"


@pytest.mark.parametrize("only_key", ["openai"], indirect=True)
async def test_a_fork_of_an_agent_without_tools_has_none(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    only_key: Provider,
) -> None:
    """An empty tool list stays empty in the copy; no list would allow every built-in."""
    client = AnthropicCalls().client()
    tenant = await make_tenant(db_session)
    await make_account(db_session, tenant=tenant, id=derive_guild_account_uuid(tenant.id))
    await db_session.commit()
    scope = resource_scope(tenant_id=str(tenant.id))
    await reconcile_tenant_defaults(
        client, db_session_factory, DEFAULTS_ROOT, tenant_id=tenant.id, door_names=frozenset()
    )
    agents = SelfHostedAgents(db_session_factory)
    default = await agents.resolve(scope, "default")
    await create_owned_record(
        db_session_factory,
        default.spec.model_copy(update={"name": "talker", "tools": ()}),
        scope=owned_scope(tenant.id, None),
        tenant_id=tenant.id,
    )

    await fork_agent(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        source_name="talker",
        new_name="copy",
        public_url=None,
        subject=Subject(is_admin=True),
        default_agent_name="default",
    )
    assert (await agents.resolve(scope, "copy")).spec.tools == ()


@pytest.mark.parametrize("only_key", ["openai"], indirect=True)
async def test_owned_copy_rolls_back_its_record_when_the_first_backend_write_fails(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    only_key: Provider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await _keyless_tenant(db_session, only_key)
    calls = AnthropicCalls()
    client = calls.client()
    await reconcile_tenant_defaults(
        client, db_session_factory, DEFAULTS_ROOT, tenant_id=tenant.id, door_names=frozenset()
    )
    backend_ids: list[str] = []
    record_born_backend = channel_backend.record_born_backend

    async def write_then_fail(session: AsyncSession, **kwargs) -> None:
        await record_born_backend(session, **kwargs)
        backend_ids.append(kwargs["record_id"])
        raise OSError("first backend write failed")

    monkeypatch.setattr(channel_backend, "record_born_backend", write_then_fail)
    with pytest.raises(OSError, match="first backend write failed"):
        await fork_agent(
            client,
            db_session_factory,
            tenant_id=tenant.id,
            source_name="default",
            new_name="helper",
            public_url=None,
            subject=Subject(is_admin=True),
            default_agent_name="default",
        )
    assert len(backend_ids) == 1
    async with db_session_factory() as session:
        assert (
            await session.scalar(
                select(SelfHostedAgentRecord.id).where(SelfHostedAgentRecord.id == backend_ids[0])
            )
            is None
        )
        assert (
            await agent_backends.current(
                session,
                tenant.id,
                derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=backend_ids[0]),
            )
            is None
        )
    assert not calls.requests


@pytest.mark.parametrize("only_key", ["openai"], indirect=True)
@pytest.mark.parametrize("path", ["fork", "channel"])
async def test_committed_owned_copy_is_archived_using_its_creation_scope(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    only_key: Provider,
    monkeypatch: pytest.MonkeyPatch,
    path: str,
) -> None:
    tenant = await _keyless_tenant(db_session, only_key)
    calls = AnthropicCalls()
    client = calls.client()
    sessions = committing_sessionmaker
    await reconcile_tenant_defaults(
        client, sessions, DEFAULTS_ROOT, tenant_id=tenant.id, door_names=frozenset()
    )
    name = "helper" if path == "fork" else "channel-c1"
    copy_record = select(SelfHostedAgentRecord).where(
        SelfHostedAgentRecord.tenant_id == tenant.id, SelfHostedAgentRecord.name == name
    )
    failure = OSError("copy failed after commit")
    create = AsyncMock(wraps=agent_fork.create_owned_record)
    archive = AsyncMock(wraps=agent_lifecycle.archive_agent)
    monkeypatch.setattr(agent_fork, "create_owned_record", create)
    monkeypatch.setattr(agent_lifecycle, "archive_agent", archive)

    async def fail_after_commit(session: AsyncSession, **kwargs: object) -> None:
        assert (await session.scalars(copy_record)).one().archived_at is None
        raise failure

    if path == "fork":
        real_lock = agent_lifecycle.agent_name_lock
        commit_reply_lost = False

        @asynccontextmanager
        async def lose_first_commit_reply(factory, **kwargs):
            nonlocal commit_reply_lost
            async with real_lock(factory, **kwargs) as locked:
                yield locked
            if not commit_reply_lost:
                commit_reply_lost = True
                async with sessions() as reader:
                    await fail_after_commit(reader)

        monkeypatch.setattr(agent_lifecycle, "agent_name_lock", lose_first_commit_reply)
        with pytest.raises(OSError, match=str(failure)) as caught:
            await fork_agent(
                client,
                sessions,
                tenant_id=tenant.id,
                source_name="default",
                new_name=name,
                public_url=None,
                subject=Subject(is_admin=True),
                default_agent_name="default",
            )
    else:
        monkeypatch.setattr(channel_rules, "write_channel_default", fail_after_commit)

        async def start_copy(*args: object) -> None:
            pass

        with pytest.raises(OSError, match=str(failure)) as caught:
            await channel_rules.set_channel_rule(
                client,
                sessions,
                tenant_id=tenant.id,
                platform="discord",
                channel_id="c1",
                readers="own",
                subject=Subject(is_admin=True, operator=True),
                default=DeploymentDefault(agent_name="default"),
                copy=True,
                start_copy=start_copy,
            )
    assert caught.value is failure
    assert archive.await_args.kwargs["scope"] == create.await_args.kwargs["scope"]
    async with sessions() as reader:
        assert (await reader.scalars(copy_record)).one().archived_at is not None
    assert not calls.requests


async def _keyless_tenant(db_session, provider: str, agent_name: str = "default"):
    tenant = await make_tenant(db_session)
    await make_account(db_session, tenant=tenant, id=derive_guild_account_uuid(tenant.id))
    await make_tenant_config(
        db_session, tenant=tenant, agent_name=agent_name, environment_name="default"
    )
    await set_funding_mode(db_session, tenant_id=tenant.id, funding_mode="operator_funded")
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(enabled_backends=("anthropic", provider)),
    )
    await db_session.commit()
    return tenant


def _fake_runtime(provider: str) -> dict[str, TurnRuntime]:
    """A provider runtime whose native counterpart is the prepared target."""

    async def read(request: ProviderPreparationRequest) -> AgentRevision:
        assert request.target_spec is not None, "preparation proved a target first"
        scope = request.scope
        ref = ResourceRef(
            id="native-agent",
            kind="agent",
            provider=provider,  # type: ignore[arg-type]
            account_scope_id="project",
            tenant_id=scope.tenant_id,
            account_id=scope.account_id,
        )
        agent = Agent(
            ref=ref,
            revision=Revision(local=1),
            spec=request.target_spec,
            created_at=datetime.now(UTC),
        )
        return AgentRevision(
            catalog_id="native", local_revision=1, principal_id=scope.principal_id, agent=agent
        )

    def no_transport(*args: object) -> object:
        raise AssertionError("admission opened a native transport")

    profile = backend_selection(provider).profile  # type: ignore[arg-type]
    return {profile: TurnRuntime(no_transport, object(), object(), read_agent_counterpart=read)}


async def _admit(client, db_session_factory, tenant_id, provider: str):
    deps = replace(
        deps_for_pinned_mux(client, db_session_factory),
        defaults_root=DEFAULTS_ROOT,
        channel_backends=True,
        agent_backends=True,
        turn_runtimes=_fake_runtime(provider),
    )
    return await admit_chat(
        deps, tenant_id, external_user_id="caller", channel_id="channel", now=datetime.now(UTC)
    )


@pytest.mark.parametrize("only_key", PROVIDERS, indirect=True)
async def test_a_turn_admits_on_the_keyed_provider(db_session, db_session_factory, only_key):
    calls = AnthropicCalls()
    tenant = await _keyless_tenant(db_session, only_key)
    result = await _admit(calls.client(), db_session_factory, tenant.id, only_key)
    drain_outcomes()
    assert result.agent.id.startswith("dm_agent_"), (
        "a keyless turn seeds and admits a Daimon record"
    )
    assert result.backend_revision is not None and result.backend_revision.backend == only_key, (
        f"the turn runs on the keyed provider, never Managed Agents: {result.backend_revision}"
    )
    assert result.channel_skills == (), "the Anthropic skill catalog is never queried"
    assert calls.requests == [], f"no Anthropic request on a keyless install: {calls.requests}"


@pytest.mark.parametrize("only_key", PROVIDERS, indirect=True)
async def test_a_managed_agents_agent_is_refused_clearly(db_session, db_session_factory, only_key):
    calls = AnthropicCalls()
    tenant = await _keyless_tenant(db_session, only_key, agent_name="analyst")
    with pytest.raises(AdmissionDenied) as denied:
        await _admit(calls.client(), db_session_factory, tenant.id, only_key)
    drain_outcomes()
    assert denied.value.cause == "anthropic_unconfigured", (
        f"a clear refusal, not a 401: {denied.value}"
    )
    text = admission_refusal_text(
        denied.value.reason,
        RefusalNouns(scope="server", admin="a server admin", billing="/billing"),
        agent_name="analyst",
        cause=denied.value.cause,
        provider=denied.value.provider,
    )
    assert "make a copy" in text and "Anthropic key" in text, f"the card offers a copy: {text}"
    assert calls.requests == [], f"no Anthropic request on a keyless install: {calls.requests}"


@pytest.mark.parametrize("only_key", PROVIDERS, indirect=True)
async def test_routine_rule_and_roster_on_an_owned_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    only_key: Provider,
) -> None:
    """A routine, a channel rule and the roster find a Daimon record with no Anthropic key."""
    calls = AnthropicCalls()
    client = calls.client()
    tenant = await make_tenant(db_session)
    await make_account(db_session, tenant=tenant, id=derive_guild_account_uuid(tenant.id))
    await db_session.commit()
    await reconcile_tenant_defaults(
        client, db_session_factory, DEFAULTS_ROOT, tenant_id=tenant.id, door_names=frozenset()
    )
    default = DeploymentDefault(agent_name="default")

    async def view() -> CallView:
        return CallView(viewer=RuleViewer(policy=OPEN_ACCESS_POLICY))

    env = RoutineEnv(sessionmaker=db_session_factory, anthropic=client, load_view=view)
    caller = RoutineCaller(
        tenant_id=tenant.id,
        subject=Subject(is_admin=True, platform_user_id="u_owner"),
        platform=tenant.platform,
        is_admin=True,
    )
    row = await create_routine(
        env,
        caller,
        NewRoutine(
            agent_name="default", cron_expr="0 9 * * *", timezone="UTC", trigger_message="report"
        ),
    )
    assert row.agent_id.startswith("dm_agent_"), (
        f"a routine on a Daimon-owned agent keeps its Daimon id: {row.agent_id}"
    )

    change = await set_agent_rule(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        platform=tenant.platform,
        agent_name="default",
        runs_in=("c1",),
        subject=Subject(is_admin=True),
        default=default,
    )
    assert change.runs_in == ("c1",), f"the rule lands on the Daimon-owned agent: {change}"

    roster = await load_roster(
        db_session,
        client,
        tenant_id=tenant.id,
        platform="discord",
        channel_id=None,
        thread_id=None,
        default=default,
        records=db_session_factory,
    )
    assert [agent.name for agent in roster.rows] == ["default"], (
        f"the roster lists the Daimon-owned agent: {roster.rows}"
    )
    assert calls.requests == [], f"no Anthropic request on a keyless install: {calls.requests}"
