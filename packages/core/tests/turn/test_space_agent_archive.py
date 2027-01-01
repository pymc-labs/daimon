"""An archive is refused for the agent a Space's turn reaches, and for no other one."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.agent_lifecycle import archive_agent_and_cleanup
from daimon.core.audience_facts import RoomFacts
from daimon.core.channel_backend import channel_ref
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED, build_metadata
from daimon.core.defaults.owned import owned_scope
from daimon.core.ma_resolver import MAResolverMissError, ResolverCache
from daimon.core.scope import ChannelScopeRef
from daimon.core.selfhosted_setup import DEPLOYMENT_TOKEN, HARNESS_URL
from daimon.core.space_agents import (
    AgentNamedBySpace,
    load_saved_spaces,
    spaces_this_agent_answers,
)
from daimon.core.stores import mux_state
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.domain import FeatureTarget, Role, TenantRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.tenants import set_funding_mode
from daimon.core.turn.admission import Admission, admit
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn_hold import RequesterOrg
from daimon.testing.factories import make_ledger_entry, make_tenant, make_tenant_config
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.room_spaces import TEAM_ROLE, save_space_agents
from daimon.testing.turn_fakes import deps_for_pinned_mux
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from mux.profiles.selfhosted import LOOP
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    list_response,
    make_archive_agent_handler,
    not_found_response,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Sessions = async_sessionmaker[AsyncSession]


@dataclass
class _Workspace:
    """One Discord workspace whose Space 'Acme' is answered by the agent named `space_agent`."""

    sessions: Sessions
    tenant: TenantRow
    defaults_root: Path
    agents: dict[str, BetaManagedAgentsAgent] = field(
        default_factory=dict[str, BetaManagedAgentsAgent]
    )
    archived: dict[str, BetaManagedAgentsAgent] = field(
        default_factory=dict[str, BetaManagedAgentsAgent]
    )

    def respond(self, request: httpx.Request) -> httpx.Response:
        router = MARouter()
        environment = ma_environment(id="env_1", name="default", tenant_id=self.tenant.id)
        router.add_environment_list(environment)
        router.add_environment(environment)
        router.add(
            "GET",
            r"/v1/agents",
            lambda _r, _m: list_response(
                [agent.model_dump(mode="json") for agent in self.agents.values()]
            ),
        )
        router.add("GET", r"/v1/skills", lambda _r, _m: list_response([]))
        router.add(
            "GET",
            r"/v1/agents/([^/]+)",
            lambda _r, m: (
                httpx.Response(200, json=found.model_dump(mode="json"))
                if (found := self.agents.get(m[1]) or self.archived.get(m[1]))
                else not_found_response("no such agent")
            ),
        )

        def archive(request: httpx.Request, m: object) -> httpx.Response:
            gone = self.agents.pop(request.url.path.split("/")[3])
            self.archived[gone.id] = gone.model_copy(
                update={"archived_at": datetime(2026, 7, 28, tzinfo=UTC)}
            )
            return make_archive_agent_handler()(request)

        router.add("POST", r"/v1/agents/([^/]+)/archive", archive)
        return router.dispatch(request)

    def provider_agent(
        self, id_: str, name: str, *, year: int = 2026, managed: bool = False
    ) -> str:
        self.agents[id_] = ma_agent(
            id=id_,
            name=name,
            tenant_id=self.tenant.id,
            created_at=datetime(year, 1, 1, tzinfo=UTC),
            metadata={MA_METADATA_KEY_MANAGED: "true"} if managed else {},
        )
        return id_

    async def record(self, name: str) -> str:
        """An agent Daimon stores itself."""
        made = await SelfHostedAgents(self.sessions).create(
            owned_scope(self.tenant.id, None),
            AgentSpec(
                name=name,
                model=ModelRef(provider="selfhosted", id="z-ai/glm-5.2"),
                metadata=build_metadata(tenant_id=self.tenant.id, name=name),
            ),
            key=name,
        )
        return made.ref.id

    async def turn(self, cache: ResolverCache | None = None) -> Admission:
        """Someone with the Space's role asks in a room. `cache` holds what earlier turns
        looked up, as a running bot's does; without it every lookup is fresh."""
        async with build_fake_anthropic(self.respond) as client:
            deps = deps_for_pinned_mux(client, self.sessions)
            return await admit(
                replace(
                    deps,
                    resolver_cache=deps.resolver_cache if cache is None else cache,
                    defaults_root=self.defaults_root,
                    agent_backends=True,
                ),
                event_role_ids=(TEAM_ROLE,),
                origin="chat",
                tenant_id=self.tenant.id,
                requester_org=RequesterOrg.OUTSIDER,
                platform="discord",
                external_user_id="8001",
                channel_id="7001",
                role=Role.USER,
                now=datetime(2026, 7, 28, tzinfo=UTC),
            )

    async def answered_by(self, agent_id: str) -> list[str]:
        """The Spaces the archive check finds the agent answers for."""
        async with build_fake_anthropic(self.respond) as client:
            return await spaces_this_agent_answers(
                client,
                await load_saved_spaces(self.sessions, tenant_id=self.tenant.id),
                agent_id,
                tenant_id=self.tenant.id,
                records=self.sessions,
            )

    async def archive(self, agent_id: str, name: str) -> None:
        agent = self.agents.get(agent_id) or ma_agent(
            id=agent_id, name=name, tenant_id=self.tenant.id
        )
        async with build_fake_anthropic(self.respond) as client:
            await archive_agent_and_cleanup(
                client,
                self.sessions,
                tenant_id=self.tenant.id,
                name=name,
                agent=agent,
                scope=owned_scope(self.tenant.id, None),
            )


async def _workspace(
    session: AsyncSession, sessions: Sessions, defaults_root: Path, *, space_agent: str
) -> _Workspace:
    tenant = await make_tenant(session, platform="discord")
    await make_tenant_config(
        session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("10"))
    await set_access_policy(
        session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(internal_role_ids=("710000000000000002",)),
    )
    await save_space_agents(session, tenant_id=tenant.id, agents={"Acme": space_agent})
    for key in ("spaces", "audience_hold"):
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key=key,
            value="on",
            set_by=None,
            surface="cli",
        )
    now = datetime.now(UTC)
    await publish_facts(
        session,
        tenant_id=tenant.id,
        rooms={"7001": StoredRoom(RoomFacts(contained=False, narrow=False))},
        now=now,
        fresh_until=now + timedelta(hours=1),
    )
    await session.commit()
    return _Workspace(sessions, tenant, defaults_root)


@pytest.fixture
async def on_daimons_own_harness(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[Callable[[_Workspace], Awaitable[None]]]:
    """Let a workspace's room run agents that Daimon stores itself."""
    monkeypatch.setenv(HARNESS_URL, "https://harness.example")
    monkeypatch.setenv(DEPLOYMENT_TOKEN, "deployment-token")

    async def pin(workspace: _Workspace) -> None:
        tenant_id = workspace.tenant.id
        await set_funding_mode(db_session, tenant_id=tenant_id, funding_mode="operator_funded")
        await mux_state.put_config_revision(
            db_session,
            ConfigRevision.create(
                channel_ref(tenant_id, "discord", "7001"),
                1,
                resolve_default(
                    BackendConfig(
                        backend=LOOP.provider, profile="selfhosted.loop", model="gpt-6-luna"
                    )
                ),
            ),
        )
        await db_session.commit()

    yield pin
    await drain_outcomes()


async def _check_agrees(
    workspace: _Workspace, answers: str, name: str, *, others: tuple[str, ...] = ()
) -> None:
    """The turn reaches `answers`; that one alone is refused, and each other one is archived
    and leaves the Space answered as before."""
    assert (await workspace.turn()).agent.id == answers
    assert await workspace.answered_by(answers) == ["Acme"]
    with pytest.raises(AgentNamedBySpace):
        await workspace.archive(answers, name)
    for other in others:
        assert await workspace.answered_by(other) == []
        await workspace.archive(other, name)
        assert other not in workspace.agents
        assert (await workspace.turn()).agent.id == answers


async def test_a_provider_agent(
    db_session: AsyncSession, db_session_factory: Sessions, tmp_path: Path
) -> None:
    workspace = await _workspace(db_session, db_session_factory, tmp_path, space_agent="support")
    workspace.provider_agent("ag_support", "support")
    await _check_agrees(workspace, "ag_support", "support")


async def test_the_newer_of_two_namesakes(
    db_session: AsyncSession, db_session_factory: Sessions, tmp_path: Path
) -> None:
    """The newer one is refused though the older would take over: the accepted limit."""
    workspace = await _workspace(db_session, db_session_factory, tmp_path, space_agent="support")
    workspace.provider_agent("ag_old", "support", year=2025)
    workspace.provider_agent("ag_new", "support", year=2026)
    await _check_agrees(workspace, "ag_new", "support", others=("ag_old",))


async def test_a_daimon_record(
    db_session: AsyncSession,
    db_session_factory: Sessions,
    tmp_path: Path,
    on_daimons_own_harness: Callable[[_Workspace], Awaitable[None]],
) -> None:
    workspace = await _workspace(db_session, db_session_factory, tmp_path, space_agent="support")
    await on_daimons_own_harness(workspace)
    await _check_agrees(workspace, await workspace.record("support"), "support")


async def test_a_record_before_a_provider_agent_of_the_same_name(
    db_session: AsyncSession,
    db_session_factory: Sessions,
    tmp_path: Path,
    on_daimons_own_harness: Callable[[_Workspace], Awaitable[None]],
) -> None:
    workspace = await _workspace(db_session, db_session_factory, tmp_path, space_agent="support")
    await on_daimons_own_harness(workspace)
    workspace.provider_agent("ag_support", "support")
    record = await workspace.record("support")
    await _check_agrees(workspace, record, "support", others=("ag_support",))


@pytest.mark.parametrize(
    ("space_agent", "name"), [("daimon", "default"), ("default", "daimon")], ids=["old", "new"]
)
async def test_the_built_in_under_its_other_name(
    db_session: AsyncSession,
    db_session_factory: Sessions,
    tmp_path: Path,
    space_agent: str,
    name: str,
) -> None:
    """Daimon's own agent answers its old name once renamed, and its new one before."""
    workspace = await _workspace(db_session, db_session_factory, tmp_path, space_agent=space_agent)
    workspace.provider_agent("ag_builtin", name, managed=True)
    await _check_agrees(workspace, "ag_builtin", name)


async def test_a_name_in_another_letter_case(
    db_session: AsyncSession, db_session_factory: Sessions, tmp_path: Path
) -> None:
    """A turn looks the name up as the Space spells it, and so does the check: nothing answers
    'SUPPORT', so `support` may go."""
    workspace = await _workspace(db_session, db_session_factory, tmp_path, space_agent="SUPPORT")
    workspace.provider_agent("ag_support", "support")
    with pytest.raises(MAResolverMissError) as missing:
        await workspace.turn()
    assert missing.value.daimon_tag == "SUPPORT"
    assert await workspace.answered_by("ag_support") == []
    await workspace.archive("ag_support", "support")
    assert workspace.agents == {}


async def test_a_space_whose_agent_was_archived_by_hand_is_refused_not_answered_by_another(
    db_session: AsyncSession, db_session_factory: Sessions, tmp_path: Path
) -> None:
    """What the refusal prevents, and what an archive that slips past it leaves: neither the
    room's own agent nor the workspace's default answers instead."""
    workspace = await _workspace(db_session, db_session_factory, tmp_path, space_agent="support")
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=workspace.tenant.id, channel_id="7001"),
        tenant_id=workspace.tenant.id,
        agent_name="room-helper",
    )
    await db_session.commit()
    workspace.provider_agent("ag_room", "room-helper")
    workspace.provider_agent("ag_default", "daimon")
    workspace.provider_agent("ag_support", "support")
    assert (await workspace.turn()).agent.id == "ag_support"
    del workspace.agents["ag_support"]
    with pytest.raises(MAResolverMissError) as missing:
        await workspace.turn()
    assert str(missing.value) == (
        f"could not resolve agent 'support' for tenant {workspace.tenant.id} "
        "(apply_defaults did not produce a matching resource)"
    )


async def test_a_running_bot_may_still_reach_the_older_namesake_it_looked_up_before(
    db_session: AsyncSession, db_session_factory: Sessions, tmp_path: Path
) -> None:
    """An accepted limit: the check looks the name up afresh, a running bot keeps an id for up
    to 30 minutes and the agent behind it for 30 seconds. After those the archived agent is
    refused like a missing one, once, and the next turn reaches the newer one."""
    workspace = await _workspace(db_session, db_session_factory, tmp_path, space_agent="support")
    now = [0.0]
    cache = ResolverCache(timer=lambda: now[0])
    workspace.provider_agent("ag_old", "support", year=2025)
    assert (await workspace.turn(cache)).agent.id == "ag_old"
    workspace.provider_agent("ag_new", "support", year=2026)
    assert (await workspace.turn(cache)).agent.id == "ag_old"
    assert await workspace.answered_by("ag_old") == []

    await workspace.archive("ag_old", "support")

    now[0] = 29.999
    assert (await workspace.turn(cache)).agent.id == "ag_old", "the agent is still cached"
    now[0] = 30.0
    with pytest.raises(MAResolverMissError) as refused:
        await workspace.turn(cache)
    assert str(refused.value) == (
        f"could not resolve agent 'support' for tenant {workspace.tenant.id} "
        "(apply_defaults did not produce a matching resource)"
    )
    assert (await workspace.turn(cache)).agent.id == "ag_new"
