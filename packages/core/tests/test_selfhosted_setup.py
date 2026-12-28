"""The harness of the deployment's settings serves every team, with nothing stored for it."""

from __future__ import annotations

import json
import threading
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from daimon.core.authz import Subject
from daimon.core.channel_backend import (
    AgentBackendService,
    BackendActor,
    BackendAgent,
)
from daimon.core.features.deployment import env_features
from daimon.core.selfhosted_models import load_model_offer, load_turn_setup, refresh_due_catalogs
from daimon.core.selfhosted_setup import DEPLOYMENT_TOKEN, HARNESS_URL, harness_status
from daimon.core.stores import selfhosted_catalog
from daimon.core.stores.access_policy import configured_providers
from daimon.core.stores.selfhosted_resources import SelfHostedAgents, SelfHostedEnvironments
from daimon.core.turn.errors import AdmissionDenied
from daimon.testing.factories import make_account, make_tenant
from mux.contracts.ids import PageRequest, ResourceRef
from mux.contracts.resources import AgentFilter, EnvironmentFilter
from mux.drivers.selfhosted import HarnessConfig
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_selfhosted_models import ASTRA, ENVIRON, FLASH, FakeHarness, selfhosted_setup

ALLOW_HTTP = "DAIMON_SELFHOSTED__ALLOW_INSECURE_HTTP"
SWITCH = "DAIMON_FEATURES__SELFHOSTED_HARNESS"


@pytest.fixture
def harness(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[str]]:
    """A harness on loopback, named in the deployment's settings; the tokens it was sent."""
    asked: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            asked.append(self.headers["Authorization"])
            listed = {
                "models": [ASTRA, FLASH],
                "fetched_at": datetime.now(UTC).isoformat(),
                "stale": False,
            }
            body = json.dumps(listed).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None: ...

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    monkeypatch.setenv(HARNESS_URL, f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setenv(ALLOW_HTTP, "true")
    monkeypatch.setenv(DEPLOYMENT_TOKEN, "deployment-token")
    try:
        yield asked
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


async def test_a_team_nobody_set_up_picks_and_runs_a_model_from_settings_alone(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    harness: list[str],
) -> None:
    """Before any refresh ran, so a team made this second is served too."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    now = datetime.now(UTC)

    assert await configured_providers(db_session, tenant_id=tenant.id) == (
        "anthropic",
        "selfhosted",
    )
    service = AgentBackendService(db_session_factory, enabled=True)
    agent = BackendAgent(
        tenant_id=tenant.id, agent_id=uuid.uuid4(), name="helper", configuration_digest="d"
    )
    actor = BackendActor(tenant.id, account.id, Subject(is_admin=True))
    saved = await service.set_backend(agent, "selfhosted", 0, actor, model=FLASH["id"])
    assert saved.model == FLASH["id"]
    turn = await load_turn_setup(
        db_session, tenant.id, FLASH["id"], agent_id=None, settings=None, now=now
    )
    assert turn.model.id == FLASH["id"]
    assert harness == ["Bearer deployment-token"], "one request, however many reads"

    scope_ref = dict(
        provider="selfhosted", tenant_id=str(tenant.id), account_scope_id=str(tenant.id)
    )
    from daimon.core.defaults.owned import owned_scope

    scope = owned_scope(tenant.id, None)
    agents = SelfHostedAgents(db_session_factory)
    environments = SelfHostedEnvironments(db_session_factory)
    await agents.retrieve(scope, ResourceRef(id=turn.setup.agent_id, kind="agent", **scope_ref))
    environment = await environments.retrieve(
        scope, ResourceRef(id=turn.setup.environment_id, kind="environment", **scope_ref)
    )
    assert environment.spec.native_config is not None
    routing = HarnessConfig.model_validate(dict(environment.spec.native_config.value))
    assert routing.auth_ref == DEPLOYMENT_TOKEN
    page = PageRequest()
    assert not (await agents.list(scope, filters=AgentFilter(), page=page)).data, (
        "no list shows the harness's agent"
    )
    assert not (await environments.list(scope, filters=EnvironmentFilter(), page=page)).data


async def test_the_switch_turns_every_teams_harness_off(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    harness: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    follower = await make_tenant(db_session)
    own = await selfhosted_setup(db_session)
    with monkeypatch.context() as patch:
        patch.setenv(SWITCH, "off")
        env_features.cache_clear()
        for tenant_id in (follower.id, own.tenant_id):
            assert await configured_providers(db_session, tenant_id=tenant_id) == ("anthropic",)
            with pytest.raises(AdmissionDenied):
                await load_turn_setup(
                    db_session,
                    tenant_id,
                    FLASH["id"],
                    agent_id=None,
                    settings=None,
                    now=datetime.now(UTC),
                )
        async with FakeHarness([FLASH]).client() as http:
            await refresh_due_catalogs(
                db_session_factory, http=http, environ=ENVIRON, now=datetime.now(UTC)
            )
        assert harness_status() == "off"
    env_features.cache_clear()
    assert harness == []


async def test_a_teams_own_setup_keeps_its_values_and_a_new_address_reaches_the_others(
    db_session: AsyncSession, harness: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    own = await selfhosted_setup(db_session)
    follower = await make_tenant(db_session)
    monkeypatch.setenv("DAIMON_SELFHOSTED__DEFAULT_MODEL", ASTRA["id"])

    assert await selfhosted_catalog.get_setup(db_session, tenant_id=own.tenant_id) == own
    before = await selfhosted_catalog.get_setup(db_session, tenant_id=follower.id)
    offer = await load_model_offer(db_session, follower.id, settings=None, now=datetime.now(UTC))
    monkeypatch.setenv(HARNESS_URL, "https://moved.example")
    after = await selfhosted_catalog.get_setup(db_session, tenant_id=follower.id)
    assert await selfhosted_catalog.get_setup(db_session, tenant_id=own.tenant_id) == own

    assert before is not None and after is not None and offer.selfhosted is not None
    assert offer.selfhosted.models[0].id == before.default_model == ASTRA["id"]
    assert after.harness_origin == "https://moved.example"
    assert (after.agent_id, after.environment_id != before.environment_id) == (
        before.agent_id,
        True,
    )


@pytest.mark.parametrize(
    ("missing", "status"),
    [(HARNESS_URL, "harness_url_missing"), (DEPLOYMENT_TOKEN, "harness_token_missing")],
)
async def test_half_a_connection_serves_nobody_and_says_which_half(
    db_session: AsyncSession,
    harness: list[str],
    monkeypatch: pytest.MonkeyPatch,
    missing: str,
    status: str,
) -> None:
    tenant = await make_tenant(db_session)
    monkeypatch.delenv(missing)
    assert await configured_providers(db_session, tenant_id=tenant.id) == ("anthropic",)
    assert harness_status() == status


async def test_an_unreachable_harness_shows_in_its_status(
    db_session_factory: async_sessionmaker[AsyncSession], harness: list[str]
) -> None:
    async with FakeHarness([], status=500).client() as http:
        await refresh_due_catalogs(
            db_session_factory,
            http=http,
            environ={DEPLOYMENT_TOKEN: "deployment-token"},
            now=datetime.now(UTC),
        )
    assert harness_status() not in ("ok", "set")
