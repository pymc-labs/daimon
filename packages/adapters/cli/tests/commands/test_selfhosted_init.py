"""`daimon selfhosted init` against a fake harness: safety checks, records, setup and catalog."""

import asyncio
import contextlib
import datetime
import json
import re
import ssl
import uuid
from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from anthropic.types.beta.beta_managed_agents_model_config import BetaManagedAgentsModelConfig
from daimon.adapters.cli.commands import selfhosted
from daimon.adapters.cli.main import app
from daimon.core import selfhosted_models
from daimon.core.defaults.metadata import build_metadata
from daimon.core.defaults.owned import create_owned_record, owned_scope
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.scope import ChannelScopeRef
from daimon.core.selfhosted_models import TOKEN_PREFIX
from daimon.core.stores import (
    agent_backends,
    mux_state,
    scoped_config_write,
    security_audit,
    selfhosted_catalog,
)
from daimon.core.stores.seeded_skills import record_seeded_skill
from daimon.core.stores.selfhosted_resources import SelfHostedAgents, SelfHostedEnvironments
from daimon.core.stores.tenants import background_tenant_ids, set_funding_mode
from daimon.core.turn.admission import AdmissionDenied, admit
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn.runtimes import build_channel_runtime
from daimon.core.turn.selfhosted_records import names_a_record
from daimon.core.turn_hold import RequesterOrg
from daimon.testing.factories import make_tenant
from daimon.testing.turn_fakes import deps_for_pinned_mux
from mux.contracts.ids import ChannelRef, ModelRef, PageRequest, Scope, ThreadRef
from mux.contracts.resources import AgentFilter, AgentSpec, ProviderBinding
from mux.drivers.selfhosted.config import HarnessConfig
from mux.testing.drivers.anthropic.ma import MARouter, list_response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker
from typer.testing import CliRunner

from ..harness import build_cli_runtime

TOKEN_VAR = f"{TOKEN_PREFIX}PRIMARY"
TOKEN = "harness-token-marker-never-print"
FLASH = "openrouter/mistralai/mistral-5-flash"
ASTRA = "openrouter/openai/gpt-6.3-astra"
DB_URL = "postgresql+asyncpg://localhost/test"


def _entry(model_id: str, **price: Any) -> dict[str, Any]:
    return {
        "id": model_id,
        "provider": model_id.split("/")[0],
        "name": model_id,
        "supports": ["tools"],
        "price": {
            "input": "1",
            "output": "2",
            "source": "reported",
            "as_of": "2020-01-01T00:00:00Z",
            **price,
        },
    }


class FakeHarness:
    """Serves `/v0/healthz` and `/v0/models` to a caller holding the token."""

    def __init__(self) -> None:
        self.models = [_entry(FLASH), _entry(ASTRA, input="8", output="40")]
        self.health: dict[str, Any] = {
            "ok": True,
            "protocol": "daimon-harness/0",
            "version": "1",
            "capabilities": [],
        }
        self.calls: list[tuple[str, str]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.calls.append((request.url.path, request.headers.get("authorization", "")))
        if request.headers.get("authorization") != f"Bearer {TOKEN}":
            return httpx.Response(401, json={"error": {"code": "unauthorized"}})
        if request.url.path == "/v0/healthz":
            body = self.health
        else:
            body = {
                "models": self.models,
                "fetched_at": "2026-12-17T00:00:00Z",
                "stale": False,
            }
        return httpx.Response(200, json=body)


@pytest.fixture(autouse=True)
def keyless_install(monkeypatch: pytest.MonkeyPatch) -> None:
    """No provider key on the install, and the shipped defaults to seed from."""
    for variable in (
        "DAIMON_ANTHROPIC__API_KEY",
        "DAIMON_CHANNEL_OPENAI_KEY",
        "DAIMON_CHANNEL_GEMINI_KEY",
    ):
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setenv("DAIMON_DEFAULTS_ROOT", str(Path(__file__).parents[5] / "defaults"))


class Claude:
    """The team's agents at Anthropic, listed through a stand-in for the API."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, sessions: Any) -> None:
        self.names = ["default"]
        self.tenant: uuid.UUID | None = None
        self._monkeypatch = monkeypatch
        self._sessions = sessions

    def _listing(self, _request: httpx.Request, _match: object) -> httpx.Response:
        now = datetime.datetime(2026, 4, 22, tzinfo=datetime.UTC)
        return list_response(
            [
                BetaManagedAgentsAgent(
                    id=f"agent_{name}",
                    type="agent",
                    name=name,
                    model=BetaManagedAgentsModelConfig(id="claude-sonnet-4-6", speed=None),
                    metadata={"daimon_tenant": str(self.tenant), "daimon_name": name},
                    description=None,
                    archived_at=None,
                    created_at=now,
                    updated_at=now,
                    version=1,
                    mcp_servers=[],
                    skills=[],
                    tools=[],
                    system=None,
                ).model_dump(mode="json")
                for name in self.names
            ]
        )

    def activate(self) -> None:
        """The install now holds an Anthropic key."""
        router = MARouter()
        router.add("GET", r"/v1/agents", self._listing)

        @contextlib.asynccontextmanager
        async def runtime(*_args: Any, **_kwargs: Any):
            yield build_cli_runtime(self._sessions, router=router)

        self._monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-ant-offline-marker")
        self._monkeypatch.setattr(selfhosted, "build_runtime", runtime)


@pytest.fixture
def claude(cli_db, monkeypatch: pytest.MonkeyPatch) -> Claude:
    return Claude(monkeypatch, cli_db)


@pytest.fixture
def keyed_install(claude: Claude) -> Claude:
    claude.activate()
    return claude


@pytest.fixture
def harness(monkeypatch: pytest.MonkeyPatch) -> FakeHarness:
    fake = FakeHarness()
    monkeypatch.setenv(TOKEN_VAR, TOKEN)
    monkeypatch.setattr(
        selfhosted,
        "_http_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(fake.handle)),
    )
    return fake


def _args(*extra: str, url: str = "https://harness.example", database_url: str = DB_URL):
    return ["selfhosted", "init", "--harness-url", url, "--database-url", database_url, *extra]


def _plain(text: str) -> str:
    # Typer forces rich styling under CI, which splits option names.
    return re.sub(r"\x1b\[[0-9;]*m", "", text)


@pytest.fixture
def cli_db(db_nullpool_engine, db_clean, monkeypatch):
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    monkeypatch.setattr(selfhosted, "build_engine", lambda url, **kwargs: db_nullpool_engine)
    return sessions


def _seed_tenants(sessions, count: int) -> list[uuid.UUID]:
    async def seed():
        async with sessions.begin() as db:
            return [(await make_tenant(db)).id for _ in range(count)]

    return asyncio.run(seed())


def _teams(sessions):
    async def read():
        async with sessions() as db:
            return list(await db.scalars(background_tenant_ids()))

    return asyncio.run(read())


def _stored(sessions, tenant_id):
    async def read():
        async with sessions() as db:
            setup = await selfhosted_catalog.get_setup(db, tenant_id=tenant_id)
            models = (
                []
                if setup is None
                else await selfhosted_catalog.load_models(
                    db, tenant_id=tenant_id, environment_id=setup.environment_id
                )
            )
            return setup, models

    return asyncio.run(read())


def test_init_stores_setup_and_catalog_and_prints_the_summary(cli_db, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    result = CliRunner().invoke(
        app,
        _args(
            "--default-model", FLASH, "--infrastructure-usd", "0.002", "--reply-limit-usd", "0.75"
        ),
    )
    assert result.exit_code == 0, result.output
    setup, models = _stored(cli_db, tenant)
    assert setup is not None
    assert (setup.harness_origin, setup.auth_ref) == ("https://harness.example", TOKEN_VAR)
    assert (setup.default_model, setup.reply_limit_cents) == (FLASH, 75)
    assert str(setup.infrastructure_usd) == "0.002000"
    assert [m.model_id for m in models] == [FLASH, ASTRA], "the first catalog is stored with it"
    lines = result.stdout.splitlines()
    assert lines[0] == f"team: {tenant}"
    assert lines[1:3] == [f"environment: {setup.environment_id}", f"agent: {setup.agent_id}"]
    assert lines[3:5] == ["models: 2", f"default model: {FLASH}"]
    assert lines[5:] == ["default agents: seeded"], "a keyless tenant needs nothing more"
    assert TOKEN not in result.output, "the token is never printed"
    assert {call[1] for call in harness.calls} == {f"Bearer {TOKEN}"}
    assert [call[0] for call in harness.calls] == ["/v0/healthz", "/v0/models"]


@pytest.mark.parametrize(
    ("public_url", "warned"),
    [
        ("http://localhost:8000/mcp", "outside Docker"),
        ("https://127.0.0.1/mcp", "outside Docker"),
        ("http://daimon.example/mcp", "usable only on a loopback host"),
        ("https://daimon.example/mcp", None),
    ],
)
def test_init_warns_when_the_harness_cannot_use_the_public_url(
    cli_db, harness, monkeypatch, public_url, warned
):
    _seed_tenants(cli_db, 1)
    monkeypatch.setenv("DAIMON_MCP__PUBLIC_URL", public_url)
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 0, result.output
    lines = [line for line in result.stdout.splitlines() if line.startswith("warning:")]
    assert len(lines) == int(warned is not None), result.output
    if warned:
        assert public_url in lines[0] and "https" in lines[0] and warned in lines[0]


def test_init_defaults_to_the_only_tenant_and_the_only_model(cli_db, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    harness.models = [_entry(FLASH)]
    result = CliRunner().invoke(app, _args())
    assert result.exit_code == 0, result.output
    setup, _ = _stored(cli_db, tenant)
    assert setup is not None and setup.default_model == FLASH


def test_init_asks_for_a_default_model_when_the_harness_offers_several(cli_db, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    result = CliRunner().invoke(app, _args())
    assert result.exit_code == 2
    assert "2 models" in _plain(result.output) and "--default-model" in _plain(result.output)
    assert _stored(cli_db, tenant) == (None, []), "nothing is written"


def test_init_refuses_two_or_more_tenants_and_lists_them(cli_db, harness):
    tenants = _seed_tenants(cli_db, 2)
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 2
    assert all(str(tenant) in _plain(result.output) for tenant in tenants)
    assert _stored(cli_db, tenants[0]) == (None, []) and harness.calls == []


def test_init_names_its_team_when_it_logs_the_models_it_skips(cli_db, harness, monkeypatch):
    (tenant,) = _seed_tenants(cli_db, 1)
    harness.models.append(_entry("nobody/unpriced", input="-1"))
    logged: list[dict[str, Any]] = []
    monkeypatch.setattr(
        selfhosted_models.log, "info", lambda event, **fields: logged.append({event: fields})
    )
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 0, result.output
    [skipped] = [each for each in logged if "selfhosted.catalog_items_skipped" in each]
    assert skipped["selfhosted.catalog_items_skipped"]["tenant_id"] == str(tenant)


def test_init_says_that_the_harness_certificate_does_not_verify(cli_db, monkeypatch):
    def unverified(request: httpx.Request) -> httpx.Response:
        error = httpx.ConnectError("certificate verify failed", request=request)
        raise error from ssl.SSLCertVerificationError(1, "self-signed certificate")

    _seed_tenants(cli_db, 1)
    monkeypatch.setenv(TOKEN_VAR, TOKEN)
    monkeypatch.setattr(
        selfhosted,
        "_http_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(unverified)),
    )
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 2
    assert "certificate_unverified" in _plain(result.output)


def test_init_with_no_team_makes_the_local_team_the_cli_uses(cli_db, harness):
    local = derive_tenant_uuid(platform="cli", workspace_id="local")
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 0, result.output
    assert result.stdout.splitlines()[0] == f"team: {local}"
    assert result.stdout.splitlines()[-1] == "default agents: seeded", "no second command needed"
    setup, _ = _stored(cli_db, local)
    assert setup is not None and setup.default_model == FLASH


def test_init_makes_no_team_when_the_harness_is_refused(cli_db, harness):
    result = CliRunner().invoke(app, _args("--default-model", "nobody/none"))
    assert result.exit_code == 2
    local = derive_tenant_uuid(platform="cli", workspace_id="local")
    assert _stored(cli_db, local) == (None, [])
    assert _teams(cli_db) == []


def test_init_says_a_named_team_that_does_not_exist_does_not(cli_db, harness):
    _seed_tenants(cli_db, 1)
    missing = uuid.uuid4()
    result = CliRunner().invoke(app, _args("--default-model", FLASH, "--tenant-id", str(missing)))
    assert result.exit_code == 2
    assert "does not exist" in " ".join(_plain(result.output).replace("│", " ").split())
    assert harness.calls == []


def test_a_rerun_without_model_flags_keeps_the_saved_models(cli_db, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    runner = CliRunner()
    first = runner.invoke(app, _args("--default-model", ASTRA, "--side-call-model", FLASH))
    assert first.exit_code == 0, first.output
    again = runner.invoke(app, _args())
    assert again.exit_code == 0, again.output
    setup, _ = _stored(cli_db, tenant)
    assert setup is not None and (setup.default_model, setup.side_call_model) == (ASTRA, FLASH)


def test_init_names_its_environment_after_the_deployment_default(cli_db, harness, monkeypatch):
    from daimon.core.scope import DeploymentDefault

    (tenant,) = _seed_tenants(cli_db, 1)
    monkeypatch.setattr(
        selfhosted,
        "parse_deployment_default",
        lambda root: DeploymentDefault(environment_name="primary"),
    )
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 0, result.output
    setup, _ = _stored(cli_db, tenant)
    scope = Scope(
        tenant_id=str(tenant),
        account_id="operator",
        principal_id="cli",
        authorization_id="cli-deployment-operator",
    )
    found = asyncio.run(SelfHostedEnvironments(cli_db).resolve(scope, "primary"))
    assert setup is not None and str(found.ref.id) == str(setup.environment_id)


def test_init_refuses_a_default_model_the_harness_does_not_offer(cli_db, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    result = CliRunner().invoke(app, _args("--default-model", "openrouter/none/missing"))
    assert result.exit_code == 2
    assert _stored(cli_db, tenant) == (None, []), "no record or row is written"


def test_init_reports_an_invalid_database_timeout_from_dotenv(monkeypatch, harness, tmp_path):
    toggle = "DAIMON_DATABASE__APPLY_ROLE_TIMEOUTS"
    monkeypatch.delenv(toggle, raising=False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text(f"{toggle}=invalid\n")
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 2 and toggle in _plain(result.output)
    assert "--database-url" not in _plain(result.output)
    assert harness.calls == []


def test_init_refuses_an_unset_token_before_reaching_the_harness(monkeypatch, harness):
    monkeypatch.delenv(TOKEN_VAR)
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 2 and TOKEN_VAR in _plain(result.output)
    assert harness.calls == []


def test_init_refuses_a_token_variable_outside_the_reserved_names(monkeypatch, harness):
    monkeypatch.setenv("HOME_SECRET", TOKEN)
    result = CliRunner().invoke(app, _args("--auth-ref", "HOME_SECRET"))
    assert result.exit_code == 2 and harness.calls == []


@pytest.mark.parametrize(
    ("url", "extra", "accepted"),
    [
        ("https://harness.example", [], True),
        ("http://localhost:8080", [], True),
        ("http://127.0.0.1:8080", [], True),
        ("http://harness:8080", ["--allow-insecure-http"], True),
        ("http://10.1.2.3:8080", ["--allow-insecure-http"], True),
        ("http://harness.example", [], False),
        ("http://harness:8080", [], False),
        ("http://harness.example", ["--allow-insecure-http"], False),
        ("http://10.1.2.3:8080", [], False),
        ("ftp://harness.example", [], False),
    ],
)
def test_init_requires_https_except_loopback_and_explicit_private_hosts(
    cli_db, harness, url, extra, accepted
):
    (tenant,) = _seed_tenants(cli_db, 1)
    result = CliRunner().invoke(app, _args("--default-model", FLASH, *extra, url=url))
    assert (result.exit_code == 0) is accepted, result.output
    assert (_stored(cli_db, tenant)[0] is not None) is accepted
    assert bool(harness.calls) is accepted, "a refused address is never contacted"


def test_init_repeats_in_place_and_follows_a_changed_default(cli_db, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    runner = CliRunner()
    first = runner.invoke(app, _args("--default-model", FLASH, "--reply-limit-usd", "0.75"))
    again = runner.invoke(app, _args("--default-model", FLASH))
    assert again.exit_code == 0 and again.stdout == first.stdout, "a repeat changes no id"
    setup, _ = _stored(cli_db, tenant)
    assert setup is not None and setup.reply_limit_cents == 75, "an unset flag keeps its value"
    harness.models = [_entry(ASTRA, input="8", output="40")]
    moved = runner.invoke(app, _args("--default-model", ASTRA, "--side-call-model", ASTRA))
    assert moved.exit_code == 0, moved.output
    setup, models = _stored(cli_db, tenant)
    assert setup is not None
    assert (setup.default_model, setup.side_call_model) == (ASTRA, ASTRA)
    assert [m.model_id for m in models] == [ASTRA], "the catalog is replaced whole"

    async def agent_model():
        scope = Scope(
            tenant_id=str(tenant),
            account_id="operator",
            principal_id="cli",
            authorization_id="cli-deployment-operator",
        )
        return (await SelfHostedAgents(cli_db).resolve(scope, setup.agent_id)).spec.model.id

    assert asyncio.run(agent_model()) == ASTRA, "the agent record follows the default"


def test_init_notes_a_provider_list_that_leaves_selfhosted_out(cli_db, harness):
    from daimon.core.stores.access_policy import set_access_policy

    (tenant,) = _seed_tenants(cli_db, 1)

    async def restrict():
        from daimon.core.access_policy import TenantAccessPolicy

        async with cli_db.begin() as db:
            await set_access_policy(
                db,
                tenant_id=tenant,
                policy=TenantAccessPolicy.model_validate({"enabled_backends": ["anthropic"]}),
            )

    asyncio.run(restrict())
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 0, result.output
    assert "to do: An admin must add selfhosted" in result.stdout


def _agent_backend(sessions, tenant_id, agent_id):
    async def read():
        async with sessions() as db:
            return await agent_backends.current(
                db, tenant_id, derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
            )

    return asyncio.run(read())


def _unpin(sessions) -> None:
    """What a keyed team's old run left: a record nothing says where to run."""

    async def unpin():
        async with sessions.begin() as db:
            await db.execute(text("DELETE FROM agent_backend_revision"))

    asyncio.run(unpin())


def _records(sessions, tenant_id):
    async def read():
        scope = Scope(
            tenant_id=str(tenant_id),
            account_id="operator",
            principal_id="cli",
            authorization_id="cli-deployment-operator",
        )
        page = await SelfHostedAgents(sessions).list(
            scope, filters=AgentFilter(include_archived=True), page=PageRequest(limit=1000)
        )
        return sorted(agent.spec.name for agent in page.data)

    return asyncio.run(read())


def _audited(sessions, tenant_id):
    async def read():
        async with sessions() as db:
            return await security_audit.list_events(
                db, tenant_id=tenant_id, tool_name="agent_backend"
            )

    return asyncio.run(read())


def _pin_to_openai(sessions, tenant_id) -> None:
    """A backend revision for an agent the team runs on OpenAI."""

    async def put():
        async with sessions.begin() as db:
            await agent_backends.put_revision(
                db,
                tenant_id=tenant_id,
                agent_id=uuid.uuid4(),
                local=1,
                backend="openai",
                digest="d",
                previous_local=None,
                agent_name="research",
                preview_digest="d",
            )

    asyncio.run(put())


def _research_on_openai(sessions, tenant_id) -> str:
    """An agent record that runs on another provider, for `--agent` to move."""
    record = AgentSpec(
        name="research",
        model=ModelRef(provider="openai", id="gpt-6.1-sol"),
        metadata=build_metadata(tenant_id=tenant_id, name="research", managed=False),
    )

    async def create():
        created = await create_owned_record(
            sessions, record, scope=owned_scope(tenant_id, None), tenant_id=tenant_id
        )
        return created.id

    return asyncio.run(create())


def test_init_on_a_keyless_tenant_runs_its_agent_on_the_harness_and_seeds_once(cli_db, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    runner = CliRunner()
    first = runner.invoke(app, _args("--default-model", FLASH))
    assert first.exit_code == 0, first.output
    setup, _ = _stored(cli_db, tenant)
    assert setup is not None
    revision = _agent_backend(cli_db, tenant, setup.agent_id)
    assert (revision.backend, revision.model) == ("selfhosted", FLASH), (
        "the first message runs here"
    )
    assert _records(cli_db, tenant) == ["default"], "the seeded default is the setup's own agent"
    again = runner.invoke(app, _args("--default-model", FLASH))
    assert again.exit_code == 0 and again.stdout == first.stdout
    assert _records(cli_db, tenant) == ["default"]


def test_init_seeds_the_defaults_with_the_reserved_door_names(cli_db, harness, monkeypatch):
    """Seeding refuses a default connection under a reserved door name, as `defaults apply`."""
    door = {
        "name": "receiver-a",
        "audience": "receiver-a",
        "issuer": "example",
        "url": "https://receiver.example/mcp",
        "agents": ["example-agent"],
        "workspaces": ["discord:example"],
        "door": {"tools": [["summary", "read"]]},
    }
    monkeypatch.setenv("DAIMON_MCP_IDENTITY__SERVERS", json.dumps([door]))
    seen: list[frozenset[str]] = []
    real = selfhosted.reconcile_tenant_defaults

    async def spy(*args: Any, **kwargs: Any) -> Any:
        seen.append(kwargs["settings"].mcp_identity.door_names)
        return await real(*args, **kwargs)

    monkeypatch.setattr(selfhosted, "reconcile_tenant_defaults", spy)
    _seed_tenants(cli_db, 1)
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 0, result.output
    assert seen == [frozenset({"receiver-a"})]


def _answers(sessions, tenant_id, name: str) -> bool:
    """Whether a Daimon record takes a mention of `name`: what admission asks on a keyed install."""
    scope = Scope(
        tenant_id=str(tenant_id),
        account_id="operator",
        principal_id="cli",
        authorization_id="turn-admission",
    )
    return asyncio.run(names_a_record(sessions, scope, name))


def _admitted_backend(sessions, tenant_id, name: str) -> tuple[str, str | None] | None:
    """Where a message in a channel set to the agent `name` runs, by the real admission."""

    class NoAnthropic:
        def __getattr__(self, attribute: str) -> object:
            raise AssertionError(f"Anthropic access: {attribute}")

    async def ask():
        async with sessions.begin() as db:
            await set_funding_mode(db, tenant_id=tenant_id, funding_mode="operator_funded")
            await scoped_config_write.set_fields(
                db,
                scope=ChannelScopeRef(tenant_id=tenant_id, channel_id="room"),
                tenant_id=tenant_id,
                agent_name=name,
                environment_name="default",
            )
        admission = await admit(
            replace(
                deps_for_pinned_mux(NoAnthropic(), sessions),
                channel_backends=True,
                agent_backends=True,
                turn_runtime_factory=build_channel_runtime,
            ),
            origin="chat",
            tenant_id=tenant_id,
            requester_org=RequesterOrg.HOST,
            platform="discord",
            external_user_id="caller",
            channel_id="room",
            now=datetime.datetime.now(datetime.UTC),
        )
        await drain_outcomes()
        revision = admission.backend_revision
        return None if revision is None else (revision.backend, revision.model)

    with pytest.MonkeyPatch.context() as env:
        # The self-hosted runtime reads the deployment's settings, which need a database.
        env.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://unused/unused")
        return asyncio.run(ask())


def test_init_on_a_keyed_team_leaves_its_own_default_agent_answering(
    cli_db, harness, keyed_install
):
    (tenant,) = _seed_tenants(cli_db, 1)
    keyed_install.tenant = tenant
    runner = CliRunner()
    result = runner.invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 0, result.output
    setup, _ = _stored(cli_db, tenant)
    assert setup is not None
    assert result.stdout.splitlines()[5:] == [
        "to do: Agent self-hosted runs on these models; the team's other agents are "
        "unchanged. Rerun with --agent <name> to move one, or switch one in the app."
    ]
    assert _records(cli_db, tenant) == ["self-hosted"]
    assert not _answers(cli_db, tenant, "default"), "a mention of default still reaches Claude"
    assert _answers(cli_db, tenant, "self-hosted")
    assert _admitted_backend(cli_db, tenant, "self-hosted") == ("selfhosted", FLASH)
    again = runner.invoke(app, _args("--default-model", FLASH))
    assert again.exit_code == 0 and again.stdout == result.stdout, "a rerun keeps its record"
    assert _records(cli_db, tenant) == ["self-hosted"]


@pytest.mark.parametrize("keyed", [False, True])
def test_a_rerun_moves_its_agent_to_the_new_default_unless_somebody_chose_its_model(
    cli_db, harness, request, keyed
):
    (tenant,) = _seed_tenants(cli_db, 1)
    if keyed:
        request.getfixturevalue("keyed_install").tenant = tenant
    name, runner = "self-hosted" if keyed else "default", CliRunner()
    runner.invoke(app, _args("--default-model", FLASH))
    moved = runner.invoke(app, _args("--default-model", ASTRA))
    assert moved.exit_code == 0 and "somebody chose" not in moved.stdout, moved.output
    if keyed:
        assert _admitted_backend(cli_db, tenant, name) == ("selfhosted", ASTRA)

    setup, _ = _stored(cli_db, tenant)
    assert setup is not None
    current = _agent_backend(cli_db, tenant, setup.agent_id)
    assert current is not None and (current.local, current.model) == (2, ASTRA)

    async def choose():
        async with cli_db.begin() as db:
            await agent_backends.put_revision(
                db,
                tenant_id=tenant,
                agent_id=current.agent_id,
                local=3,
                backend="selfhosted",
                model=ASTRA,
                digest="a" * 64,
                previous_local=2,
                agent_name=name,
                preview_digest="b" * 64,
            )

    asyncio.run(choose())
    kept = runner.invoke(app, _args("--default-model", FLASH))
    assert kept.exit_code == 0, kept.output
    assert f"Agent {name} keeps the model somebody chose for it" in kept.stdout
    chosen = _agent_backend(cli_db, tenant, setup.agent_id)
    assert chosen is not None and (chosen.local, chosen.model) == (3, ASTRA)


def test_a_rerun_repairs_an_agent_an_earlier_run_left_nowhere_to_run(
    cli_db, harness, keyed_install
):
    (tenant,) = _seed_tenants(cli_db, 1)
    keyed_install.tenant = tenant
    runner = CliRunner()
    assert runner.invoke(app, _args("--default-model", FLASH)).exit_code == 0
    _unpin(cli_db)
    with pytest.raises(AdmissionDenied):
        _admitted_backend(cli_db, tenant, "self-hosted")
    assert runner.invoke(app, _args()).exit_code == 0
    assert _admitted_backend(cli_db, tenant, "self-hosted") == ("selfhosted", FLASH)


@pytest.mark.parametrize("taken", ["default", "daimon", "research"])
def test_init_refuses_a_name_another_agent_of_a_keyed_team_holds(
    taken, cli_db, harness, keyed_install
):
    (tenant,) = _seed_tenants(cli_db, 1)
    keyed_install.tenant = tenant
    keyed_install.names = ["default", "research"]
    result = CliRunner().invoke(app, _args("--default-model", FLASH, "--name", taken))
    assert result.exit_code != 0
    assert f"already has an agent named {taken}" in _plain(result.output)
    assert _stored(cli_db, tenant)[0] is None and _records(cli_db, tenant) == []


def test_init_refuses_the_default_record_name_when_a_keyed_team_uses_it(
    cli_db, harness, keyed_install
):
    (tenant,) = _seed_tenants(cli_db, 1)
    keyed_install.tenant = tenant
    keyed_install.names = ["default", "self-hosted"]
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code != 0 and "already has an agent named self-hosted" in _plain(
        result.output
    )
    assert _records(cli_db, tenant) == []


def test_init_repairs_a_default_record_an_earlier_run_left_on_a_keyed_team(cli_db, harness, claude):
    (tenant,) = _seed_tenants(cli_db, 1)
    claude.tenant = tenant
    runner = CliRunner()
    assert runner.invoke(app, _args("--default-model", FLASH)).exit_code == 0

    _unpin(cli_db)
    assert _answers(cli_db, tenant, "default")
    claude.activate()
    result = runner.invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 0, result.output
    assert "renamed agent: default to self-hosted" in result.stdout
    assert _admitted_backend(cli_db, tenant, "self-hosted") == ("selfhosted", FLASH)
    assert _records(cli_db, tenant) == ["self-hosted"]
    assert not _answers(cli_db, tenant, "default")


def test_init_refuses_to_rename_its_record_to_another_agents_reader_name(cli_db, harness, claude):
    (tenant,) = _seed_tenants(cli_db, 1)
    claude.tenant = tenant
    claude.names = ["default", "research"]
    runner = CliRunner()
    assert runner.invoke(app, _args("--default-model", FLASH)).exit_code == 0
    _unpin(cli_db)
    claude.activate()
    result = runner.invoke(app, _args("--name", "research-reader"))
    assert result.exit_code == 2
    assert "The name research-reader is kept" in " ".join(_plain(result.output).split())
    assert _records(cli_db, tenant) == ["default"], "nothing was renamed"


def _defaults_on_claude(sessions, tenant_id) -> None:
    """What giving a team its default agents on Claude leaves here, before anyone uses one."""

    async def put():
        async with sessions.begin() as db:
            await record_seeded_skill(
                db, tenant_id=tenant_id, name="open-pdf", content_hash="h", anthropic_id="skill_1"
            )

    asyncio.run(put())


def _ran_on_claude(sessions, tenant_id) -> None:
    async def put():
        async with sessions.begin() as db:
            await mux_state.put_binding(
                db,
                ProviderBinding(
                    id="binding",
                    thread=ThreadRef(
                        channel=ChannelRef(
                            tenant_id=str(tenant_id), platform="discord", channel_id="room"
                        ),
                        thread_id="thread",
                    ),
                    provider="anthropic",
                    profile="anthropic.managed_agents",
                    generation=1,
                    config_revision=0,
                    native_refs={"session": "session"},
                ),
                expected_generation=0,
            )

    asyncio.run(put())


@pytest.mark.parametrize(
    "signs", [_research_on_openai, _pin_to_openai, _defaults_on_claude, _ran_on_claude]
)
def test_init_sees_a_teams_agents_on_another_provider_without_a_key_here(signs, cli_db, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    signs(cli_db, tenant)
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 0, result.output
    assert "default agents: seeded" not in result.stdout
    assert "to do: The default agents were not seeded" in result.stdout
    assert "self-hosted" in _records(cli_db, tenant)
    assert not _answers(cli_db, tenant, "default")


def test_init_moves_each_named_agent_through_the_audited_switch(cli_db, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    _research_on_openai(cli_db, tenant)
    result = CliRunner().invoke(
        app, _args("--default-model", FLASH, "--agent", "research", "--agent", "research")
    )
    assert result.exit_code == 0, result.output
    assert "moved to self-hosted: research\n" in result.stdout, "a repeated name moves once"
    events = _audited(cli_db, tenant)
    assert [e.operation for e in events] == ["set"] and events[0].outcome == "allowed"

    async def moved():
        async with cli_db() as db:
            rows = await agent_backends.current_by_name(db, tenant_id=tenant, agent_name="research")
            return rows

    revision = asyncio.run(moved())
    assert (revision.backend, revision.model) == ("selfhosted", FLASH)


def test_init_reports_an_agent_it_cannot_move_and_keeps_the_rest(cli_db, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    result = CliRunner().invoke(app, _args("--default-model", FLASH, "--agent", "ghost"))
    assert result.exit_code == 1
    assert "to do: Move ghost yourself: daimon agents backend set ghost selfhosted" in result.stdout
    setup, models = _stored(cli_db, tenant)
    assert setup is not None and len(models) == 2, "the setup stands"


def test_init_does_not_move_agents_while_the_provider_list_leaves_selfhosted_out(cli_db, harness):
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy

    (tenant,) = _seed_tenants(cli_db, 1)

    async def restrict():
        async with cli_db.begin() as db:
            await set_access_policy(
                db,
                tenant_id=tenant,
                policy=TenantAccessPolicy.model_validate({"enabled_backends": ["anthropic"]}),
            )

    asyncio.run(restrict())
    _research_on_openai(cli_db, tenant)
    result = CliRunner().invoke(app, _args("--default-model", FLASH, "--agent", "research"))
    assert result.exit_code == 1
    assert "to do: An admin must add selfhosted" in result.stdout
    assert "to do: Move research yourself" in result.stdout
    assert _audited(cli_db, tenant) == [], "nothing was switched"


@pytest.mark.parametrize(
    "flag",
    ["--auth-mode", "--transport", "--agent-name", "--project-endpoint", "--environment-name"],
)
def test_init_no_longer_takes_the_flags_that_could_only_refuse(flag, harness):
    result = CliRunner().invoke(app, _args(flag, "x"))
    assert result.exit_code == 2 and "No such option" in _plain(result.output)


def test_init_refuses_an_unset_token_before_writing_anything(cli_db, monkeypatch, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    monkeypatch.delenv(TOKEN_VAR)
    result = CliRunner().invoke(app, _args("--default-model", FLASH, "--agent", "default"))
    assert result.exit_code == 2 and TOKEN_VAR in _plain(result.output)
    assert harness.calls == [] and _stored(cli_db, tenant) == (None, [])
    assert _records(cli_db, tenant) == [], "no record was made"


def test_init_refuses_a_health_answer_that_is_not_a_harness(cli_db, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    harness.health = {"ok": True}
    result = CliRunner().invoke(app, _args("--default-model", FLASH))
    assert result.exit_code == 2 and "unusable" in _plain(result.output)
    assert _stored(cli_db, tenant) == (None, []) and _records(cli_db, tenant) == []


def test_init_leaves_no_rows_of_a_replaced_environment_and_none_of_another_tenant(cli_db, harness):
    first, other = _seed_tenants(cli_db, 2)
    runner = CliRunner()
    assert (
        runner.invoke(
            app,
            _args(
                "--default-model",
                FLASH,
                "--agent",
                "default",
                "--reply-limit-usd",
                "0.75",
                "--tenant-id",
                str(other),
            ),
        ).exit_code
        == 0
    )
    before = _stored(cli_db, other), _audited(cli_db, other), _records(cli_db, other)

    one = runner.invoke(app, _args("--default-model", FLASH, "--tenant-id", str(first)))
    assert one.exit_code == 0, one.output
    old, _ = _stored(cli_db, first)
    assert old is not None and old.reply_limit_cents == 50, "the other tenant's limit is not read"

    async def archive_environment():
        environments = SelfHostedEnvironments(cli_db)
        scope = owned_scope(first, None)
        record = await environments.retrieve(
            scope, (await environments.resolve(scope, "default")).ref
        )
        await environments.archive(scope, record.ref, key="archive")

    asyncio.run(archive_environment())
    harness.models = [_entry(ASTRA, input="8", output="40")]
    two = runner.invoke(app, _args("--default-model", ASTRA, "--tenant-id", str(first)))
    assert two.exit_code == 0, two.output
    setup, models = _stored(cli_db, first)
    assert setup is not None and setup.environment_id != old.environment_id
    assert [m.model_id for m in models] == [ASTRA]

    async def left_over():
        async with cli_db() as db:
            return await selfhosted_catalog.load_models(
                db, tenant_id=first, environment_id=old.environment_id
            )

    assert asyncio.run(left_over()) == [], "the replaced environment's rows are gone"
    assert (_stored(cli_db, other), _audited(cli_db, other), _records(cli_db, other)) == before, (
        "the other tenant's setup, catalog, records and audit trail are untouched"
    )


@pytest.mark.parametrize("option", ["--auth-ref", "--harness-url"])
def test_init_invalid_config_does_not_echo_credentials(option, harness):
    secret = "sk-secret-marker-never-print"
    args = (
        _args("--auth-ref", secret)
        if option == "--auth-ref"
        else _args(url=f"https://user:{secret}@harness.example")
    )
    result = CliRunner().invoke(app, args)
    assert result.exit_code == 2
    assert "Invalid harness configuration" in result.output
    assert secret not in result.output and result.stdout == ""


@pytest.mark.parametrize(
    "database_url",
    [
        "postgresql+asyncpg://user:DbPasswordMarker927",
        "://user:DbPasswordMarker927@host/database",
        "postgresql+asyncpg://user:DbPasswordMarker927@host:invalid/database",
        "unsupported+asyncpg://user:DbPasswordMarker927@host/database",
    ],
)
def test_main_invalid_database_url_never_echoes_password(
    monkeypatch, capsys, harness, database_url
):
    from daimon.adapters.cli.main import main

    monkeypatch.setattr(
        "sys.argv", ["daimon", *_args("--tenant-id", str(uuid.uuid4()), database_url=database_url)]
    )
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2
    output = capsys.readouterr()
    assert output.out == ""
    assert "database configuration invalid (scheme/host/port check)" in output.err
    assert "DbPasswordMarker927" not in output.err and "Traceback" not in output.err


@pytest.mark.parametrize("error_type", [RuntimeError, TypeError, OSError])
def test_cli_unexpected_failures_do_not_echo_input(monkeypatch, capsys, harness, error_type):
    from daimon.adapters.cli.main import main

    async def fail(*args, **kwargs):
        raise error_type("DbPasswordMarker927")

    monkeypatch.setattr(selfhosted.selfhosted_catalog, "get_setup", fail)
    monkeypatch.setattr(
        "sys.argv",
        [
            "daimon",
            *_args(
                "--tenant-id",
                str(uuid.uuid4()),
                database_url="postgresql+asyncpg://user:DbPasswordMarker927@host/database",
            ),
        ],
    )
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2
    output = capsys.readouterr()
    assert output.out == "" and "Initialization failed" in output.err
    assert "DbPasswordMarker927" not in output.err and "Traceback" not in output.err


async def test_init_when_an_install_named_its_agent_daimon_then_default_reuses_it(
    db_session, db_session_factory
):
    tenant = await make_tenant(db_session)
    await db_session.commit()
    kwargs = dict(
        tenant_id=tenant.id,
        model=FLASH,
        system="Help.",
        environment_name="default",
        harness=HarnessConfig(harness_url="http://localhost:8080", auth_ref=TOKEN_VAR),
    )
    before = await selfhosted.initialize(db_session_factory, name="daimon", **kwargs)
    after = await selfhosted.initialize(db_session_factory, name="default", **kwargs)
    assert after == before, "a re-run with the built-in name keeps the install's agent"


async def test_init_updates_matching_records_in_place(db_session, db_session_factory):
    tenant = await make_tenant(db_session)
    await db_session.commit()
    kwargs = dict(
        tenant_id=tenant.id,
        name="daimon",
        model=FLASH,
        system="Help.",
        environment_name="default",
        harness=HarnessConfig(harness_url="http://localhost:8080", auth_ref=TOKEN_VAR),
    )
    first = await selfhosted.initialize(db_session_factory, **kwargs)
    assert await selfhosted.initialize(db_session_factory, **kwargs) == first
    assert first[0].startswith("sh_agent_") and first[1].startswith("sh_env_")
    moved = {
        **kwargs,
        "model": ASTRA,
        "system": "Other.",
        "harness": HarnessConfig(harness_url="https://harness.example", auth_ref=TOKEN_VAR),
    }
    assert await selfhosted.initialize(db_session_factory, **moved) == first
    scope = Scope(
        tenant_id=str(tenant.id),
        account_id="operator",
        principal_id="cli",
        authorization_id="cli-deployment-operator",
    )
    agent = await SelfHostedAgents(db_session_factory).resolve(scope, first[0])
    assert (agent.spec.model.id, agent.spec.system) == (ASTRA, "Other.")
    environments = selfhosted.SelfHostedEnvironments(db_session_factory)
    stored = (await environments.resolve(scope, first[1])).spec.native_config
    assert stored is not None
    assert json.loads(json.dumps(dict(stored.value)))["harness_url"] == "https://harness.example"


async def test_init_can_replace_archived_and_deleted_names(db_session, db_session_factory):
    tenant = await make_tenant(db_session)
    await db_session.commit()
    kwargs = dict(
        tenant_id=tenant.id,
        name="daimon",
        model=FLASH,
        system=None,
        environment_name="default",
        harness=HarnessConfig(harness_url="https://harness.example", auth_ref=TOKEN_VAR),
    )
    first = await selfhosted.initialize(db_session_factory, **kwargs)
    scope = Scope(
        tenant_id=str(tenant.id),
        account_id="operator",
        principal_id="cli",
        authorization_id="cli-deployment-operator",
    )
    agents = SelfHostedAgents(db_session_factory)
    agent = await agents.resolve(scope, first[0])
    await agents.archive(scope, agent.ref, key="archive")
    second = await selfhosted.initialize(db_session_factory, **kwargs)
    assert second[0] != first[0] and second[1] == first[1]
    assert await selfhosted.initialize(db_session_factory, **kwargs) == second
    agent = await agents.resolve(scope, second[0])
    await agents.delete(scope, agent.ref, key="delete")
    third = await selfhosted.initialize(db_session_factory, **kwargs)
    assert third[0] not in (first[0], second[0]) and third[1] == first[1]
