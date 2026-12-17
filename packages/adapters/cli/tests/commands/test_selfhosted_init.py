"""`daimon selfhosted init` against a fake harness: safety checks, records, setup and catalog."""

import asyncio
import json
import re
import uuid
from typing import Any

import httpx
import pytest
from daimon.adapters.cli.commands import selfhosted
from daimon.adapters.cli.main import app
from daimon.core.selfhosted_models import TOKEN_PREFIX
from daimon.core.stores import selfhosted_catalog
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.factories import make_tenant
from mux.contracts.ids import Scope
from mux.drivers.selfhosted.config import HarnessConfig
from sqlalchemy.ext.asyncio import async_sessionmaker
from typer.testing import CliRunner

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
        self.calls: list[tuple[str, str]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.calls.append((request.url.path, request.headers.get("authorization", "")))
        if request.headers.get("authorization") != f"Bearer {TOKEN}":
            return httpx.Response(401, json={"error": {"code": "unauthorized"}})
        if request.url.path == "/v0/healthz":
            body = {"ok": True, "protocol": "daimon-harness/0", "version": "1", "capabilities": []}
        else:
            body = {
                "models": self.models,
                "fetched_at": "2026-12-17T00:00:00Z",
                "stale": False,
            }
        return httpx.Response(200, json=body)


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
    monkeypatch.setattr(selfhosted, "build_engine", lambda url: db_nullpool_engine)
    return sessions


def _seed_tenants(sessions, count: int) -> list[uuid.UUID]:
    async def seed():
        async with sessions.begin() as db:
            return [(await make_tenant(db)).id for _ in range(count)]

    return asyncio.run(seed())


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
    assert lines[0] == f"tenant: {tenant}"
    assert lines[1:3] == [f"environment: {setup.environment_id}", f"agent: {setup.agent_id}"]
    assert lines[3:5] == ["models: 2", f"default model: {FLASH}"]
    assert TOKEN not in result.output, "the token is never printed"
    assert {call[1] for call in harness.calls} == {f"Bearer {TOKEN}"}
    assert [call[0] for call in harness.calls] == ["/v0/healthz", "/v0/models"]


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


def test_init_refuses_a_default_model_the_harness_does_not_offer(cli_db, harness):
    (tenant,) = _seed_tenants(cli_db, 1)
    result = CliRunner().invoke(app, _args("--default-model", "openrouter/none/missing"))
    assert result.exit_code == 2
    assert _stored(cli_db, tenant) == (None, []), "no record or row is written"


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
    assert "admin must add it" in result.stdout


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
