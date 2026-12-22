"""A reserved receiver has one signed entrance and no ordinary relay authority."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import Any

import httpx
import jwt
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsMCPServerURLDefinition
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon.adapters.mcp import identity_relay
from daimon.adapters.mcp.identity_relay import (
    RELAY_METHODS,
    RELAY_ROUTE,
    build_identity_relay_route,
    known_servers,
)
from daimon.adapters.mcp.middleware.door_refusal import DoorRefusalMiddleware
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import McpIdentitySettings, Settings, SignedIdentityServer
from daimon.core.mcp_identity import IdentitySigner, encode_seed, generate_signing_key
from daimon.core.scope import DeploymentDefault
from daimon.testing.ma_models import ma_agent
from daimon_door import Door, MemorySpentIds, Refused, key_id
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Mount, Route


def _settings(*, mixed: bool = False, with_signer: bool = False, eligible: bool = True) -> Settings:
    door = {
        "name": "orchard-ledger",
        "url": "https://orchard.example/mcp",
        "issuer": "daimon",
        "audience": "orchard-ledger",
        "workspaces": ["discord:1"],
        "agents": ["example-agent"] if eligible else [],
        "channel_scoped": False,
        "door": {"tools": [["summary", "read"]]},
    }
    ordinary = (
        [
            {
                "name": "billing",
                "url": "https://billing.example/mcp",
                "auth": "bearer",
                "workspaces": ["discord:1"],
                "agents": ["Billing"],
            }
        ]
        if mixed
        else []
    )
    signer_settings = {"signing_key": encode_seed(generate_signing_key())} if with_signer else {}
    return Settings.model_validate(
        {
            **({"discord": {"bot_token": "example"}} if with_signer else {}),
            "database": {"url": "postgresql+asyncpg://example:example@localhost/example"},
            "mcp": {
                "public_url": "https://app.example/mcp",
                **({"jwt_secret": "x" * 32} if with_signer else {}),
            },
            "mcp_identity": McpIdentitySettings.model_validate(
                {
                    "servers": [*ordinary, door],
                    **signer_settings,
                    "bearers": {"billing": SecretStr("synthetic-bearer")} if mixed else {},
                }
            ),
        }
    )


def test_stale_signer_cannot_be_injected_into_a_door_runtime(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings()
    signer = IdentitySigner(generate_signing_key(), door_names=frozenset())
    assert settings.mcp_identity.door_names == frozenset({"orchard-ledger"})
    assert signer.door_names == frozenset()
    with pytest.raises(ValueError, match="identity signer belongs to different settings"):
        McpRuntime(
            session_factory=sessionmaker,
            client=AsyncAnthropic(api_key="synthetic"),
            settings=settings,
            deployment_default=DeploymentDefault(),
            identity_signer=signer,
        )


@pytest.mark.parametrize("mixed", [False, True])
def test_app_constructs_clients_for_ordinary_entries_only(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    mixed: bool,
) -> None:
    selected: list[tuple[str, ...]] = []

    def clients(servers: Sequence[SignedIdentityServer]) -> dict[str, httpx.AsyncClient]:
        selected.append(tuple(server.name for server in servers))
        return {}

    monkeypatch.setattr(identity_relay, "build_relay_clients", clients)
    create_mcp_app(
        settings=_settings(mixed=mixed),
        sessionmaker=sessionmaker,
        auth=StaticTokenVerifier(tokens={}),
    )
    assert selected == ([("billing",)] if mixed else [])


@pytest.mark.parametrize(("mixed", "with_signer"), [(False, False), (True, True)])
@pytest.mark.parametrize("prefix", ["", "/prefix", "/mcp-identity"])
async def test_only_the_exact_reserved_post_reaches_the_reader(
    sessionmaker: async_sessionmaker[AsyncSession],
    mixed: bool,
    prefix: str,
    with_signer: bool,
) -> None:
    effects: list[str] = []

    class CountedSessions:
        armed = False

        def __getattr__(self, name: str) -> object:
            return getattr(sessionmaker, name)

        def __call__(self, *args: object, **kwargs: object) -> object:
            if self.armed:
                effects.append("sql")
                raise AssertionError("the reserved route opened SQL")
            return sessionmaker(*args, **kwargs)

        def begin(self) -> object:
            if self.armed:
                effects.append("sql")
                raise AssertionError("the reserved route began SQL")
            return sessionmaker.begin()

    class SealedVerifier(StaticTokenVerifier):
        async def verify_token(self, token: str) -> None:
            effects.append("token")
            raise AssertionError("the ordinary verifier read a bearer")

    counted_sessions = CountedSessions()
    app = create_mcp_app(
        settings=_settings(mixed=mixed, with_signer=with_signer),
        sessionmaker=counted_sessions,  # type: ignore[arg-type]
        auth=SealedVerifier(tokens={}),
    )
    counted_sessions.armed = True
    assert [route.path for route in app.routes if "mcp-identity" in getattr(route, "path", "")] == [
        RELAY_ROUTE
    ], "no personal entrance is served"
    mounted = Starlette(routes=[Mount(prefix, app=app)]) if prefix else app

    async def sealed(
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        async def counted_receive() -> dict[str, Any]:
            effects.append("body")
            raise AssertionError("the reserved route read the request body")

        await mounted(scope, counted_receive, send)

    path = prefix + "/mcp-identity/orchard-ledger"
    stale = {"authorization": "Bearer stale"}
    closed = (503, b"", None)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=sealed), base_url="https://app.example"
    ) as client:

        async def answer(method: str, target: str, headers: dict[str, str]) -> object:
            response = await client.request(method, target, content=b"not json?", headers=headers)
            assert not {"location", "retry-after", "www-authenticate"} & set(response.headers)
            return response.status_code, response.content, response.headers.get("allow")

        # Without a stored bearer the reader refuses before it touches the body or the database.
        assert await answer("POST", path, {}) == ((401, b"", None) if with_signer else closed)
        for method in ("GET", "DELETE"):
            expected = (405, b"", "POST") if with_signer else closed
            assert await answer(method, path, stale) == expected, method
        for method in ("HEAD", "OPTIONS", "PUT", "PATCH"):
            assert await answer(method, path, stale) == closed, method
        for other in (path + "/", path + "?probe=1", path.replace("orchard", "%6Frchard")):
            for method in ("GET", "POST", "DELETE", "HEAD", "OPTIONS", "PUT", "PATCH"):
                assert await answer(method, other, stale) == closed, (method, other)
        if mixed:
            assert await answer("POST", prefix + "/mcp-identity/billing", {}) == (401, b"", None)
    assert effects == []


async def test_an_ineligible_receiver_reads_nothing(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """It is declared and the app can sign, but no agent may use it."""
    app = create_mcp_app(
        settings=_settings(with_signer=True, eligible=False),
        sessionmaker=sessionmaker,
        auth=StaticTokenVerifier(tokens={}),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://app.example"
    ) as client:
        for method, expected in (
            ("POST", (503, None)),
            ("GET", (405, "POST")),
            ("DELETE", (405, "POST")),
        ):
            response = await client.request(
                method, "/mcp-identity/orchard-ledger", headers={"authorization": "Bearer stale"}
            )
            assert (response.status_code, response.headers.get("allow")) == expected, method
            assert response.content == b""


async def test_standalone_handler_refuses_a_typed_door_before_verification(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    identity = _settings().mcp_identity
    verifier = StaticTokenVerifier(tokens={})

    async def forbidden_verify(_token: str) -> None:
        raise AssertionError("verification reached")

    monkeypatch.setattr(verifier, "verify_token", forbidden_verify)
    app = Starlette()
    app.add_route(
        RELAY_ROUTE,
        build_identity_relay_route(
            servers=known_servers(identity),
            auth=verifier,
            sessionmaker=sessionmaker,
            tokens=None,
            clients={},
            clock=lambda: (_ for _ in ()).throw(AssertionError("clock reached")),
        ),
        methods=RELAY_METHODS,
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://app.example"
    ) as client:
        response = await client.post(
            "/mcp-identity/orchard-ledger", headers={"authorization": "Bearer invalid"}
        )
    assert (response.status_code, response.content) == (503, b"")


async def test_fresh_settings_drop_a_door_without_unsealing_the_old_app(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    old = _settings()
    old_app = create_mcp_app(
        settings=old, sessionmaker=sessionmaker, auth=StaticTokenVerifier(tokens={})
    )
    fresh = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example:example@localhost/example"},
            "mcp": {"public_url": "https://app.example/mcp"},
            "mcp_identity": {"servers": []},
        }
    )
    assert fresh.mcp_identity.door_names == frozenset()
    assert fresh.mcp_identity.ordinary_servers == ()
    assert known_servers(fresh.mcp_identity) == {}
    new_app = create_mcp_app(
        settings=fresh, sessionmaker=sessionmaker, auth=StaticTokenVerifier(tokens={})
    )
    async with (
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=old_app), base_url="https://app.example"
        ) as old_client,
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=new_app), base_url="https://app.example"
        ) as new_client,
    ):
        old_response = await old_client.get("/mcp-identity/orchard-ledger")
        new_response = await new_client.get("/mcp-identity/orchard-ledger")
    assert (old_response.status_code, old_response.content) == (503, b"")
    assert new_response.status_code != 503


async def test_only_the_mounted_relay_route_is_refused(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    app = Starlette(
        routes=[
            Mount(
                "/mcp-identity",
                app=create_mcp_app(
                    settings=_settings(mixed=True),
                    sessionmaker=sessionmaker,
                    auth=StaticTokenVerifier(tokens={}),
                ),
            )
        ]
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://app.example"
    ) as client:
        outer = await client.get("/mcp-identity/orchard-ledger")
        unknown = await client.get("/mcp-identity/mcp-identity/unknown")
        ordinary = await client.get("/mcp-identity/mcp-identity/billing")
        extra = await client.get("/mcp-identity/mcp-identity/orchard-ledger/extra")
        twice = await client.get("/mcp-identity/mcp-identity/orchard-ledger//")
    assert outer.status_code != 503
    assert unknown.status_code != 503
    assert ordinary.status_code == 401
    assert extra.status_code != 503
    assert twice.status_code != 503


async def test_non_http_scope_passes_to_the_inner_app() -> None:
    seen: list[str] = []

    async def inner(scope: dict[str, Any], receive: object, send: object) -> None:
        seen.append(scope["type"])

    door = _settings().mcp_identity.doors[0]
    middleware = DoorRefusalMiddleware(
        inner,
        routes=[Route(RELAY_ROUTE, endpoint=lambda request: None, methods=RELAY_METHODS)],
        doors={door.name: door},
    )
    await middleware(
        {"type": "websocket", "path": "/mcp-identity/orchard-ledger"},
        lambda: None,
        lambda message: None,
    )
    assert seen == ["websocket"]


def _alias(url: str) -> BetaManagedAgentsMCPServerURLDefinition:
    return ma_agent(
        name="synthetic", mcp_servers=[{"type": "url", "name": "accounts", "url": url}]
    ).mcp_servers[0]


async def test_stored_alias_direct_address_has_no_receiver_authority(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    relay_alias = _alias("https://app.example/mcp-identity/orchard-ledger")
    direct_alias = _alias("https://orchard.example/mcp")
    signing_key = Ed25519PrivateKey.from_private_bytes(b"\x01" * 32)
    receiver = Door(
        "orchard-ledger",
        [signing_key.public_key()],
        workspace="discord:1",
        spent=MemorySpentIds(lambda: 1_800_000_000),
        tools=(("find", "read"),),
        clock=lambda: 1_800_000_000,
    )
    base = {
        "iss": "daimon",
        "aud": "orchard-ledger",
        "iat": 1_800_000_000,
        "exp": 1_800_000_120,
        "jti": "synthetic-id",
        "ws": "discord:1",
    }

    def signed(payload: dict[str, object]) -> str:
        return jwt.encode(
            payload,
            signing_key,
            algorithm="EdDSA",
            headers={"kid": key_id(signing_key.public_key())},
        )

    executions = 0

    async def direct(request: httpx.Request) -> httpx.Response:
        nonlocal executions
        try:
            identity = await receiver.token(request.headers.get("authorization", ""), "tools/call")
            receiver.call(identity, {"name": "find", "arguments": {}})
        except Refused as error:
            return httpx.Response(
                401 if error.stage == "door" else 422,
                json={
                    "stage": error.stage,
                    "code": error.code,
                },
            )
        executions += 1
        return httpx.Response(200)

    app = create_mcp_app(
        settings=_settings(), sessionmaker=sessionmaker, auth=StaticTokenVerifier(tokens={})
    )
    async with (
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://app.example"
        ) as relay,
        httpx.AsyncClient(transport=httpx.MockTransport(direct)) as upstream,
    ):
        sealed = await relay.post(relay_alias.url)
        direct_answers = []
        for credential in (
            "",
            "Bearer malformed",
            "personal-bearer",
            "session-bearer",
            "Bearer " + signed(base | {"aud": "ordinary"}),
            "Bearer " + signed(base | {"aud": "https://data.example.com", "sub": "discord:user"}),
        ):
            direct_answers.append(
                await upstream.post(
                    direct_alias.url,
                    headers={"authorization": credential} if credential else {},
                )
            )
        handshake = await upstream.post(
            direct_alias.url,
            headers={"authorization": "Bearer " + signed(base)},
        )
    assert (sealed.status_code, sealed.content) == (503, b"")
    assert [answer.status_code for answer in direct_answers] == [401] * 6
    assert [answer.json()["stage"] for answer in direct_answers] == ["door"] * 6
    assert (handshake.status_code, handshake.json()) == (
        422,
        {"stage": "document", "code": "no_document"},
    )
    assert executions == 0


async def test_registered_receiver_credential_is_refused_at_existing_http_and_file_entrances(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import UTC, datetime
    from uuid import uuid4

    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.core import bundle_handle
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.mcp_auth import DoorAuthority, mint_door_mcp_token
    from daimon.core.mcp_identity import RelayBinding
    from daimon.core.slack_file_token import verify_file_token
    from daimon.testing.factories import make_account, make_tenant

    settings = _settings(mixed=True)
    (registration,) = eligible_door_registrations(settings)
    now = datetime.now(UTC)
    secret = b"example synthetic signing secret"
    async with sessionmaker.begin() as db:
        tenant = await make_tenant(db, platform="discord", workspace_id="1")
        account = await make_account(db, tenant=tenant)
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_example")
        issued = await mint_door_mcp_token(
            db,
            settings=settings,
            authority=DoorAuthority(
                registration,
                tenant.id,
                account.id,
                agent_id,
                RelayBinding("example-agent", session_key=uuid4(), grant=str(uuid4())),
                None,
                frozenset(),
            ),
            jti=uuid4(),
            secret=secret,
            now=now,
        )
    auth = DaimonJWTVerifier(secret=secret, sessionmaker=sessionmaker)

    def unexpected_forward(_request: httpx.Request) -> httpx.Response:
        pytest.fail("ordinary relay forwarded a receiver credential")

    async with httpx.AsyncClient(transport=httpx.MockTransport(unexpected_forward)) as upstream:

        def clients(_servers: Sequence[SignedIdentityServer]) -> dict[str, httpx.AsyncClient]:
            return {"billing": upstream}

        monkeypatch.setattr(identity_relay, "build_relay_clients", clients)
        mounted = create_mcp_app(settings=settings, sessionmaker=sessionmaker, auth=auth)
        standalone = Starlette(
            routes=[
                Route(
                    RELAY_ROUTE,
                    build_identity_relay_route(
                        servers=known_servers(settings.mcp_identity),
                        auth=auth,
                        sessionmaker=sessionmaker,
                        tokens=None,
                        clients={"billing": upstream},
                        clock=lambda: now,
                        bearers=settings.mcp_identity.bearers,
                    ),
                    methods=RELAY_METHODS,
                )
            ]
        )
        authorization = {"authorization": f"Bearer {issued.token}"}
        for app in (mounted, standalone):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="https://app.example"
            ) as client:
                ordinary = await client.post("/mcp-identity/billing", headers=authorization)
                reserved = await client.post("/mcp-identity/orchard-ledger", headers=authorization)
                assert ordinary.status_code == 401
                reserved_empty = reserved.content == b""
                assert (reserved.status_code, reserved_empty) == (503, True)
                if app is mounted:
                    mcp = await client.post(
                        "/mcp",
                        headers={**authorization, "accept": "application/json, text/event-stream"},
                        json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                    )
                    assert mcp.status_code == 401

    file_ref = verify_file_token(issued.token, secret=secret.decode(), now=int(now.timestamp()))
    handle = bundle_handle.verify(
        secret.decode(), issued.token, tenant_id=tenant.id, agent_id=agent_id, now=now
    )
    assert file_ref is None
    assert handle is None

    receiver = Door(
        "orchard-ledger",
        [generate_signing_key().public_key()],
        workspace="discord:1",
        spent=MemorySpentIds(lambda: int(now.timestamp())),
        tools=(("summary", "read"),),
        clock=lambda: int(now.timestamp()),
    )
    with pytest.raises(Refused) as refused:
        await receiver.token(authorization["authorization"], "tools/call")
    assert (refused.value.stage, refused.value.code) == ("door", "bad_token")


@pytest.mark.parametrize("role", ["user", "admin"])
async def test_personal_read_key_has_no_management_or_agent_authority(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    role: str,
) -> None:
    from datetime import UTC, datetime, timedelta
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.adapters.mcp.connector_relay import CONNECTOR_ROUTE
    from daimon.core import bundle_handle
    from daimon.core.billing import BillingConfig
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.mcp_auth import mint_personal_read_key, verify_door_mcp_token
    from daimon.core.slack_file_token import verify_file_token
    from daimon.core.stores.accounts import set_role
    from daimon.core.stores.domain import PersonalKeyOwner, Role
    from daimon.core.stores.workspace_members import replace_members
    from daimon.testing.factories import (
        make_account,
        make_platform_principal,
        make_tenant,
        make_web_person,
    )
    from stripe import HTTPClient

    settings = _settings(mixed=True)
    secret = "synthetic-personal-credential-signing-material"
    settings.mcp.jwt_secret = SecretStr(secret)
    now = datetime.now(UTC)
    async with sessionmaker.begin() as db:
        tenant = await make_tenant(db, workspace_id="1")
        account = await make_account(db, tenant=tenant)
        await set_role(db, account.id, Role(role))
        person = await make_web_person(db, tenant=tenant, account=account)
        principal = await make_platform_principal(
            db,
            tenant=tenant,
            account=account,
            platform="discord",
            external_id="1001",
        )
        await replace_members(
            db,
            tenant_id=tenant.id,
            members={"1001": role == "admin"},
            workspace_name="Example",
            now=now,
        )
        owner = PersonalKeyOwner(
            tenant_id=tenant.id,
            account_id=account.id,
            person_id=person.id,
            principal_id=principal.id,
            platform="discord",
            workspace_id="1",
            platform_user_id="1001",
        )
        issued = await mint_personal_read_key(db, settings=settings, owner=owner)

    def unexpected_http(_request):
        pytest.fail("the personal key reached a provider or receiver")

    auth = DaimonJWTVerifier(
        secret=secret.encode(), sessionmaker=sessionmaker, allow_legacy_tokens=False
    )
    legacy_auth = DaimonJWTVerifier(
        secret=secret.encode(),
        sessionmaker=sessionmaker,
        allow_legacy_tokens=True,
        legacy_token_cutoff=now + timedelta(hours=1),
    )
    for verifier in (auth, legacy_auth):
        refused = await verifier.verify_token(issued.token) is None
        assert refused

    payment = AsyncMock(spec=HTTPClient)
    async with httpx.AsyncClient(transport=httpx.MockTransport(unexpected_http)) as upstream:
        monkeypatch.setattr(identity_relay, "build_relay_clients", lambda _: {"billing": upstream})
        async with AsyncAnthropic(api_key="synthetic", http_client=upstream) as provider:
            app = create_mcp_app(
                settings=settings,
                sessionmaker=sessionmaker,
                auth=auth,
                anthropic=provider,
                billing_config=BillingConfig(
                    secret_key=SecretStr("synthetic"),
                    webhook_secret=SecretStr("synthetic"),
                    prices={10: "example"},
                    success_url="https://app.example/success",
                    cancel_url="https://app.example/cancel",
                ),
                stripe_http_client=payment,
            )
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="https://app.example",
                headers={
                    "authorization": f"Bearer {issued.token}",
                    "accept": "application/json, text/event-stream",
                },
            ) as client:
                for method, path, status in (
                    ("POST", "/mcp", 401),
                    ("POST", "/mcp-identity/billing", 401),
                    ("POST", "/mcp-identity/unknown", 404),
                    ("PUT", "/bundles", 401),
                    ("POST", f"/eval-mcp/{uuid4()}/example", 401),
                    ("POST", "/mcp" + CONNECTOR_ROUTE.format(server_key="example"), 401),
                ):
                    response = await client.request(
                        method, path, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
                    )
                    assert response.status_code == status, (method, path)
                checkout = await client.post("/billing/checkout", json={"amount": 10})
                assert checkout.status_code == 401
                assert payment.mock_calls == []
                reserved = await client.post("/mcp-identity/orchard-ledger")
                assert (reserved.status_code, reserved.content) == (503, b"")

    (registration,) = eligible_door_registrations(settings)
    async with sessionmaker() as db:
        assert (
            await verify_door_mcp_token(
                db,
                settings=settings,
                registration=registration,
                token=issued.token,
                secret=secret.encode(),
                now=now,
            )
            is None
        )
    assert verify_file_token(issued.token, secret=secret, now=int(now.timestamp())) is None
    assert (
        bundle_handle.verify(
            secret,
            issued.token,
            tenant_id=tenant.id,
            agent_id=uuid4(),
            now=now,
        )
        is None
    )
