"""A reserved receiver is found by its relay name but cannot run yet."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import Any

import httpx
import jwt
import pytest
from anthropic import AsyncAnthropic
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon.adapters.mcp import identity_relay
from daimon.adapters.mcp.identity_relay import (
    RELAY_METHODS,
    RELAY_ROUTE,
    build_identity_relay_route,
    known_servers,
)
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import McpIdentitySettings, Settings, SignedIdentityServer
from daimon.core.mcp_identity import IdentitySigner, generate_signing_key
from daimon.core.scope import DeploymentDefault
from daimon.testing.ma_models import ma_agent
from daimon_door import Door, MemorySpentIds, Refused, key_id
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Mount


def _settings(*, mixed: bool = False) -> Settings:
    door = {
        "name": "orchard-ledger",
        "url": "https://orchard.example/mcp",
        "issuer": "daimon",
        "audience": "orchard-ledger",
        "workspaces": ["discord:1"],
        "door": {"tools": []},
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
    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example:example@localhost/example"},
            "mcp": {"public_url": "https://app.example/mcp"},
            "mcp_identity": McpIdentitySettings.model_validate(
                {
                    "servers": [*ordinary, door],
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


@pytest.mark.parametrize("mixed", [False, True])
@pytest.mark.parametrize("prefix", ["", "/prefix", "/mcp-identity"])
async def test_mounted_door_refuses_all_methods_before_reading_the_body(
    sessionmaker: async_sessionmaker[AsyncSession],
    mixed: bool,
    prefix: str,
) -> None:
    settings = _settings(mixed=mixed)
    verifier = StaticTokenVerifier(tokens={})
    app = create_mcp_app(settings=settings, sessionmaker=sessionmaker, auth=verifier)
    mounted = Starlette(routes=[Mount(prefix, app=app)]) if prefix else app
    reads = 0

    async def sealed(
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        async def counted_receive() -> dict[str, Any]:
            nonlocal reads
            reads += 1
            raise AssertionError("the reserved route read the request body")

        await mounted(scope, counted_receive, send)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=sealed), base_url="https://app.example"
    ) as client:
        for ending in ("", "/"):
            for method in ("GET", "POST", "DELETE", "HEAD", "OPTIONS", "PUT", "PATCH"):
                path = prefix + "/mcp-identity/orchard-ledger" + ending
                response = await client.request(
                    method, path, content=b"not json?", follow_redirects=False
                )
                assert (response.status_code, response.content) == (503, b"")
                assert reads == 0
                assert not {"location", "retry-after", "www-authenticate"} & set(response.headers)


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


@pytest.mark.parametrize(
    "authorization", [None, "malformed", "Bearer stale", "Bearer valid", "Bearer held"]
)
async def test_mounted_refusal_precedes_verification(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    authorization: str | None,
) -> None:
    verifier = StaticTokenVerifier(tokens={})
    checks = 0

    async def forbidden_verify(_token: str) -> None:
        nonlocal checks
        checks += 1
        raise AssertionError("verification reached")

    monkeypatch.setattr(verifier, "verify_token", forbidden_verify)
    app = create_mcp_app(settings=_settings(), sessionmaker=sessionmaker, auth=verifier)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://app.example"
    ) as client:
        response = await client.post(
            "/mcp-identity/orchard-ledger",
            content=b'{"jsonrpc":"2.0","method":"tools/call"}',
            headers={"authorization": authorization} if authorization is not None else {},
        )
    assert (response.status_code, response.content) == (503, b"")
    assert checks == 0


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
        nested = await client.get("/mcp-identity/mcp-identity/orchard-ledger")
        nested_put = await client.put("/mcp-identity/mcp-identity/orchard-ledger")
        outer = await client.get("/mcp-identity/orchard-ledger")
        unknown = await client.get("/mcp-identity/mcp-identity/unknown")
        ordinary = await client.get("/mcp-identity/mcp-identity/billing")
        extra = await client.get("/mcp-identity/mcp-identity/orchard-ledger/extra")
        twice = await client.get("/mcp-identity/mcp-identity/orchard-ledger//")
    assert (nested.status_code, nested.content) == (503, b"")
    assert (nested_put.status_code, nested_put.content) == (503, b"")
    assert outer.status_code != 503
    assert unknown.status_code != 503
    assert ordinary.status_code == 401
    assert extra.status_code != 503
    assert twice.status_code != 503


async def test_stored_alias_direct_address_has_no_receiver_authority(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    relay_alias = ma_agent(
        name="synthetic",
        mcp_servers=[
            {
                "type": "url",
                "name": "accounts",
                "url": "https://app.example/mcp-identity/orchard-ledger",
            }
        ],
    ).mcp_servers[0]
    direct_alias = ma_agent(
        name="synthetic",
        mcp_servers=[
            {
                "type": "url",
                "name": "accounts",
                "url": "https://orchard.example/mcp",
            }
        ],
    ).mcp_servers[0]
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
