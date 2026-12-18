"""A reserved receiver is found by its relay name but cannot run yet."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.identity_relay import (
    RELAY_METHODS,
    RELAY_ROUTE,
    build_identity_relay_route,
    known_servers,
)
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import DoorServer, McpIdentitySettings, Settings, SignedIdentityServer
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Mount


def _settings(*, mixed: bool = False) -> Settings:
    door = DoorServer(
        name="orchard-ledger",
        url="https://orchard.example/mcp",
        issuer="daimon",
        audience="orchard-ledger",
        workspaces=["discord:1"],
        door={"tools": []},
    )
    ordinary = (
        [
            SignedIdentityServer(
                name="billing",
                url="https://billing.example/mcp",
                auth="bearer",
                workspaces=frozenset({"discord:1"}),
                agents=("Billing",),
            )
        ]
        if mixed
        else []
    )
    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example:example@localhost/example"},
            "mcp": {"public_url": "https://app.example/mcp"},
            "mcp_identity": McpIdentitySettings(
                servers=[*ordinary, door],
                bearers={"billing": SecretStr("synthetic-bearer")} if mixed else {},
            ),
        }
    )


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
