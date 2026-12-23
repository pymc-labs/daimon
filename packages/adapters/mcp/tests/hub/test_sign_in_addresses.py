"""The shipped list of return addresses, through the real sign-in page of each platform."""

from __future__ import annotations

from typing import Any, cast

import httpx
import pytest
from daimon.adapters.mcp.hub.discord_provider import DaimonDiscordProvider
from daimon.adapters.mcp.hub.slack_provider import SlackHubProvider
from daimon.core.config import HubSettings
from key_value.aio.stores.memory import MemoryStore
from starlette.applications import Starlette
from starlette.routing import Mount

ACCEPTED = (
    "https://claude.ai/api/mcp/auth_callback",
    "https://claude.com/api/mcp/auth_callback",
    "http://127.0.0.1/callback/x",
    "http://127.0.0.1:33418/",
    "http://localhost:8787/callback",
    "https://chatgpt.com/connector/oauth/abc123",
    "https://www.cursor.com/agents/mcp/oauth/callback",
    "https://vscode.dev/redirect",
)


def _no_upstream(request: httpx.Request) -> httpx.Response:
    pytest.fail(f"nothing may be asked upstream before consent: {request.url}")


async def _register(client: httpx.AsyncClient, platform: str, address: str) -> httpx.Response:
    return await client.post(
        f"/{platform}/register",
        json={
            "redirect_uris": [address],
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
        },
    )


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_each_listed_app_can_take_a_sign_in_back(platform: str) -> None:
    provider_class = DaimonDiscordProvider if platform == "discord" else SlackHubProvider
    async with httpx.AsyncClient(transport=httpx.MockTransport(_no_upstream)) as upstream:
        provider = provider_class(
            client_id="app",
            client_secret="secret",
            base_url=f"https://login.example.test/{platform}",
            session_factory=cast(Any, None),  # read only after consent
            client_storage=MemoryStore(),
            jwt_signing_key=b"0" * 32,
            allowed_client_redirect_uris=HubSettings().allowed_client_redirect_uris,
            http_client=upstream,
        )
        app = Starlette(routes=[Mount(f"/{platform}", routes=provider.get_routes("/mcp"))])
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://login.example.test"
        ) as client:
            for address in ACCEPTED:
                made = await _register(client, platform, address)
                assert made.status_code == 201, made.text
                answer = await client.get(
                    f"/{platform}/authorize",
                    params={
                        "client_id": made.json()["client_id"],
                        "redirect_uri": address,
                        "response_type": "code",
                        "state": "s",
                        "code_challenge": "c" * 43,
                        "code_challenge_method": "S256",
                    },
                )
                assert answer.status_code == 302, f"{platform} refused {address}"
                assert "/consent" in answer.headers["location"], "the person is asked first"
