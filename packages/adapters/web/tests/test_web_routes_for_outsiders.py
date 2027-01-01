"""Every route of the web app is closed to a person from outside the team, or listed here."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from typing import Any, get_args

import httpx
from cryptography.fernet import Fernet
from daimon.adapters.web import caller
from daimon.adapters.web.app import create_app
from daimon.adapters.web.runtime import WebRuntime
from daimon.core.config import Settings, WebSettings
from daimon.core.github_credentials import build_multifernet
from daimon.core.mcp_identity import generate_signing_key
from daimon.core.web_roles_rules import OUTSIDE_CAPABILITIES, Capability
from fastapi.dependencies.models import Dependant
from fastapi.routing import APIRoute
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import chat_settings, web_settings
from .test_nodes import _settings as node_settings  # pyright: ignore[reportPrivateUsage]

#: The routes an outside person may call, by why. What each then answers them is the business
#: of the rule its reason names.
OPEN = {
    "before sign-in: how to get in, and the page itself": """
        GET /healthz
        GET /auth/providers
        GET /auth/legal
        POST /auth/logout
        GET /auth/{provider_id}/start
        POST /auth/{provider_id}/connect
        GET /auth/{provider_id}/callback
        POST /auth/mock
        GET /a/_auth/start
        GET /a/_auth/callback
        DELETE/GET/HEAD/PATCH/POST/PUT /{path:path}
    """,
    "the secret in the address or body is the key": """
        GET /avatars/{token}/{sha12}.png
        GET /api/chat/attachments/{sealed}
        GET /api/invites/{token}
        POST /api/invites/{token}/accept
        POST /hooks/w/{trigger_id}
        POST /hooks/w/{trigger_id}/test
        POST /hooks/callback/{run_id}/{node_id}/{signature}
        GET/POST /api/github/connect/{step}
        POST /api/github/connect/start
        POST /api/github/connect/callback
        POST /api/github/connect/setup
        POST /api/github/connect/cancel
        GET /api/github/connect/view
        POST /api/github/connect/save
    """,
    "a page's own sharing decides, and an outside person is a visitor to it": """
        GET /a/{public_id}
        GET /a/{public_id}/{slug}
        GET /a/{public_id}/_content
        GET /a/{public_id}/_source
        POST /a/{public_id}/_api/ask
        POST /a/{public_id}/_api/consent
        POST /a/{public_id}/_api/{method}
        GET /api/artifacts
        GET /api/artifacts/people
        GET /api/artifacts/{artifact_id}
        PATCH /api/artifacts/{artifact_id}
        DELETE /api/artifacts/{artifact_id}
        POST /api/artifacts/{artifact_id}/people
        POST /api/artifacts/{artifact_id}/link
        POST /api/artifacts/{artifact_id}/transfer
        GET /api/artifacts/{artifact_id}/versions
        POST /api/artifacts/{artifact_id}/versions/{version}/restore
        GET /api/artifacts/{artifact_id}/versions/{version}/thumbnail
        PUT /api/artifacts/{artifact_id}/versions/{version}/thumbnail
        GET /api/artifacts/{artifact_id}/data
        GET /api/artifacts/{artifact_id}/data/{collection}
        PUT /api/artifacts/{artifact_id}/data/{collection}/{doc_id}
        DELETE /api/artifacts/{artifact_id}/data/{collection}/{doc_id}
        GET /api/artifacts/{artifact_id}/events
        GET /api/artifacts/{artifact_id}/consent
        DELETE /api/artifacts/{artifact_id}/consent
    """,
    "pausing their own watch only stops work; the route refuses them to resume it": """
        POST /api/artifacts/{artifact_id}/watches/{watch_id}
    """,
    "deleting their own watch only stops work": """
        DELETE /api/artifacts/{artifact_id}/watches/{watch_id}
    """,
    "their own account and data": """
        GET /api/me
        DELETE /api/me/accounts/{key}
        POST /api/workspaces/switch
        GET /api/profile
        POST /api/profile/memory/{agent_id}/forget
        POST /api/profile/connections/disconnect
        DELETE /api/integrations/connections/{connection_id}/sign-in
        DELETE /api/profile/sign-ins/{identity_id}
        DELETE /api/profile/keys/{key_id}
        GET /api/profile/delete
        POST /api/profile/delete
        GET /api/credits/meter
        GET /api/credits/mine
    """,
    "their own chats, with the agents that answer them": """
        GET /api/chat/agents
        GET /api/chat/sessions
        POST /api/chat/sessions
        GET /api/chat/sessions/{session_id}
        PATCH /api/chat/sessions/{session_id}
        DELETE /api/chat/sessions/{session_id}
        POST /api/chat/sessions/{session_id}/switch-back
        GET /api/chat/sessions/{session_id}/models
        PUT /api/chat/sessions/{session_id}/model
        POST /api/chat/sessions/{session_id}/messages
        GET /api/chat/sessions/{session_id}/stream
        POST /api/chat/sessions/{session_id}/stop
        POST /api/chat/sessions/{session_id}/cards/{card_id}
        POST /api/chat/messages/{message_id}/feedback
        POST /api/chat/uploads
        GET /api/chat/files/{file_id}
    """,
    "the route asks for a capability or an admin itself": """
        GET /api/features
        PUT /api/features
        GET /api/integrations/connections/messages
        PUT /api/integrations/connections/messages/{kind}
        GET /api/admin/people
        GET /api/admin/groups
        GET /api/admin/monitoring/agents/{agent_id}
        GET /api/admin/monitoring/agents/{agent_id}/conversations
        GET /api/admin/monitoring/agents/{agent_id}/conversations/{conversation_id}
    """,
    "the same words for everyone": """
        GET /api/features/schema
    """,
}


def _routes(settings: Settings, web: WebSettings) -> Iterator[APIRoute]:
    """What the app registers for this deployment."""

    def walk(routes: Iterable[Any]) -> Iterator[APIRoute]:
        for route in routes:
            if isinstance(route, APIRoute):
                yield route
                continue
            nested = getattr(route, "original_router", route)
            assert hasattr(nested, "routes"), f"{route} is neither a route nor a router"
            yield from walk(nested.routes)

    runtime = WebRuntime(
        settings=settings,
        web=web,
        sessionmaker=async_sessionmaker(class_=AsyncSession),
        http_client=httpx.AsyncClient(),
        fernet=build_multifernet((Fernet.generate_key().decode(),)),
    )
    yield from walk(create_app(runtime).routes)


def _asked(dependant: Dependant) -> set[Callable[..., Any] | None]:
    return {dependant.call}.union(*(_asked(inner) for inner in dependant.dependencies))


def _deployments() -> Iterator[tuple[Settings, WebSettings]]:
    plain = Settings(
        _env_file=None,  # pyright: ignore[reportCallIssue]
        database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
    )
    yield plain, web_settings()
    yield plain, web_settings(public_url="http://localhost:8780", dev=True)
    yield (
        plain,
        web_settings(
            artifact_site_url="https://pages.example.org",
            google_client_id="g",
            google_client_secret="s",
        ),
    )
    yield node_settings(generate_signing_key()), web_settings()
    github_app = {"app_id": "1", "app_slug": "app", "private_key": "k"}
    github_app |= {"client_id": "c", "client_secret": "s"}
    crypto = {"keys": [Fernet.generate_key().decode()]}
    configured = chat_settings(github_app=github_app, crypto=crypto, web=web_settings())
    yield configured, web_settings()


def test_every_route_is_closed_to_an_outside_person_or_listed_with_its_reason() -> None:
    capabilities: dict[Any, Capability] = {
        caller.requires(name): name for name in get_args(Capability)
    }
    open_routes: set[str] = set()
    for settings, web in _deployments():
        for route in _routes(settings, web):
            needed = {capabilities[c] for c in _asked(route.dependant) if c in capabilities}
            if needed <= OUTSIDE_CAPABILITIES:
                open_routes.add(f"{'/'.join(sorted(route.methods))} {route.path}")
    listed = [line.strip() for group in OPEN.values() for line in group.strip().splitlines()]
    assert sorted(open_routes) == sorted(listed), "close a new route, or list it with its reason"
