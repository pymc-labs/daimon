"""The FastAPI app: the shared middleware, the JSON routes and the single-page app."""

from __future__ import annotations

import anthropic
from daimon.adapters.web.admin import admin_router
from daimon.adapters.web.agent_github import agent_github_router
from daimon.adapters.web.agent_google import agent_google_router
from daimon.adapters.web.agent_keys import agent_keys_router
from daimon.adapters.web.agent_knowledge import agent_knowledge_router
from daimon.adapters.web.agent_library import agent_library_router
from daimon.adapters.web.agent_lifecycle import agent_lifecycle_router
from daimon.adapters.web.agent_people import agent_people_router
from daimon.adapters.web.agent_tool_rules import agent_tool_rules_router
from daimon.adapters.web.agents import agents_router
from daimon.adapters.web.artifact_viewing import artifact_viewing_router
from daimon.adapters.web.artifact_watches import artifact_watches_router
from daimon.adapters.web.artifacts import artifacts_router
from daimon.adapters.web.auth import auth_router
from daimon.adapters.web.avatars import avatars_router
from daimon.adapters.web.channel_settings import channel_settings_router
from daimon.adapters.web.channels import channels_router
from daimon.adapters.web.chat import chat_router
from daimon.adapters.web.connection_agents import connection_agents_router
from daimon.adapters.web.connection_messages import connection_messages_router
from daimon.adapters.web.connections import connections_router
from daimon.adapters.web.credits import credits_router
from daimon.adapters.web.evals import evals_router
from daimon.adapters.web.features import features_router
from daimon.adapters.web.github_connect import github_connect_router
from daimon.adapters.web.integrations import integrations_router
from daimon.adapters.web.invites import invites_router
from daimon.adapters.web.me import me_router
from daimon.adapters.web.nodes import nodes_router
from daimon.adapters.web.pages import pages_router
from daimon.adapters.web.profile import profile_router
from daimon.adapters.web.routines import routines_router
from daimon.adapters.web.runtime import WebRuntime
from daimon.adapters.web.security import PageHostsMiddleware, SecurityMiddleware
from daimon.adapters.web.server_skills import server_skills_router
from daimon.adapters.web.static import spa_router
from daimon.adapters.web.support import support_router
from daimon.adapters.web.upload_limit import UploadLimitMiddleware
from daimon.adapters.web.workflow_hooks import workflow_hooks_router
from daimon.adapters.web.workflows import workflows_router
from fastapi import APIRouter, FastAPI, Request, Response
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse
from sqlalchemy import text
from starlette.types import ASGIApp, Receive, Scope, Send


def _health_router(runtime: WebRuntime) -> APIRouter:
    router = APIRouter()

    @router.get("/healthz", include_in_schema=False)
    async def healthz(response: Response) -> dict[str, str]:  # pyright: ignore[reportUnusedFunction]
        try:
            async with runtime.sessionmaker() as session:
                await session.execute(text("select 1"))
        except Exception:
            response.status_code = 503
            return {"status": "unavailable"}
        return {"status": "ok"}

    return router


async def _unparsable_id_is_not_found(request: Request, exc: RequestValidationError) -> Response:
    """An id in the path that is no UUID names nothing: 404 like any unknown one, not 422."""
    if (
        request.method == "POST"
        and request.url.path == "/api/profile/delete"
        and any(tuple(error["loc"]) == ("body", "account_id") for error in exc.errors())
    ):
        return JSONResponse(
            {
                "detail": (
                    "This page is out of date. Nothing was deleted. Reload the page and try again."
                )
            },
            status_code=422,
        )
    if exc.errors() and all(
        e["loc"][:1] == ("path",) and e["type"].startswith("uuid_") for e in exc.errors()
    ):
        return JSONResponse({"detail": "This doesn't exist."}, status_code=404)
    return await request_validation_exception_handler(request, exc)


async def _provider_unreachable(request: Request, exc: anthropic.APIConnectionError) -> Response:
    """The model provider did not answer: 503 with a short refusal, not a 500."""
    detail = "The model provider is unreachable. Try again soon."
    return JSONResponse({"detail": detail}, status_code=503)


# Files people download and avatars: already packed, so gzip would only stall the event loop.
# Artifact pages and their API: a public page's link sits beside text its page chose.
_UNCOMPRESSED = (
    "/api/chat/attachments/",
    "/api/chat/files/",
    "/avatars/",
    "/a/",
    "/api/artifacts",
)


class _Compress:
    """Gzip answers over 1 KB: a skill's files or the page bundle run to megabytes.

    Event streams pass as they are (Starlette never compresses them), and so does
    `_UNCOMPRESSED`. A GET must never return a token or link beside text a caller
    chose, or compressed sizes could leak it.
    """

    def __init__(self, app: ASGIApp) -> None:
        self._plain = app
        self._gzip = GZipMiddleware(app, minimum_size=1024, compresslevel=6)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        plain = scope["type"] == "http" and str(scope["path"]).startswith(_UNCOMPRESSED)
        await (self._plain if plain else self._gzip)(scope, receive, send)


def create_app(runtime: WebRuntime) -> FastAPI:
    """Build the app. Routes before the page catch-all; no I/O until a request arrives."""
    app = FastAPI(title="Daimon web", docs_url=None, redoc_url=None, openapi_url=None)
    app.state.runtime = runtime
    app.add_exception_handler(RequestValidationError, _unparsable_id_is_not_found)  # pyright: ignore[reportArgumentType]
    app.add_exception_handler(anthropic.APIConnectionError, _provider_unreachable)  # pyright: ignore[reportArgumentType]
    app.add_middleware(UploadLimitMiddleware)
    app.add_middleware(SecurityMiddleware, web=runtime.web)
    app.add_middleware(_Compress)
    # Outermost: a request on the wrong host never reaches a route.
    app.add_middleware(
        PageHostsMiddleware,
        settings=runtime.settings,
        web=runtime.web,
        sessionmaker=runtime.pages_db,
    )
    app.include_router(_health_router(runtime))
    app.include_router(auth_router(runtime))
    app.include_router(avatars_router(runtime))
    app.include_router(me_router(runtime))
    app.include_router(profile_router(runtime))
    app.include_router(nodes_router(runtime))
    app.include_router(agent_github_router(runtime))
    app.include_router(github_connect_router(runtime))
    app.include_router(agent_google_router(runtime))
    app.include_router(agent_keys_router(runtime))
    app.include_router(agent_knowledge_router(runtime))
    app.include_router(agent_people_router(runtime))
    app.include_router(agent_tool_rules_router(runtime))
    app.include_router(agent_lifecycle_router(runtime))
    # Before the library and agent routes, whose `{skill_id}` and `{agent_id}` match its paths.
    app.include_router(server_skills_router(runtime))
    app.include_router(agent_library_router(runtime))
    app.include_router(agents_router(runtime))
    app.include_router(channels_router(runtime))
    app.include_router(channel_settings_router(runtime))
    app.include_router(support_router(runtime))
    app.include_router(features_router(runtime))
    app.include_router(chat_router(runtime))
    app.include_router(routines_router(runtime))
    app.include_router(evals_router(runtime))
    app.include_router(workflows_router(runtime))
    app.include_router(workflow_hooks_router(runtime))
    app.include_router(credits_router(runtime))
    app.include_router(integrations_router(runtime))
    app.include_router(connection_messages_router(runtime))
    app.include_router(connections_router(runtime))
    app.include_router(connection_agents_router(runtime))
    app.include_router(invites_router(runtime))
    app.include_router(admin_router(runtime))
    app.include_router(artifact_viewing_router(runtime))
    app.include_router(artifacts_router(runtime))
    app.include_router(artifact_watches_router(runtime))
    app.include_router(pages_router(runtime))
    app.include_router(spa_router(runtime.web))
    return app
