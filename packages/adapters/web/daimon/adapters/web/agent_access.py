"""Who may read or change an agent from the web app, and the dependencies an edit needs."""

from __future__ import annotations

from typing import Annotated

from anthropic import AsyncAnthropic
from daimon.adapters.web.access import is_admin
from daimon.adapters.web.caller import WebCaller, requires
from daimon.adapters.web.channel_names import channel_lookup_of
from daimon.adapters.web.faces import avatar_base_url
from daimon.adapters.web.runtime import WebRuntime
from daimon.core import backend_capture
from daimon.core.agent_changes import AgentChangeDeps
from daimon.core.agent_editing import AgentActor, AgentEditDeps, AgentEditError
from daimon.core.agent_view import AgentViewDeps, AgentViewer, OwnMcpServer
from daimon.core.authz import Subject, Surface
from daimon.core.channel_backend import NO_CAPTURE, make_backend_service
from daimon.core.connections.calls import CallDeps
from fastapi import Depends, HTTPException

Viewer = Annotated[WebCaller, Depends(requires("agents.view"))]
Editor = Annotated[WebCaller, Depends(requires("agents.edit"))]
Creator = Annotated[WebCaller, Depends(requires("agents.create"))]

_STATUS = {
    "forbidden": 403,
    "not_found": 404,
    "stale": 409,
    "conflict": 409,
    "taken": 409,
    "invalid": 422,
    "unavailable": 503,
}


def edit_refusal(exc: AgentEditError) -> HTTPException:
    return HTTPException(status_code=_STATUS.get(exc.kind, 400), detail=str(exc))


def agents_client(runtime: WebRuntime) -> AsyncAnthropic:
    """The client that holds agents; 503 where this process reads none."""
    if runtime.anthropic is None:
        raise HTTPException(status_code=503, detail="Agents are not available here.")
    return runtime.anthropic


def call_deps(runtime: WebRuntime) -> CallDeps:
    """How connections reach their servers; 503 where this process reads no agents."""
    if runtime.call_deps is None:
        raise HTTPException(status_code=503, detail="Agents are not available here.")
    return runtime.call_deps


def change_deps(runtime: WebRuntime, caller: WebCaller | None = None) -> AgentChangeDeps:
    """The change deps. Only a `caller` can switch an agent's provider: its source is read
    as that person, so a switch back restores it. Without one, a switch is refused."""
    client = agents_client(runtime)
    public_url = runtime.settings.mcp.public_url
    base = str(public_url) if public_url is not None else None
    secret = runtime.settings.mcp.jwt_secret
    own = (
        OwnMcpServer(
            url=base,
            secret=secret.get_secret_value().encode(),
            now=runtime.now,
            relay_names=frozenset(s.name for s in runtime.settings.mcp_identity.ordinary_servers),
        )
        if base is not None and secret is not None
        else None
    )
    return AgentChangeDeps(
        edit=AgentEditDeps(
            client=client,
            session_factory=runtime.sessionmaker,
            public_url=base,
            settings=runtime.settings,
            denied_tools=runtime.settings.tool_safety.denied,
            resolver_cache=runtime.resolver_cache,
            deployment_default=runtime.deployment_default,
        ),
        view=AgentViewDeps(
            client=client,
            session_factory=runtime.sessionmaker,
            markup=runtime.settings.billing.markup,
            avatar_base_url=avatar_base_url(runtime),
            deployment_default=runtime.deployment_default,
            skill_descriptions=runtime.skill_descriptions,
            mcp_tools=runtime.mcp_tool_lister,
            fernet=runtime.fernet,
            own_server=own,
            channel_lookup=channel_lookup_of(runtime),
        ),
        backends=make_backend_service(
            runtime.sessionmaker,
            runtime.settings.turn,
            capture_source=NO_CAPTURE
            if caller is None
            else backend_capture.for_agent(
                None if runtime.turns is None else runtime.turns.deps,
                account_id=caller.person.account_id,
                subject=Subject(is_admin=is_admin(caller.role), platform_user_id=None),
                external_user_id=str(caller.person.id),
            ),
            deployment=runtime.settings,
        ),
    )


def viewer_of(caller: WebCaller) -> AgentViewer:
    return AgentViewer(
        account_id=caller.person.account_id,
        is_admin=is_admin(caller.role),
        may_edit="agents.edit" in caller.capabilities,
    )


def actor_of(caller: WebCaller) -> AgentActor:
    account = caller.person.account_id
    return AgentActor(
        tenant_id=caller.person.tenant_id,
        account_id=account,
        subject=Subject(is_admin=is_admin(caller.role), platform_user_id=str(account)),
        surface=Surface.WEB,
    )
