"""Sign a call of a connection to an operator's server: one fresh token per request.

A person's own call, from their coding tool, names the server (`aud`), the person (`sub`) and
their workspace (`ws`), and the nil agent: the claim shape `caller_claims` builds for no caller it
knows, so it can never pass for an agent's token. It carries no `chat` claim, no place and no
routine. An agent's call (`agent_claims`) names the agent and where its turn is, by the rules of
the relay.

Only a signed server the operator declared a `connection` is ever
signed for, and only for a workspace the entry allows. The address is the operator's own, so it
may be private: the pinning that member-added addresses get (`mcp_tool_session`) does not apply,
and `SignedTransport` instead sends only to the entry's own origin.
"""

from __future__ import annotations

import ssl
import uuid
from collections.abc import Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Final

import httpx
from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.connections.agent_use import AgentTurn
from daimon.core.connections.model import Person
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import (
    IdentityClaims,
    IdentitySigner,
    SigningKeyError,
    TurnPlace,
    caller_claims,
    identity_signer,
)
from daimon.core.mcp_tool_call import Limits, McpToolSession
from daimon.core.signed_room import SignedRoom

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

NIL_AGENT: Final = str(uuid.UUID(int=0))

NO_DIRECT_CALLS: Final = "This server is not open to coding tools here. Ask whoever runs Daimon."

Clock = Callable[[], datetime]


class DirectCallRefused(Exception):
    """The entry cannot be called directly for this person; `str(err)` is the plain refusal."""


def _workspace(server: SignedIdentityServer, person: Person) -> str:
    """The person's workspace as signed, or `DirectCallRefused`: unless the entry is a signed
    server that is a `connection`, and their own workspace is one it names. A person with no
    workspace is refused: their token could not say where they are."""
    workspace = (
        f"{person.platform}:{person.workspace_id}" if person.workspace_id is not None else None
    )
    if (
        server.auth != "signed"
        or not server.connection
        or workspace is None
        or workspace not in (server.workspaces or ())
    ):
        raise DirectCallRefused(NO_DIRECT_CALLS)
    return workspace


def direct_claims(server: SignedIdentityServer, person: Person) -> IdentityClaims:
    """The claims of a call from the person's own app, or `DirectCallRefused`."""
    workspace = _workspace(server, person)
    return IdentityClaims(
        iss=server.issuer,
        aud=server.audience,
        agent=NIL_AGENT,
        sub=f"{person.platform}:{person.platform_user_id}",
        ws=workspace,
    )


def agent_claims(
    server: SignedIdentityServer, turn: AgentTurn, room: SignedRoom | None
) -> IdentityClaims:
    """The claims of a call an agent makes in `turn`, or `DirectCallRefused`: the shape the
    relay signs for the same caller. `room` is what `signed_room.call_room` says of its place. A
    run that posts where others read names its owner, never an asker, and only with its room;
    without one the token names the agent and the workspace alone. A workflow's call that posts
    nowhere itself names the workflow beside the person: others may still read what it returns, so
    it must never pass for a private chat."""
    person, place = turn.person, turn.place
    assert person is not None, "a signed server is dialled for a person"
    _workspace(server, person)
    kind, run = turn.task or (None, None)
    posts = run is not None and place.hide_personal
    placed = posts and room is not None
    owned = placed and kind in ("routine", "workflow")
    workflow = run if kind == "workflow" and (placed or not posts) else None
    chat = place.kind == "personal" and workflow is None
    return caller_claims(
        issuer=server.issuer,
        audience=server.audience,
        agent_id=str(derive_agent_uuid(tenant_id=person.tenant_id, ma_agent_id=turn.agent_id)),
        agent_name=turn.agent_name,
        platform=person.platform,
        workspace_id=person.workspace_id,
        platform_user_id=person.platform_user_id,
        place=None if chat or (posts and not placed) else TurnPlace(place.speaks_in, None),
        room=room,
        routine=run if placed and kind == "routine" else None,
        workflow=workflow,
        wake="watch_report" if placed and kind == "watch" else None,
        routine_owner=person.platform_user_id if owned else None,
        agent_chat=chat,
    )


class SignedTransport(httpx.AsyncBaseTransport):
    """Sets a freshly signed `Authorization` on every request, and sends only to `origin`.

    The receiving side accepts each token id once and refuses a long lifetime, so a token is
    never kept: each request, the handshake's too, gets its own.
    """

    def __init__(
        self,
        inner: httpx.AsyncBaseTransport,
        *,
        origin: httpx.URL,
        signer: IdentitySigner,
        claims: IdentityClaims,
        clock: Clock,
    ) -> None:
        self._inner = inner
        self._origin = (origin.scheme, origin.host, origin.port)
        self._signer = signer
        self._claims = claims
        self._clock = clock

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        url = request.url
        if (url.scheme, url.host, url.port) != self._origin or url.userinfo:
            raise httpx.UnsupportedProtocol("a signed request goes only to its own server")
        token = self._signer.token(self._claims, now=self._clock())
        request.headers["Authorization"] = f"Bearer {token}"
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()


def _trust(server: SignedIdentityServer) -> bool | ssl.SSLContext:
    if server.ca_certificate is None:
        return True
    context = ssl.create_default_context()
    context.load_verify_locations(cadata=server.ca_certificate)
    return context


@asynccontextmanager
async def signed_client(
    identity: McpIdentitySettings,
    server: SignedIdentityServer,
    claims: IdentityClaims,
    *,
    limits: Limits,
    clock: Clock = lambda: datetime.now(UTC),
    wire: httpx.AsyncBaseTransport | None = None,
) -> AsyncIterator[httpx.AsyncClient]:
    """An http client for an operator's server that signs every request with `claims`.

    Raises `DirectCallRefused` where no key is set up to sign with. The
    address is not pinned (it is the operator's), and no redirect is followed. `wire` is the
    transport under the signing, for tests.
    """
    try:
        signer = identity_signer(identity)
    except SigningKeyError:
        raise DirectCallRefused(NO_DIRECT_CALLS) from None
    if signer is None:
        raise DirectCallRefused(NO_DIRECT_CALLS)
    transport = SignedTransport(
        wire if wire is not None else httpx.AsyncHTTPTransport(verify=_trust(server)),
        origin=httpx.URL(server.url),
        signer=signer,
        claims=claims,
        clock=clock,
    )
    async with httpx.AsyncClient(
        transport=transport, trust_env=False, follow_redirects=False, timeout=limits.timeout_s
    ) as http:
        yield http


@asynccontextmanager
async def signed_session(
    identity: McpIdentitySettings,
    server: SignedIdentityServer,
    claims: IdentityClaims,
    *,
    limits: Limits,
    clock: Clock = lambda: datetime.now(UTC),
    wire: httpx.AsyncBaseTransport | None = None,
) -> AsyncIterator[McpToolSession]:
    """An initialised session with an operator's server, every request signed with `claims`."""
    async with signed_client(
        identity, server, claims, limits=limits, clock=clock, wire=wire
    ) as http:
        session = McpToolSession(
            http, target=server.url, token=None, max_response_bytes=limits.max_response_bytes
        )
        await session.initialize()
        yield session
