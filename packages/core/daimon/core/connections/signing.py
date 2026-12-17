"""Sign a person's direct call to an operator's server: one fresh token per request.

A direct call comes from a person's coding tool, not from an agent's turn. Its token names the
server (`aud`), the person (`sub`) and their workspace (`ws`), and the nil agent: the claim
shape `caller_claims` builds for no caller it knows, so it can never pass for an agent's token.
It carries no `chat` claim, no place and no routine.

Only an operator entry that is a signed server and has opted in (`direct_calls`) is ever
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
from daimon.core.connections.model import Person
from daimon.core.mcp_identity import (
    IdentityClaims,
    IdentitySigner,
    SigningKeyError,
    load_signing_key,
)
from daimon.core.mcp_tool_call import Limits, McpToolSession

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

NIL_AGENT: Final = str(uuid.UUID(int=0))

NO_DIRECT_CALLS: Final = "This server is not open to coding tools here. Ask whoever runs Daimon."

Clock = Callable[[], datetime]


class DirectCallRefused(Exception):
    """The entry cannot be called directly for this person; `str(err)` is the plain refusal."""


def direct_claims(server: SignedIdentityServer, person: Person) -> IdentityClaims:
    """The claims of one direct call, or `DirectCallRefused`.

    Refused unless the entry is a signed server with `direct_calls` and, when it names
    workspaces, the person's own is one of them. A person with no workspace is refused:
    their token could not say where they are.
    """
    workspace = (
        f"{person.platform}:{person.workspace_id}" if person.workspace_id is not None else None
    )
    if (
        server.auth != "signed"
        or not server.direct_calls
        or workspace is None
        or (server.workspaces is not None and workspace not in server.workspaces)
    ):
        raise DirectCallRefused(NO_DIRECT_CALLS)
    return IdentityClaims(
        iss=server.issuer,
        aud=server.audience,
        agent=NIL_AGENT,
        sub=f"{person.platform}:{person.platform_user_id}",
        ws=workspace,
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
    person: Person,
    *,
    limits: Limits,
    clock: Clock = lambda: datetime.now(UTC),
    wire: httpx.AsyncBaseTransport | None = None,
) -> AsyncIterator[httpx.AsyncClient]:
    """An http client for an operator's server that signs every request for `person`.

    Raises `DirectCallRefused` when the entry or the key does not allow a direct call. The
    address is not pinned (it is the operator's), and no redirect is followed. `wire` is the
    transport under the signing, for tests.
    """
    claims = direct_claims(server, person)
    if identity.signing_key is None:
        raise DirectCallRefused(NO_DIRECT_CALLS)
    try:
        key = load_signing_key(identity.signing_key.get_secret_value())
    except SigningKeyError:
        raise DirectCallRefused(NO_DIRECT_CALLS) from None
    transport = SignedTransport(
        wire if wire is not None else httpx.AsyncHTTPTransport(verify=_trust(server)),
        origin=httpx.URL(server.url),
        signer=IdentitySigner(key),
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
    person: Person,
    *,
    limits: Limits,
    clock: Clock = lambda: datetime.now(UTC),
    wire: httpx.AsyncBaseTransport | None = None,
) -> AsyncIterator[McpToolSession]:
    """An initialised session with an operator's server, signed for `person` on every request."""
    async with signed_client(
        identity, server, person, limits=limits, clock=clock, wire=wire
    ) as http:
        session = McpToolSession(
            http, target=server.url, token=None, max_response_bytes=limits.max_response_bytes
        )
        await session.initialize()
        yield session
