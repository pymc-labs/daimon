"""A direct call to an operator's server is signed for one person, fresh on every request, and
only where the operator opted in."""

from __future__ import annotations

import json
import uuid
from contextlib import AsyncExitStack
from datetime import UTC, datetime
from typing import Any

import httpx
import jwt
import pytest
from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.connections.model import Person
from daimon.core.connections.personal_route import NotYetRoute
from daimon.core.connections.signing import NIL_AGENT, NO_DIRECT_CALLS, SignedTransport
from daimon.core.connections.upstream import Refused, UpstreamDeps, open_upstream
from daimon.core.mcp_identity import (
    IdentityClaims,
    IdentitySigner,
    encode_seed,
    generate_signing_key,
)
from daimon.core.mcp_tool_call import McpToolSession
from daimon.core.stores.connections import ConnectionRow
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)
KEY = generate_signing_key()
URL = "https://records.example.com/mcp"
AUDIENCE = "https://records.example.com"
PERSON = Person(
    tenant_id=uuid.uuid4(),
    account_id=uuid.uuid4(),
    platform="discord",
    platform_user_id="u-1",
    workspace_id="g-1",
)


def _server(**changes: Any) -> SignedIdentityServer:
    fields: dict[str, Any] = {
        "name": "records",
        "url": URL,
        "issuer": "daimon-test",
        "audience": AUDIENCE,
        "direct_calls": True,
        "workspaces": frozenset({"discord:g-1"}),
    } | changes
    return SignedIdentityServer(**fields)


def _conn(signed_server: str | None = "records") -> ConnectionRow:
    return ConnectionRow(
        id=uuid.uuid4(),
        tenant_id=PERSON.tenant_id,
        key="records",
        name="Records",
        url=URL,
        sign_in="signed",
        signed_server=signed_server,
        key_ciphertext=None,
        changes="reads",
        skills="review",
        paused=False,
        added_by=None,
        created_at=NOW,
    )


class Operator:
    """An operator's server: it admits a request only with a token it has not seen before, at
    most 300 seconds long, for its own audience."""

    def __init__(self) -> None:
        self.identities: list[dict[str, Any]] = []
        self.requests = 0

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests += 1
        token = request.headers.get("authorization", "").removeprefix("Bearer ")
        try:
            claims: dict[str, Any] = jwt.decode(
                token,
                KEY.public_key(),
                algorithms=["EdDSA"],
                audience=AUDIENCE,
                issuer="daimon-test",
                options={"verify_exp": False, "verify_iat": False},
            )
        except jwt.PyJWTError:
            return httpx.Response(401)
        if claims["jti"] in {c["jti"] for c in self.identities} or (
            claims["exp"] - claims["iat"] > 300 or claims["exp"] < NOW.timestamp()
        ):
            return httpx.Response(401)
        self.identities.append(claims)
        message = json.loads(request.content)
        if message["method"] == "notifications/initialized":
            return httpx.Response(202)
        result: dict[str, Any] = {"tools": []} if message["method"] == "tools/list" else {}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})


def _deps(
    operator: Operator,
    *servers: SignedIdentityServer,
    key: bool = True,
    route: NotYetRoute | None = None,
) -> UpstreamDeps:
    return UpstreamDeps(
        sessions=async_sessionmaker[AsyncSession](),
        fernet=None,  # type: ignore[arg-type]  # a signed call never touches it
        identity=McpIdentitySettings(
            signing_key=SecretStr(encode_seed(KEY)) if key else None, servers=list(servers)
        ),
        route=route or NotYetRoute(),
        clock=lambda: NOW,
        wire=httpx.MockTransport(operator),
    )


async def test_a_direct_call_is_signed_for_the_person_and_fresh_on_every_request() -> None:
    operator = Operator()
    async with AsyncExitStack() as stack:
        session = await open_upstream(_deps(operator, _server()), PERSON, _conn(), stack=stack)
        assert isinstance(session, McpToolSession), session
        await session.list_tools()
        await session.list_tools()
    claims = operator.identities
    assert len(claims) == operator.requests == 4, "every request was admitted, the handshake too"
    assert len({c["jti"] for c in claims}) == 4, "no token is sent twice"
    first = claims[0]
    assert (first["agent"], first["sub"], first["ws"], first["aud"]) == (
        NIL_AGENT,
        "discord:u-1",
        "discord:g-1",
        AUDIENCE,
    )
    assert not {"chat", "channel", "msg", "room", "routine", "wake"} & first.keys(), (
        "nothing in the token could pass for an agent's turn"
    )
    assert all(c["exp"] - c["iat"] <= 300 for c in claims), "the lifetime is the door's limit"


@pytest.mark.parametrize(
    "case",
    ["opt_out", "other_workspace", "bearer_entry", "no_key", "unknown_entry", "spaces_exclude"],
)
async def test_a_direct_call_is_refused_and_nothing_is_sent_unless_the_operator_allows_it(
    case: str,
) -> None:
    class Narrow(NotYetRoute):
        async def spaces_servers(self, *_: object, **__: object) -> frozenset[str]:
            return frozenset({"other"})

    operator = Operator()
    server = _server()
    conn = _conn()
    key, route = True, None
    if case == "opt_out":
        server = _server(direct_calls=False)
    elif case == "other_workspace":
        server = _server(workspaces=frozenset({"discord:g-2"}))
    elif case == "bearer_entry":
        server = SignedIdentityServer(
            name="records",
            url=URL,
            auth="bearer",
            workspaces=frozenset({"discord:g-1"}),
            agents=("a",),
        )
    elif case == "no_key":
        key = False
    elif case == "unknown_entry":
        conn = _conn("missing")
    else:
        route = Narrow()
    deps = _deps(operator, server, key=key, route=route)
    async with AsyncExitStack() as stack:
        refused = await open_upstream(deps, PERSON, conn, stack=stack)
    assert refused == Refused(NO_DIRECT_CALLS), case
    assert operator.requests == 0, "no request, signed or not, left Daimon"


async def test_a_signed_request_goes_only_to_the_servers_own_address() -> None:
    sent: list[httpx.Request] = []

    async def inner(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(200)

    transport = SignedTransport(
        httpx.MockTransport(inner),
        origin=httpx.URL(URL),
        signer=IdentitySigner(KEY),
        claims=IdentityClaims(iss="i", aud="a", agent=NIL_AGENT),
        clock=lambda: NOW,
    )
    async with httpx.AsyncClient(transport=transport) as http:
        await http.get(URL)
        with pytest.raises(httpx.UnsupportedProtocol):
            await http.get("https://elsewhere.example.com/mcp")
    assert len(sent) == 1, "the other address got nothing"


def test_only_a_signed_server_can_take_direct_calls() -> None:
    with pytest.raises(ValueError, match="direct_calls needs a signed server"):
        SignedIdentityServer(
            name="records",
            url=URL,
            auth="bearer",
            workspaces=frozenset({"discord:g-1"}),
            agents=("a",),
            direct_calls=True,
        )
