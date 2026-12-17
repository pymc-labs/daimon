"""A door connection is dialled through the personal-sign-in seam; until it is built, it is
refused in plain words."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime

import httpx
from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.connections.model import Person
from daimon.core.connections.personal_route import NotYetRoute, PersonalRoute
from daimon.core.connections.upstream import Refused, UpstreamDeps, open_upstream
from daimon.core.mcp_identity import encode_seed, generate_signing_key
from daimon.core.mcp_tool_call import McpToolSession
from daimon.core.stores.connections import ConnectionRow
from daimon.testing.crypto import make_fernet
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)
PERSON = Person(uuid.uuid4(), uuid.uuid4(), "discord", "u-1", "g-1")
DOOR = ConnectionRow(
    id=uuid.uuid4(),
    tenant_id=PERSON.tenant_id,
    key="vault",
    name="Vault",
    url="https://vault.example.com/mcp",
    sign_in="door",
    signed_server="vault",
    key_ciphertext=None,
    changes="reads",
    skills="review",
    paused=False,
    added_by=None,
    created_at=NOW,
)


def _deps(route: PersonalRoute) -> UpstreamDeps:
    server = SignedIdentityServer(
        name="vault", url=DOOR.url, issuer="i", audience="https://vault.example.com"
    )
    return UpstreamDeps(
        sessions=async_sessionmaker[AsyncSession](),
        fernet=make_fernet(),
        identity=McpIdentitySettings(
            signing_key=SecretStr(encode_seed(generate_signing_key())), servers=[server]
        ),
        route=route,
        clock=lambda: NOW,
    )


async def test_a_door_connection_is_refused_until_personal_sign_in_exists() -> None:
    async with AsyncExitStack() as stack:
        refused = await open_upstream(_deps(NotYetRoute()), PERSON, DOOR, stack=stack)
    assert refused == Refused("Door sign-in is not set up yet.")
    assert (
        await NotYetRoute().spaces_servers(async_sessionmaker[AsyncSession](), PERSON, now=NOW)
        is None
    ), "until Spaces land they narrow nothing"


async def test_a_door_connection_is_dialled_through_the_route_for_that_person() -> None:
    seen: list[tuple[str, Person]] = []
    dialled = McpToolSession(httpx.AsyncClient(), target=DOOR.url, token=None)

    class Route(NotYetRoute):
        @asynccontextmanager
        async def door_session(  # type: ignore[override]
            self, server: SignedIdentityServer, person: Person, *, now: datetime
        ) -> AsyncIterator[McpToolSession]:
            seen.append((server.name, person))
            yield dialled

    async with AsyncExitStack() as stack:
        opened = await open_upstream(_deps(Route()), PERSON, DOOR, stack=stack)
    assert opened is dialled and seen == [("vault", PERSON)]
