"""A signed server, asked for a turn that runs on OpenAI, Gemini or a self-hosted harness.

A Claude session holds its own credential for each signed server. Such a host holds one
credential, its turn's own, and never gets another: `connector_relay` checks that one, and
this module says who it names, in the terms Claude's route uses. `SignedServers` then takes
the same decision and signs, inside Daimon, for every request of the connection. The
provider and the model see tool lists and results only.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Final, cast

import httpx
from daimon.adapters.mcp.auth.verifier import TOKEN_LABEL_CLAIM
from daimon.adapters.mcp.identity_relay import (
    REFUSED_TEXT,
    NotSent,
    SignedCaller,
    SignedRequest,
    SignedServers,
    caller_source,
    response_headers,
)
from daimon.core.caller import Attributed, SessionTurn
from daimon.core.config import DoorServer, SignedIdentityServer
from daimon.core.mcp_auth import TEMPLATE_TURN_LABELS, chat_token_label
from daimon.core.mcp_hold import HOLD_CLAIM
from daimon.core.mcp_identity import (
    RelayBinding,
    provider_dm_routine_binding,
    provider_dm_routine_facts_shape,
    relay_server_name,
    routine_destination_key,
)
from daimon.core.mcp_tool_call import INTERACTIVE_LIMITS, McpToolSession
from daimon.core.pressed_call import PressedCall, pressed_turn
from daimon.core.routine_approval import revision_now
from daimon.core.signed_server_access import LIST_REFUSALS
from daimon.core.stores.lead_intake import fire_revision
from daimon.core.stores.routines import get_routine
from pydantic import JsonValue

if TYPE_CHECKING:
    from daimon.adapters.mcp.connector_relay import RelayTurn
    from daimon.core.stores.domain import TurnOriginRow
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOT_LISTED_TEXT: Final = (
    "This agent isn't allowed to use this server. Signing in again won't change that. "
    "An admin can check which agents the server allows."
)
BUSY_TEXT: Final = "This server isn't available right now. Try again later."


class SignedRefused(Exception):
    """The server got nothing. `reason` is for a log line, `text` for the agent."""

    def __init__(self, reason: str, *, text: str = REFUSED_TEXT) -> None:
        super().__init__(reason)
        self.reason, self.text = reason, text


def _refusal(refused: NotSent) -> SignedRefused:
    if refused.reason in LIST_REFUSALS:
        return SignedRefused(refused.reason, text=NOT_LISTED_TEXT)
    if refused.response.status_code >= 500:
        return SignedRefused(refused.reason, text=BUSY_TEXT)
    return SignedRefused(refused.reason)


@dataclass(frozen=True)
class ProviderDMJob:
    """The one kind a verified credential with DM-job facts can name."""

    routine_id: uuid.UUID
    execution_id: uuid.UUID
    facts: Mapping[str, object]


def classify_provider_dm_job(
    claims: Mapping[str, object], turn: RelayTurn | None, *, enabled: bool
) -> ProviderDMJob | SignedRefused | None:
    """Classify DM facts once, before any receiving route chooses a caller."""
    if "dm_routine" not in claims:
        return None
    if not enabled or turn is None:
        return SignedRefused("caller_not_proven")
    if not turn.carded:
        return SignedRefused("routine_malformed")
    routine, execution, facts = (
        claims.get("routine_id"),
        claims.get("execution_id"),
        claims["dm_routine"],
    )
    if not provider_dm_routine_facts_shape(turn.carded, routine, execution, facts):
        return SignedRefused("routine_malformed")
    assert isinstance(routine, str) and isinstance(execution, str)
    assert isinstance(facts, Mapping)
    if turn.execution_id != uuid.UUID(execution):
        return SignedRefused("caller_not_proven")
    return ProviderDMJob(
        uuid.UUID(routine), uuid.UUID(execution), cast("Mapping[str, object]", facts)
    )


async def provider_caller(
    sessions: async_sessionmaker[AsyncSession],
    turn: RelayTurn,
    origin: TurnOriginRow,
    claims: Mapping[str, object],
    *,
    now: datetime,
    dm_facts: bool = False,
    pressed: PressedCall | None = None,
    dm_job: ProviderDMJob | SignedRefused | None = None,
) -> SignedCaller:
    """Who the turn's own credential names, as a Claude session's credential would name them.

    A person's turn or a wake is its own record (`origin`, read now under the credential's
    grant). A routine's run or a workflow's step is named by its mark, never by its record:
    `caller.verify` proves the live fire or step, as on Claude. A pressed card's one-shot
    credential is named by its card (`pressed_call.pressed_turn`), read again each time;
    `pressed` is the call it is about to make. Raises `SignedRefused` for a turn that no
    Claude session could have.
    """
    dm_job = classify_provider_dm_job(claims, turn, enabled=dm_facts) if dm_job is None else dm_job
    if isinstance(dm_job, SignedRefused):
        raise dm_job
    if turn.shared:
        # On Claude a shared thread's session gets no credential of any one person's.
        raise SignedRefused("shared_turn")
    if turn.held:
        # Before the label: a held credential has one of its own.
        raise SignedRefused("held_session")
    person = claims.get("platform_user_id")
    owner = person if isinstance(person, str) else None
    found = SessionTurn()
    if dm_job is not None:
        if turn.confirmed_call_id is not None or not _is_turns_own(
            turn, claims.get(TOKEN_LABEL_CLAIM)
        ):
            raise SignedRefused("caller_not_proven")
        binding = await _routine_binding(sessions, turn, origin, claims, owner=owner, dm_job=dm_job)
        found = SessionTurn(origin, granted=True)
    elif turn.confirmed_call_id is not None:
        # Its label is a one-shot credential's own (`host_calls`): the card is the proof.
        asked = (
            await pressed_turn(sessions, origin, pressed, now=now)
            if pressed is not None
            and claims.get("routine_id") is None
            and turn.workflow_run_id is None
            else None
        )
        if asked is None:
            raise SignedRefused("call_not_approved")
        binding, found = RelayBinding(origin.responder_name), asked
    elif not _is_turns_own(turn, claims.get(TOKEN_LABEL_CLAIM)):
        raise SignedRefused("not_a_template_turn", text=NOT_LISTED_TEXT)
    elif claims.get("routine_id") is not None:
        binding = await _routine_binding(sessions, turn, origin, claims, owner=owner, dm_job=dm_job)
    elif turn.workflow_run_id is not None:
        binding = RelayBinding(
            origin.responder_name,
            workflow_run_id=turn.workflow_run_id,
            owner=owner,
            execution=turn.execution_id,
        )
    else:
        binding = RelayBinding(origin.responder_name)
        found = SessionTurn(origin, granted=True)
    source = caller_source(
        claims,
        tenant_id=turn.tenant_id,
        account_id=turn.account_id,
        agent_id=turn.agent_id,
        binding=binding,
    )
    return SignedCaller(source, hold=claims.get(HOLD_CLAIM), provider_turn=found)


def _is_turns_own(turn: RelayTurn, label: object) -> bool:
    """Whether the registry holds the credential as one an agent's own turn minted. A
    self-hosted turn's is a chat credential, and `relay_turn` tells it from a Claude session's
    by the claim only `selfhosted_tools.mint_turn_mcp_authorization` has signed."""
    if turn.carded:
        return label in TEMPLATE_TURN_LABELS
    return turn.token_jti is not None and label == chat_token_label(turn.token_jti)


async def _routine_binding(
    sessions: async_sessionmaker[AsyncSession],
    turn: RelayTurn,
    origin: TurnOriginRow,
    claims: Mapping[str, object],
    *,
    owner: str | None,
    dm_job: ProviderDMJob | None,
) -> RelayBinding:
    """The run's routine, owner and destination, while the routine is as its fire began.

    A Claude run's credential carries the destination it started with. This one carries the
    fire, whose recorded revision covers owner, agent, prompt and destination: an edit since
    names no run.
    """
    try:
        routine_id = uuid.UUID(str(claims["routine_id"]))
    except ValueError:
        raise SignedRefused("routine_malformed") from None
    if turn.execution_id is None or turn.workflow_run_id is not None:
        raise SignedRefused("routine_malformed")
    async with sessions() as session:
        started = await fire_revision(session, turn.tenant_id, routine_id, turn.execution_id)
        row = await get_routine(session, routine_id, tenant_id=turn.tenant_id)
        if started is None or row is None or await revision_now(session, row) != started:
            raise SignedRefused("caller_not_proven" if dm_job is not None else "routine_changed")
    if dm_job is not None:
        bound = provider_dm_routine_binding(
            origin.responder_name,
            routine_id,
            turn.execution_id,
            dm_job.facts,
            provider_turn=turn.carded,
        )
        if bound is None:
            raise SignedRefused("routine_malformed")
        return bound
    return RelayBinding(
        origin.responder_name,
        routine_id=routine_id,
        owner=owner,
        destination=routine_destination_key(row),
        execution=turn.execution_id,
    )


@dataclass(frozen=True)
class SignedReach:
    """One turn's way to one signed server. `caller` reads the turn again for every
    request, so an ended turn or a changed room stops the next one."""

    signed: SignedServers
    server: SignedIdentityServer
    caller: Callable[[], Awaitable[SignedCaller]]

    async def check(self, method: str, params: Mapping[str, JsonValue]) -> Attributed:
        """Decide on the request itself before anything opens the server: a refusal sends it
        nothing, not even a handshake. Returns who asks. Raises `SignedRefused`."""
        asked = {name: params[name] for name in ("name", "arguments") if name in params}
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": asked}).encode()

        async def read_body() -> bytes:
            return body

        decided = await self.signed.decide(
            self.server, await self.caller(), SignedRequest("POST", {}, read_body)
        )
        if isinstance(decided, NotSent):
            raise _refusal(decided)
        return decided.who

    @asynccontextmanager
    async def open(self) -> AsyncIterator[McpToolSession]:
        """An initialised MCP session with the server, each request decided and signed."""
        async with httpx.AsyncClient(transport=_Signing(self), trust_env=False) as http:
            session = McpToolSession(
                http,
                target=self.server.url,
                token=None,
                max_response_bytes=INTERACTIVE_LIMITS.max_response_bytes,
            )
            await session.initialize()
            yield session


class _Signing(httpx.AsyncBaseTransport):
    """Sends each request through `SignedServers`, which has the server's own client."""

    def __init__(self, reach: SignedReach) -> None:
        self._reach = reach

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        reach, body = self._reach, await request.aread()

        async def read_body() -> bytes:
            return body

        decided = await reach.signed.decide(
            reach.server,
            await reach.caller(),
            SignedRequest(request.method, request.headers, read_body),
        )
        if isinstance(decided, NotSent):
            raise _refusal(decided)
        answer = await reach.signed.send(decided)
        if isinstance(answer, NotSent):
            raise _refusal(answer)
        return httpx.Response(
            answer.status_code, headers=response_headers(answer), stream=_Answer(answer)
        )


class _Answer(httpx.AsyncByteStream):
    def __init__(self, response: httpx.Response) -> None:
        self._response = response

    async def __aiter__(self) -> AsyncIterator[bytes]:
        async for chunk in self._response.aiter_bytes():
            yield chunk

    async def aclose(self) -> None:
        await self._response.aclose()


def signed_server(
    signed: SignedServers | None, url: str, *, public_url: str
) -> SignedIdentityServer:
    """The server a signed address names: its name comes from the address, never from what
    the agent calls the connector. Raises `SignedRefused` when this deployment serves none."""
    name = relay_server_name(url, public_url)
    server = signed.servers.get(name) if signed is not None and name is not None else None
    if server is None:
        raise SignedRefused("unknown_server", text=NOT_LISTED_TEXT)
    if isinstance(server, DoorServer):
        # An attached server has its own route.
        raise SignedRefused("receiver_not_ready")
    return server


__all__ = [
    "BUSY_TEXT",
    "NOT_LISTED_TEXT",
    "SignedReach",
    "SignedRefused",
    "provider_caller",
    "signed_server",
]
