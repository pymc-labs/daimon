"""Authorize one personal request before exchange."""

from __future__ import annotations

import asyncio
from asyncio import sleep
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from functools import partial
from hashlib import sha256
from typing import Literal
from uuid import UUID
from weakref import ReferenceType, ref

import httpx
from anthropic import AnthropicError, AsyncAnthropic
from daimon.adapters.mcp.door_transport import (
    DoorRequest,
    encode_door_body,
    normalize_door_body,
    request_envelope,
    supported_door_protocol,
)
from daimon.adapters.mcp.personal_access import (
    personal_read_names,
    personal_tool_decision,
    personal_tool_refusal,
)
from daimon.core.agent_chat_requester import driver_signed_in
from daimon.core.anthropic_guard import AnthropicDisabled
from daimon.core.config import DoorServer, Settings
from daimon.core.db_transient import is_database_io_failure
from daimon.core.defaults.ma_index import list_agents_by_tenants
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.door_approval import Decision
from daimon.core.door_execution import (
    ExecutionRefused,
    PersonalIdentityChanged,
    Sessions,
    locked_personal_read,
)
from daimon.core.door_registration import PersonalRegistration, personal_registration
from daimon.core.door_selection import door_declaration
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.personal_access import (
    ConfirmedPersonalScope,
    PersonalEvidenceRequest,
    PersonalScope,
    personal_read_document,
    personal_write_document,
)
from daimon.core.scope import DeploymentDefault
from daimon.core.signed_evidence import (
    evidence_window_live,
    finite_number,
    valid_evidence_timestamp,
)
from daimon.core.stores.audience_facts import FACTS_WAIT_POLL_S, FACTS_WAIT_S
from daimon.core.stores.identity import PersonalIdentity, personal_identity
from daimon.core.stores.session_settle_state import find_agent_chat_session
from daimon_door import (
    CardWrite,
    Document,
    FileGrantWrite,
    JsonValue,
    document_text,
    may_run_under_sitting,
    needs_exact_card,
    read_document,
)
from mux.contracts.errors import MuxError
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True, weakref_slot=True, repr=False)
class AgentChatDriver:
    """The person signed in to the hub who drives an agent-chat session's latest turn."""

    tenant_id: UUID
    account_id: UUID
    platform_user_id: str
    agent_id: UUID
    grant: str
    expires_at: datetime

    async def confirm(self, sessions: Sessions) -> bool:
        async with sessions() as db:
            found = await find_agent_chat_session(db, grant=self.grant, account_id=self.account_id)
        return found is not None and await driver_signed_in(
            sessions, managed_session_id=found.managed_session_id, unplaced=True
        )


@dataclass(frozen=True, slots=True, weakref_slot=True, repr=False)
class HubPerson:
    """The person signed in to the hub, confirming a change one agent prepared for them, or
    calling from their own app (no agent)."""

    tenant_id: UUID
    account_id: UUID
    platform_user_id: str
    agent_id: UUID | None
    expires_at: datetime


type Entrance = AgentChatDriver | HubPerson
type Reason = Literal[
    "invalid",
    "membership",
    "unavailable",
    "connection",
    "spaces_off",
    "tool",
    "changed",
    "driver",
]


class PersonalRefused(Exception):
    def __init__(
        self,
        reason: Reason,
        detail: dict[str, JsonValue] | None = None,
    ) -> None:
        super().__init__(reason)
        self.reason: Reason = reason
        self.detail = detail


@dataclass(frozen=True, slots=True, repr=False)
class _Binding:
    expires_at: datetime
    fingerprint: bytes
    identity: PersonalIdentity
    target: PersonalRegistration
    authority: ReferenceType[Entrance] = field(compare=False)


@dataclass(frozen=True, slots=True, repr=False)
class PersonalDecision:
    binding: _Binding
    protocol: str
    body: bytes
    server: DoorServer
    scope: PersonalScope
    reads: tuple[str, ...]
    audience: str | None
    credential_deadline: float
    deadline: float

    @property
    def admitted(self) -> DoorRequest:
        return DoorRequest(request_envelope(self.body), self.protocol)

    @property
    def document(self) -> Document | None:
        return None if self.audience is None else read_document(self.audience)


type FileUse = Literal["file", "facts"]
type Step = Callable[[AsyncSession, PersonalDecision], Awaitable[None]]


async def _run_step(step: Step, decision: PersonalDecision, db: AsyncSession) -> None:
    await step(db, decision)


def _normalize(admitted: DoorRequest) -> tuple[DoorRequest, bytes]:
    if not supported_door_protocol(admitted.protocol):
        raise PersonalRefused("unavailable")
    try:
        body = encode_door_body(normalize_door_body(admitted.body))
        return DoorRequest(request_envelope(body), admitted.protocol), body
    except (ValueError, TypeError, RecursionError):
        raise PersonalRefused("unavailable") from None


async def _authenticate(
    sessions: Sessions,
    entrance: Entrance,
    token: str,
    target: PersonalRegistration,
) -> _Binding:
    if isinstance(entrance, AgentChatDriver) and not await entrance.confirm(sessions):
        raise PersonalRefused("driver")
    if not valid_evidence_timestamp(entrance.expires_at):
        raise PersonalRefused("invalid")
    async with sessions() as db:
        identity = await personal_identity(
            db, tenant_id=entrance.tenant_id, account_id=entrance.account_id
        )
    if isinstance(identity, str):
        raise PersonalRefused("membership")
    if (
        identity.platform != target.platform
        or identity.workspace_id != target.workspace_id
        or identity.platform_user_id != entrance.platform_user_id
    ):
        raise PersonalRefused("membership")
    fingerprint = sha256(token.encode("utf-8")).digest()
    return _Binding(entrance.expires_at, fingerprint, identity, target, ref(entrance))


def _require_live(deadline: float) -> None:
    if not evidence_window_live(deadline):
        raise PersonalRefused("unavailable")


def _needs_open_file(request: DoorRequest) -> dict[str, JsonValue]:
    message = "Nothing changed. This works on one file you open from a Daimon conversation."
    return {
        "jsonrpc": "2.0",
        "id": request.body["id"],
        "error": {"code": -32003, "message": message, "data": {"changed": False}},
    }


def _admit(
    evidence: ConfirmedPersonalScope,
    server: DoorServer,
    tool: str | None,
    request: DoorRequest,
    approved: CardWrite | FileGrantWrite | None,
    file_use: FileUse | None,
) -> tuple[tuple[str, ...], str | None]:
    tools = evidence.scope.tools
    declared = None if tool is None else server.door.from_apps.get(tool)
    if (declared if declared in ("file", "facts") else None) != file_use:
        # Only the file desk asks for a tool that works on an opened file, or for a file's facts.
        raise PersonalRefused("tool", _needs_open_file(request))
    if approved is not None:
        # An "ask" rule is met by the person's confirmation; a deny never is.
        kind = None if tool is None else dict(server.door.tools).get(tool)
        fits = may_run_under_sitting if isinstance(approved, FileGrantWrite) else needs_exact_card
        if tool is None or tool in tools.denied or not fits(kind):
            raise PersonalRefused("tool")
        document = personal_write_document(evidence, approved)
        if not isinstance(document, Document):
            raise PersonalRefused("unavailable")
        return (), document_text(document)
    if tool is None:
        reads = personal_read_names(
            server.door,
            denied=tools.denied,
            asks=tools.asks,
            operator_writes=tools.operator_writes,
        )
        return reads, None

    decision = personal_tool_decision(
        server.door,
        tool,
        denied=tools.denied,
        asks=tools.asks,
        operator_writes=tools.operator_writes,
    )
    if decision is not Decision.READ:
        request_id = request.body["id"]
        assert isinstance(request_id, int | str)
        refusal = personal_tool_refusal(
            request_id,
            server.door,
            tool,
            denied=tools.denied,
            asks=tools.asks,
            operator_writes=tools.operator_writes,
        )
        raise PersonalRefused("tool", refusal)

    document = personal_read_document(evidence)
    if not isinstance(document, Document):
        raise PersonalRefused("unavailable")
    return (tool,), document_text(document)


async def _observe(
    sessions: Sessions,
    settings: Settings,
    discord: DiscordAdmission,
    client: AsyncAnthropic | None,
    deployment: DeploymentDefault,
    entrance: Entrance,
    token: str,
    target: PersonalRegistration,
    admitted: DoorRequest,
    ready_by: float,
    approved: CardWrite | FileGrantWrite | None,
    step: Step | None,
    file_use: FileUse | None,
    any_agent: bool,
) -> PersonalDecision:
    request, body = _normalize(admitted)
    protocol = request.protocol
    tool: str | None = None
    arguments: dict[str, object] | None = None
    if request.body["method"] == "tools/call":
        params = request.body["params"]
        assert isinstance(params, dict)
        name, values = params["name"], params["arguments"]
        assert isinstance(name, str) and isinstance(values, dict)
        tool = name
        arguments = dict[str, object](values)

    pinned: _Binding | None = None
    credential_end: float | None = None
    while True:
        limit = ready_by if credential_end is None else min(ready_by, credential_end)
        _require_live(limit)
        if pinned is not None and pinned.authority() is not entrance:
            raise PersonalRefused("membership")
        binding = await _authenticate(sessions, entrance, token, target)
        if pinned is not None and binding != pinned:
            raise PersonalRefused("membership")
        pinned = binding
        identity = binding.identity
        agents = await list_agents_by_tenants(
            client,
            tenant_ids=(identity.tenant_id,),
            records=sessions,
        )
        selected = personal_registration(
            settings,
            platform=identity.platform,
            workspace_id=identity.workspace_id,
            server=target.registration.name,
        )
        if selected != target:
            raise PersonalRefused("connection")
        declaration = door_declaration(settings, target.registration)
        if declaration is None:
            raise PersonalRefused("connection")
        server = declaration.model_copy(deep=True)
        observed = await discord.read(
            tenant_id=identity.tenant_id, guild_id=identity.workspace_id, ready_by=limit
        )
        if isinstance(observed, str):
            raise PersonalRefused("membership" if observed == "denied" else "unavailable")
        evidence_request = PersonalEvidenceRequest(
            identity,
            target,
            settings,
            tuple(agents[identity.tenant_id]),
            deployment,
            tool,
            arguments,
            observed,
            callers=frozenset(
                agent.id
                for agent in agents[identity.tenant_id]
                if derive_agent_uuid(tenant_id=identity.tenant_id, ma_agent_id=agent.id)
                == entrance.agent_id
            )
            if any_agent
            else None,
        )
        _require_live(limit)
        outcome: PersonalDecision | None = None
        async with locked_personal_read(
            sessions,
            tenant_id=identity.tenant_id,
            account_id=identity.account_id,
            principal_id=identity.principal_id,
            platform_user_id=identity.platform_user_id,
            deadline=limit,
        ) as locked:
            end = await locked.lock_hub(binding.expires_at)
            _require_live(end)
            credential_end = end if credential_end is None else min(credential_end, end)
            await locked.lock_identity(identity)
            result = await locked.evidence(evidence_request)
            if not isinstance(result, str):
                confirmed_end = result.credential_deadline
                if confirmed_end is None or not finite_number(confirmed_end):
                    raise PersonalRefused("unavailable")
                if entrance.agent_id is not None and entrance.agent_id not in {
                    derive_agent_uuid(tenant_id=identity.tenant_id, ma_agent_id=agent)
                    for agent in result.scope.tools.agents
                }:
                    # The agent that calls must itself be one this person may use here.
                    raise PersonalRefused("connection")
                credential_end = min(credential_end, confirmed_end)
                reads, audience = _admit(result, server, tool, request, approved, file_use)
                deadline = min(limit, credential_end, result.deadline)
                outcome = PersonalDecision(
                    binding,
                    protocol,
                    body,
                    server,
                    result.scope,
                    reads,
                    audience,
                    credential_end,
                    deadline,
                )
                _require_live(deadline)
                if step is not None:
                    await locked.record(partial(_run_step, step, outcome))
            elif result != "synchronizing":
                if result == "connection":
                    raise PersonalRefused("connection")
                if result == "spaces_off":
                    raise PersonalRefused("spaces_off")
                if result in ("membership", "link"):
                    raise PersonalRefused("membership")
                raise PersonalRefused("unavailable")

        if outcome is not None:
            _require_live(outcome.deadline)
            return outcome
        limit = min(limit, credential_end)
        _require_live(limit - FACTS_WAIT_POLL_S)
        await sleep(FACTS_WAIT_POLL_S)


async def decide_personal(
    sessions: Sessions,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    client: AsyncAnthropic | None,
    deployment: DeploymentDefault,
    entrance: Entrance,
    token: str,
    target: PersonalRegistration,
    admitted: DoorRequest,
    approved: CardWrite | FileGrantWrite | None = None,
    step: Step | None = None,
    file_use: FileUse | None = None,
    any_agent: bool = False,
) -> PersonalDecision:
    """Decide one request. `step` is written in the same transaction, under the same locks, as
    the last check, so it commits only if everything still holds. `any_agent` is a call through
    the connection: the declaration's list of agents does not count, and only the entrance's own
    agent's rules do."""
    started = asyncio.get_running_loop().time()
    ready_by = started + FACTS_WAIT_S
    try:
        if not finite_number(started) or started < 0 or not finite_number(ready_by):
            raise PersonalRefused("unavailable")
        async with asyncio.timeout_at(ready_by):
            return await _observe(
                sessions,
                settings,
                discord,
                client,
                deployment,
                entrance,
                token,
                target,
                admitted,
                ready_by,
                approved,
                step,
                file_use,
                any_agent,
            )
    except PersonalRefused:
        raise
    except PersonalIdentityChanged:
        raise PersonalRefused("membership") from None
    except ExecutionRefused as error:
        if error.reason == "changed":
            raise PersonalRefused("membership") from None
        if error.reason == "expired":
            raise PersonalRefused("invalid") from None
        raise PersonalRefused("unavailable") from None
    except Exception as error:
        operational = (AnthropicDisabled, AnthropicError, MuxError, httpx.HTTPError)
        if not isinstance(error, operational) and not is_database_io_failure(error):
            raise
        raise PersonalRefused("unavailable") from None
