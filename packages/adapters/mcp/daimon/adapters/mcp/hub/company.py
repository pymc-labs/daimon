"""Company data in the list of connections: the receivers a person may read from a coding
tool, and the line an agent's list ends with while its session holds one.

Every list and every read is decided by the receiver's own `decide_personal`, once per
request, and sent by its own `exchange_personal`; nothing here adds a rule or skips one. A
person it refuses gets the answer for a name that does not exist, and a failure is told only
to someone who may read there. Of a receiver, only the operator's name for it is ever shown.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Final

import httpx
import structlog
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.connection_tools import Connection, Found, Source
from daimon.adapters.mcp.door_transport import DoorRequest
from daimon.adapters.mcp.hub.identity import HubIdentity
from daimon.adapters.mcp.personal_decision import PersonalDecision, PersonalRefused
from daimon.adapters.mcp.personal_relay import exchange_personal, refusal_answer
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.company_data import (
    _INITIALIZE,  # pyright: ignore[reportPrivateUsage]
    _INITIALIZED,  # pyright: ignore[reportPrivateUsage]
    _LIST,  # pyright: ignore[reportPrivateUsage]
    HubLogin,
    _Decide,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.connections.agent_use import UNKNOWN
from daimon.core.connections.calls import Result
from daimon.core.connections.decide import Via
from daimon.core.connections.model import Offered
from daimon.core.door_comparison import installed_door_registration
from daimon.core.door_registration import (
    PersonalRegistration,
    eligible_door_registrations,
    personal_registrations,
)
from daimon.core.door_selection import door_declaration
from daimon.core.hub_identity import HubTenant
from daimon.core.mcp_identity import IdentitySigner
from daimon.core.mcp_rpc import PROTOCOL_VERSION
from daimon.core.stores.domain import HostedReceiverOriginRow
from daimon.core.stores.thread_sessions import get_live_thread_session, thread_id_for_chat_grant
from daimon.core.stores.turn_origins import get_session_origin
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_access_token
from pydantic import JsonValue

log = structlog.get_logger(__name__)

AGENT_NOTE: Final = "Company data: use its own tools, already in this conversation."
CHANGES_IN_CHAT: Final = "Changes to company data are made in chat with an agent."
_ONLY_READS: Final = "This only reads. Call use_tool with the same values."
_UNCHECKED: Final = "Some connections could not be checked. Try again later."


def _denied(refused: PersonalRefused) -> bool:
    """The person may not know of it, as against a failure or a tool they may not run."""
    return refusal_answer(refused.reason)[0] == 403


def _told(refused: PersonalRefused) -> ToolError:
    if _denied(refused):
        return ToolError(UNKNOWN)
    if refused.reason == "tool" and isinstance(refused.detail, dict):
        error = refused.detail["error"]
        assert isinstance(error, dict)
        return ToolError(str(error["message"]))
    return ToolError(refusal_answer(refused.reason)[1])


@dataclass(frozen=True, slots=True)
class CompanyData:
    """What the hub needs to ask the receivers' own functions."""

    runtime: McpRuntime
    decide: _Decide
    signer: IdentitySigner
    transport: httpx.AsyncBaseTransport | None = None

    def of(
        self, identity: HubIdentity, tenants: Sequence[HubTenant], beside: Sequence[Connection]
    ) -> _Company | None:
        """The receivers of `tenants`, each with a handle that is no name of `beside`."""
        access = get_access_token()
        if access is None or access.expires_at is None:
            return None  # A sign-in the receiver would refuse before looking at any name.
        login = HubLogin(self.runtime.session_factory, identity, access.expires_at)
        workspaces = {t.workspace_id: t.workspace_name for t in tenants}
        taken = {name.casefold() for c in beside for name in (c.handle, *c.names)}
        receivers: list[_Receiver] = []
        for target in personal_registrations(self.runtime.settings):
            if target.platform != identity.platform or target.workspace_id not in workspaces:
                continue
            handle, n = target.registration.name, 2
            while handle in taken:
                handle, n = f"{target.registration.name}-{n}", n + 1
            taken.add(handle)
            workspace = workspaces[target.workspace_id]
            receivers.append(_Receiver(self, login, access.token, target, handle, workspace))
        return _Company(receivers)


@dataclass(frozen=True, slots=True)
class _Company:
    receivers: Sequence[_Receiver]

    async def shown(self, found: Found) -> Found:
        async def one(receiver: _Receiver) -> _Receiver | PersonalRefused:
            try:
                return replace(receiver, decision=await receiver.readable())
            except PersonalRefused as refused:
                return refused

        asked = await asyncio.gather(*(one(r) for r in self.receivers))
        readable = [r for r in asked if isinstance(r, _Receiver)]
        failed = any(isinstance(r, PersonalRefused) and not _denied(r) for r in asked)
        notes = (_UNCHECKED, *found.notes) if failed else found.notes
        return replace(found, sources=[*found.sources, *readable], notes=notes)

    def named(self, handle: str) -> Source | None:
        wanted = handle.strip().casefold()
        return next((r for r in self.receivers if r.handle == wanted), None)


@dataclass(frozen=True, slots=True, repr=False)
class _Receiver:
    """One receiver as a `Source`. `decision` is what a list or search was decided by."""

    data: CompanyData
    login: HubLogin
    token: str
    target: PersonalRegistration
    handle: str
    workspace: str
    decision: PersonalDecision | None = None

    @property
    def name(self) -> str:
        return self.target.registration.name

    @property
    def names(self) -> tuple[str, ...]:
        return (self.name,)

    async def _decide(self, admitted: DoorRequest) -> PersonalDecision:
        try:
            return await self.data.decide(
                entrance=self.login, token=self.token, target=self.target, admitted=admitted
            )
        except PersonalRefused:
            raise
        except Exception:
            # One receiver's failure must not hide the others or put its text in an answer.
            log.exception("company_data.decision_failed", server=self.name)
            raise PersonalRefused("unavailable") from None

    async def readable(self) -> PersonalDecision:
        """What the person may read here; refused where that is nothing."""
        decision = await self._decide(_LIST)
        if not decision.reads:
            raise PersonalRefused("connection")
        return decision

    async def _known(self) -> PersonalDecision:
        try:
            return await self.readable()
        except PersonalRefused as refused:
            raise _told(refused) from None

    async def overview(self) -> str:
        assert self.decision is not None, "only a list shows a receiver, once decided"
        reads = ", ".join(f"{name} (reads)" for name in self.decision.reads)
        return f"- {self.name} ({self.handle})\n  Tools: {reads}"

    async def tools(self) -> list[Offered]:
        assert self.decision is not None, "only a search reads the tools, once decided"
        try:
            listed = (await self._send(self.decision))["tools"]
        except ToolError:
            return []
        assert isinstance(listed, list)
        return [_offered(tool) for tool in listed if isinstance(tool, dict)]

    async def call(self, tool: str, arguments: Mapping[str, JsonValue], via: Via) -> Result:
        if via == "make_change":
            reads = (await self._known()).reads
            raise ToolError(_ONLY_READS if tool in reads else CHANGES_IN_CHAT)
        body: dict[str, JsonValue] = {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": tool, "arguments": dict(arguments)},
        }
        try:
            decision = await self._decide(DoorRequest(body, PROTOCOL_VERSION))
        except PersonalRefused as refused:
            if not _denied(refused):
                await self._known()  # Why it failed is only for someone who may read here.
            raise _told(refused) from None
        return await self._send(decision)

    async def read_skill(self, skill: str, path: str | None) -> str:
        await self._known()
        raise ToolError(f"{self.name} has no skills, only tools.")

    async def read_knowledge(self, uri: str) -> str:
        await self._known()
        raise ToolError(f"{self.name} has no knowledge to read, only tools.")

    async def _send(self, decision: PersonalDecision) -> Result:
        """Open the receiver as `check_company_data` does, then send the decided request."""
        start = replace(decision, audience=None)
        opened = await self._exchange(replace(start, body=_INITIALIZE))
        version = opened["protocolVersion"]
        assert isinstance(version, str)
        await self._exchange(replace(start, protocol=version, body=_INITIALIZED))
        return await self._exchange(replace(decision, protocol=version))

    async def _exchange(self, decision: PersonalDecision) -> Result:
        reply = await exchange_personal(
            decision, signer=self.data.signer, transport=self.data.transport
        )
        if reply.status not in (200, 202, 204):
            log.info("company_data.request_failed", server=self.name, status=reply.status)
            if reply.status == 503:  # the decision ran out before the next message was signed
                raise ToolError(refusal_answer("unavailable")[1])
            raise ToolError(f"{self.name} could not answer. Try again in a moment.")
        result = reply.answer["result"] if reply.answer is not None else {}
        assert isinstance(result, dict)
        return result


def _offered(tool: dict[str, JsonValue]) -> Offered:
    name, described, schema = tool["name"], tool.get("description"), tool["inputSchema"]
    assert isinstance(name, str) and isinstance(schema, dict)
    return Offered(name, described if isinstance(described, str) else "", schema, "read")


async def agent_note(runtime: McpRuntime, auth: AuthIdentity) -> str | None:
    """`AGENT_NOTE` while the session that calls holds a receiver the operator still has: a
    Claude session by what it was created with, a hosted one by what its turn was given."""
    settings, grant = runtime.settings, auth.chat_session_id
    if grant is None or not (registrations := eligible_door_registrations(settings)):
        return None
    async with runtime.session_factory() as db:
        thread_id = await thread_id_for_chat_grant(
            db, tenant_id=auth.tenant_id, account_id=auth.account_id, grant=grant
        )
        if thread_id is not None:
            live = await get_live_thread_session(
                db,
                tenant_id=auth.tenant_id,
                platform="discord",
                thread_id=thread_id,
                account_id=auth.account_id,
            )
            held = None if live is None else live.effective_config
            if held is None or held.chat_session_id != grant:
                return None
            for registration in registrations:
                declared = door_declaration(settings, registration)
                if declared is None or held.agent_name not in declared.agents:
                    continue  # The operator took the agent off it, so its calls are refused.
                if installed_door_registration(settings, held, registration) is not None:
                    return AGENT_NOTE
            return None
        origin = await get_session_origin(
            db,
            tenant_id=auth.tenant_id,
            account_id=auth.requester_account_id or auth.account_id,
            platform=None,
            chat_session_id=grant,
            now=datetime.now(UTC),
            include_hosted_receivers=True,
        )
    if not isinstance(origin, HostedReceiverOriginRow):
        return None
    names = {r.name for r in registrations}
    return AGENT_NOTE if names.intersection(origin.hosted_receivers or ()) else None


__all__ = ["AGENT_NOTE", "CHANGES_IN_CHAT", "CompanyData", "agent_note"]
