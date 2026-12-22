"""List and check the company-data connections one signed-in person may read.

``register_company_data_tools`` serves two entrances: the platform hub, whose login covers
several workspaces, and ``/mcp``, where a person's own CLI sign-in covers one. The credential
is judged before any registration is looked at. Every connection then passes
``decide_personal`` once. Nothing registers these tools yet.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Protocol

import httpx
import structlog
from daimon.adapters.mcp.door_transport import DoorRequest
from daimon.adapters.mcp.hub.identity import (
    HubIdentity,
    _hub_auth,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.hub.personal import (
    PersonalLogin,
    PersonalResource,
    current_personal_login,
    select_workspace,
)
from daimon.adapters.mcp.personal_auth import (
    PersonalAccountVerifier,
    inspect_account_credential,
)
from daimon.adapters.mcp.personal_decision import (
    Entrance,
    PersonalDecision,
    PersonalRefused,
    PersonalRelease,
    Reason,
)
from daimon.adapters.mcp.personal_relay import exchange_personal, refusal_answer
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.core.company_data import CompanyConnection, company_checked, company_listing
from daimon.core.db import read_only_snapshot
from daimon.core.door_execution import Sessions
from daimon.core.door_registration import (
    PersonalRegistration,
    personal_registration,
    personal_registrations,
)
from daimon.core.mcp_identity import IdentitySigner
from daimon.core.mcp_rpc import INITIALIZE_BODY, PROTOCOL_VERSION
from daimon.core.stores.workspace_members import list_synced
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_access_token

log = structlog.get_logger(__name__)

_INITIALIZE = json.dumps(INITIALIZE_BODY).encode()
_INITIALIZED = b'{"jsonrpc":"2.0","method":"notifications/initialized"}'
_LIST = DoorRequest({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}, PROTOCOL_VERSION)
_NO_ANSWER = "The company-data server couldn’t answer. Try again later."


class _Decide(Protocol):
    """``decide_personal`` with the application's own dependencies already bound."""

    async def __call__(
        self,
        *,
        entrance: Entrance,
        token: str,
        target: PersonalRegistration,
        admitted: DoorRequest,
    ) -> PersonalDecision | PersonalRelease: ...


class _HubLogin:
    """The platform hub's verified login, read again for one of its own workspaces."""

    def __init__(self, sessions: Sessions, identity: HubIdentity, expires_at: int) -> None:
        self._sessions = sessions
        self._identity = identity
        self._expires_at = expires_at

    async def authenticate(self, resource: PersonalResource, token: str) -> PersonalLogin:
        selected = select_workspace(self._identity, resource)
        if selected is None:
            raise PersonalRefused("membership")
        identity = replace(self._identity, tenants=(selected,))
        # `decide_personal` repeats these refusals; this read supplies the principal id it compares.
        async with read_only_snapshot(self._sessions) as session:
            login = await current_personal_login(session, resource, identity)
        if login is None:
            raise PersonalRefused("membership")
        return login

    def access_expiry(self, resource: PersonalResource, token: str) -> datetime:
        return datetime.fromtimestamp(self._expires_at, UTC)


@dataclass(frozen=True, slots=True, repr=False)
class _Caller:
    entrance: PersonalAccountVerifier | _HubLogin
    token: str
    workspaces: frozenset[str | None]


def _refused(reason: Reason) -> ToolError:
    return ToolError(refusal_answer(reason)[1])


async def _stopped_by(
    decision: PersonalDecision,
    signer: IdentitySigner,
    transport: httpx.AsyncBaseTransport | None,
) -> int | None:
    """Open the connection and read its tools. Returns the status that stopped it, if any."""
    opened = await exchange_personal(
        replace(decision, body=_INITIALIZE), signer=signer, transport=transport
    )
    if opened.answer is None:
        return opened.status
    result = opened.answer["result"]
    assert isinstance(result, dict)
    version = result["protocolVersion"]
    assert isinstance(version, str)
    for body in (_INITIALIZED, decision.body):
        reply = await exchange_personal(
            replace(decision, protocol=version, body=body), signer=signer, transport=transport
        )
        if reply.status not in (200, 202, 204):
            return reply.status
    return None


def register_company_data_tools(
    mcp: FastMCP,
    runtime: McpRuntime,
    *,
    decide: _Decide,
    signer: IdentitySigner,
    accounts: PersonalAccountVerifier | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> None:
    """Register both tools. ``accounts`` serves ``/mcp``; without it the hub login is the caller."""

    async def _caller(ctx: Context) -> _Caller:
        access = get_access_token()
        if access is None:
            raise _refused("invalid")
        if accounts is not None:
            account = await inspect_account_credential(
                runtime.session_factory,
                settings=runtime.settings,
                verifier=accounts,
                token=access.token,
            )
            if isinstance(account, str):
                raise _refused(account)
            workspaces = frozenset({(await _auth(ctx)).external_id})
            return _Caller(accounts, access.token, workspaces)
        if access.expires_at is None:
            raise _refused("invalid")
        hub = await _hub_auth(ctx)
        login = _HubLogin(runtime.session_factory, hub, access.expires_at)
        return _Caller(login, access.token, frozenset(t.workspace_id for t in hub.tenants))

    async def _discover(
        caller: _Caller, target: PersonalRegistration
    ) -> tuple[PersonalDecision, CompanyConnection]:
        try:
            decision = await decide(
                entrance=caller.entrance, token=caller.token, target=target, admitted=_LIST
            )
            assert isinstance(decision, PersonalDecision)
            if not decision.reads:
                raise PersonalRefused("connection")
            tenant_id = decision.binding.identity.tenant_id
            async with runtime.session_factory() as session:
                names = await list_synced(session, tenant_ids=(tenant_id,))
            hub = isinstance(caller.entrance, _HubLogin)
            address = target.hub_url if hub else target.key_url
            assert address is not None
            return decision, CompanyConnection(
                platform=target.platform,
                workspace_id=target.workspace_id,
                workspace_name=names.get(tenant_id, ""),
                server=target.registration.name,
                entrance="hub" if hub else "key",
                address=address,
                reads=decision.reads,
            )
        except PersonalRefused:
            raise
        except Exception:
            # One workspace's failure must not hide the others or put its text in an answer.
            log.exception("company_data.discovery_failed", server=target.registration.name)
            raise PersonalRefused("unavailable") from None

    @mcp.tool
    async def list_company_data(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        """List the company-data connections you may use, with the tools each one gives you.

        Shows what you are allowed to read. It does not contact the company-data servers, so
        it does not say that a connection works: use ``check_company_data`` for that.
        """
        caller = await _caller(ctx)

        async def visible(target: PersonalRegistration) -> CompanyConnection | Reason:
            try:
                return (await _discover(caller, target))[1]
            except PersonalRefused as refused:
                return refused.reason

        found = await asyncio.gather(
            *(
                visible(target)
                for target in personal_registrations(runtime.settings)
                if target.workspace_id in caller.workspaces
            )
        )
        connections: list[CompanyConnection] = []
        incomplete = False
        for outcome in found:
            if isinstance(outcome, CompanyConnection):
                connections.append(outcome)
                continue
            status, _ = refusal_answer(outcome)
            if status == 401:
                raise _refused(outcome)
            incomplete = incomplete or status != 403
        if incomplete and not connections:
            raise _refused("unavailable")
        return company_listing(connections, incomplete=incomplete)

    @mcp.tool
    async def check_company_data(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, workspace_id: str, server: str
    ) -> str:
        """Check that one company-data connection works for you now.

        Take ``workspace_id`` (the number after ``discord:``) and ``server`` (the line below
        it) from ``list_company_data``. It connects and reads the tool list. It runs no tool
        and reads no company data.
        """
        caller = await _caller(ctx)
        target = personal_registration(
            runtime.settings, platform="discord", workspace_id=workspace_id, server=server
        )
        if target is None or workspace_id not in caller.workspaces:
            raise _refused("connection")
        try:
            decision, connection = await _discover(caller, target)
        except PersonalRefused as refused:
            raise _refused(refused.reason) from None
        status = await _stopped_by(decision, signer, transport)
        if status is not None:
            log.info("company_data.check_failed", server=server, status=status)
            if status == 503:  # the decision ran out before the next message was signed
                raise _refused("unavailable")
            raise ToolError(_NO_ANSWER)
        return company_checked(connection)
