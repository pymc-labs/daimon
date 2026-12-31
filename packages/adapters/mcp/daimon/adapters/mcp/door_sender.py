"""Send a use of a data server's connection: its list by the declaration, and each call by the
route its caller has.

An agent's call becomes the signed request the relay makes for its turn, one asked from an app
the read its conversation makes, and one from a person's own app that person's own read, change
or use of a file, which is recorded before it is sent and never sent twice. Each
route checks and records the call as it does without a connection, and signs which Spaces read
the answer. What the connection's gate decided first is not decided here again.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Final, Protocol, cast

import httpx
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.company_data_changes import (
    ChangeDesk,
    ChangeRefused,
    values_of,
)
from daimon.adapters.mcp.door_transport import (
    DoorRequest,
    buffer_door_reply,
    public_door_answer,
)
from daimon.adapters.mcp.file_access import FileDesk
from daimon.adapters.mcp.personal_decision import HubPerson, PersonalDecision, PersonalRefused
from daimon.adapters.mcp.personal_protocol import catalogue_agrees
from daimon.adapters.mcp.personal_relay import exchange_personal, note_refused, refusal_text
from daimon.adapters.mcp.tools.hub_changes import app_asks, asked
from daimon.core.company_data_calls import CallLog, OpenCall, note
from daimon.core.config import DoorServer, Settings
from daimon.core.connections.agent_use import AgentTurn
from daimon.core.connections.model import Person
from daimon.core.door_registration import PersonalRegistration, personal_registration
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import CONTAINED_CLAIM
from daimon.core.mcp_identity import IdentitySigner
from daimon.core.mcp_rpc import PROTOCOL_VERSION
from daimon.core.mcp_tool_call import Limits, McpCallError, strict_json
from daimon.core.stores.company_data_changes import Change
from daimon.core.stores.connections import ConnectionRow
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_access_token, get_context
from pydantic import JsonValue

if TYPE_CHECKING:
    from daimon.adapters.mcp.connector_relay import ConnectorRelay
    from daimon.adapters.mcp.tools.agent_company_data import Read

NO_ANSWER: Final = "The server didn't answer. Try again later."
NOT_THIS_TURN: Final = (
    "I couldn't confirm who is asking, so nothing was sent. Ask again in a new message."
)
SIGN_IN: Final = "This works from a coding tool signed in to Daimon. Sign in there, then try again."


class Decide(Protocol):
    """``decide_personal`` with the application's own dependencies already bound."""

    async def __call__(
        self,
        *,
        entrance: HubPerson,
        token: str,
        target: PersonalRegistration,
        admitted: DoorRequest,
    ) -> PersonalDecision: ...


@dataclass(frozen=True, slots=True)
class Routes:
    """How each caller's calls are made: by the relay, by an app's conversation, and by a
    person's own decision, with the desks that keep their changes and open files. `wait_left` is
    how long a request may wait for a change."""

    relay: ConnectorRelay
    read: Read
    decide: Decide
    desk: ChangeDesk
    files: FileDesk
    wait_left: Callable[[], float]


class DoorSender:
    """The `Sender` of the MCP service. The routes need the running service, so they are set
    once it is built."""

    def __init__(
        self,
        settings: Settings,
        signer: IdentitySigner,
        calls: CallLog,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.settings, self.signer, self.calls = settings, signer, calls
        self.transport = transport
        self.routes: Routes | None = None

    def open(
        self,
        server: DoorServer,
        caller: Person | AgentTurn,
        limits: Limits,
        *,
        by_rule: bool,
        connection: ConnectionRow,
    ) -> _Session:
        return _Session(self, server, caller, limits, by_rule, connection)


@dataclass(frozen=True, slots=True)
class _Session:
    sender: DoorSender
    server: DoorServer
    caller: Person | AgentTurn
    limits: Limits
    by_rule: bool
    connection: ConnectionRow

    @property
    def instructions(self) -> str | None:
        return None

    async def list_tools(self) -> Sequence[dict[str, JsonValue]]:
        """The declared tools as the server describes them, each a read or a change as declared.
        No person is named: the list is the same for everyone."""
        door = self.server.door
        kinds = dict(door.tools)
        assert self.server.workspaces is not None
        (workspace,) = self.server.workspaces
        admitted = DoorRequest(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}, PROTOCOL_VERSION
        )
        try:
            async with asyncio.timeout(self.limits.timeout_s):
                reply = await buffer_door_reply(
                    admitted,
                    self.server,
                    self.sender.signer,
                    workspace,
                    datetime.now(UTC),
                    None,
                    transport=self.sender.transport,
                    app_changes=tuple(kinds),
                )
        except TimeoutError:
            raise McpCallError("timeout") from None
        if reply.status != 200:
            raise McpCallError("transport")
        try:
            answer = public_door_answer(admitted, reply)
        except (ValueError, RecursionError):
            raise McpCallError("protocol") from None
        if answer is None or "result" not in answer or not catalogue_agrees(door, reply.catalogue):
            raise McpCallError("protocol")
        listed = cast("dict[str, list[dict[str, JsonValue]]]", answer["result"])["tools"]
        for tool in listed:
            name = str(tool["name"])
            tool["annotations"] = {"readOnlyHint": kinds.get(name) == "read"}
            if (title := door.titles.get(name)) is not None:
                tool["title"] = title
        return listed

    async def call_tool_result(
        self, name: str, arguments: Mapping[str, JsonValue]
    ) -> dict[str, JsonValue]:
        routes, caller = self.sender.routes, self.caller
        if routes is None:
            return _said(NO_ANSWER)
        if isinstance(caller, Person):
            access = get_access_token()
            if access is not None and CONTAINED_CLAIM in access.claims:
                return _said(NOT_THIS_TURN)
            return await _worded(self._own_call(routes, caller, name, dict(arguments)))
        claims = _claims_of(caller)
        if claims is None:
            return _said(NOT_THIS_TURN)
        if caller.where == "app" and CONTAINED_CLAIM not in claims:
            return await _worded(routes.read(self.server.name, name, dict(arguments)))
        message: dict[str, JsonValue] = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": dict(arguments)},
        }
        raw = json.dumps(message).encode()
        decision = None
        if CONTAINED_CLAIM in claims:
            auth = await get_context().get_state("auth")
            decision = auth.contained_decision if isinstance(auth, AuthIdentity) else None
        response = await routes.relay.answer(
            self.server.name,
            claims,
            message,
            raw,
            connection=True,
            by_rule=self.by_rule,
            connection_id=self.connection.id,
            connection_url=self.connection.url,
            decision=decision,
        )
        return _result(bytes(response.body))

    async def _own_call(
        self, routes: Routes, person: Person, name: str, arguments: dict[str, JsonValue]
    ) -> dict[str, JsonValue]:
        """A call from the person's own app, as that person."""
        access = get_access_token()
        if access is None or access.expires_at is None:
            raise ToolError(SIGN_IN)
        target = personal_registration(
            self.sender.settings,
            platform=person.platform,
            workspace_id=person.workspace_id or "",
            server=self.server.name,
        )
        record = OpenCall(
            tenant_id=person.tenant_id,
            account_id=person.account_id,
            agent_id=None,
            server=self.server.name,
            tool=name,
            place="app",
            entry="coding_tool",
            platform=person.platform,
        )
        with self.sender.calls.call(record):
            door, entrance = (
                self.server.door,
                HubPerson(
                    person.tenant_id,
                    person.account_id,
                    person.platform_user_id,
                    None,
                    datetime.fromtimestamp(access.expires_at, UTC),
                ),
            )
            try:
                if target is None:
                    raise PersonalRefused("connection")
                if door.from_apps.get(name) == "file":
                    used = await routes.files.use(
                        person=entrance,
                        token=access.token,
                        target=target,
                        tool=name,
                        arguments=arguments,
                    )
                    return _text(used) if isinstance(used, str) else _to_confirm(used)
                if dict(door.tools).get(name) != "read":
                    row, said = await routes.desk.send_now(
                        person=entrance,
                        token=access.token,
                        target=target,
                        tool=name,
                        arguments=arguments,
                        wait_left=routes.wait_left,
                    )
                    return _made(row, said)
                decision = await routes.decide(
                    entrance=entrance,
                    token=access.token,
                    target=target,
                    admitted=DoorRequest(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "tools/call",
                            "params": {"name": name, "arguments": arguments},
                        },
                        PROTOCOL_VERSION,
                    ),
                )
            except ChangeRefused as refused:
                if record.outcome is None:
                    note("refused", "not_admitted")
                raise ToolError(str(refused)) from None
            except PersonalRefused as refused:
                note_refused(refused)
                raise ToolError(refusal_text(refused)) from None
            reply = await exchange_personal(
                decision, signer=self.sender.signer, transport=self.sender.transport
            )
        if reply.answer is None:
            raise ToolError(NO_ANSWER)
        return cast("dict[str, JsonValue]", reply.answer["result"])


def _claims_of(turn: AgentTurn) -> Mapping[str, object] | None:
    """What the credential of the request says, where it is this turn's own: its person, its
    agent and its workspace. The turn was read from the same credential, so another one here is
    a mistake in Daimon, and nothing is signed for it."""
    access = get_access_token()
    if access is None or turn.person is None:
        return None
    claims, tenant = access.claims, turn.place.tenant_id
    asker = claims.get("requester_account_id") or claims.get("sub")
    agent = derive_agent_uuid(tenant_id=tenant, ma_agent_id=turn.agent_id)
    named = (claims.get("tenant_id"), asker, claims.get("chat_agent_id"))
    return claims if named == (str(tenant), str(turn.person.account_id), str(agent)) else None


def _text(text: str) -> dict[str, JsonValue]:
    return {"content": [{"type": "text", "text": text}]}


def _said(text: str) -> dict[str, JsonValue]:
    return {**_text(text), "isError": True}


def _made(row: Change, said: str) -> dict[str, JsonValue]:
    """How a change ended, in the words the person's app gets when it confirms one."""
    if failed := row.state not in ("changed", "unchanged", "running"):
        note("unknown" if row.state == "unknown" else "tool_error", row.state)
    return {**_text(said), "structuredContent": {**values_of(row)}, "isError": failed}


def _to_confirm(row: Change) -> dict[str, JsonValue]:
    """The request to open a file, which the app's person answers first."""
    text, values = asked(row, app_asks(get_context()))
    return {**_text(text), "structuredContent": {"changes": [{**values}]}, "isError": True}


async def _worded(read: Awaitable[dict[str, JsonValue]]) -> dict[str, JsonValue]:
    try:
        return await read
    except ToolError as error:
        return _said(str(error))


def _result(body: bytes) -> dict[str, JsonValue]:
    """The tool's result in the relay's answer, or its refusal as one."""
    try:
        answer = strict_json(body.decode("utf-8"))
    except (McpCallError, UnicodeDecodeError):
        return _said(NO_ANSWER)
    if isinstance(answer, dict):
        if isinstance(result := answer.get("result"), dict):
            return result
        error = answer.get("error")
        if isinstance(error, dict) and isinstance(text := error.get("message"), str):
            return _said(text)
    return _said(NO_ANSWER)


__all__ = ["DoorSender", "Routes"]
