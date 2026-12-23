"""Company data for an agent a person asks from their coding tool.

The agent calls these with its own session credential. The person is the one the send
recorded: signed in to the hub and driving this session's latest turn
(`daimon.core.agent_chat_requester`). `decide_personal` checks the person and agent
before the call is signed as that person's own read.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Protocol, cast

import anthropic
import httpx
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.door_transport import DoorRequest
from daimon.adapters.mcp.personal_decision import (
    AgentChatDriver,
    Entrance,
    PersonalDecision,
    PersonalRefused,
)
from daimon.adapters.mcp.personal_relay import exchange_personal, refusal_answer
from daimon.adapters.mcp.resource_ports import mcp_scope, retrieve_session
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.core.defaults.metadata import MA_METADATA_KEY_PRIVATE_DM, private_person_stamp
from daimon.core.door_registration import PersonalRegistration, personal_registrations
from daimon.core.mcp_identity import IdentitySigner
from daimon.core.mcp_rpc import PROTOCOL_VERSION
from daimon.core.stores.session_settle_state import (
    find_agent_chat_session,
    mark_company_data_read,
)
from daimon_door import JsonValue
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_access_token
from mux.errors import MuxError
from sqlalchemy.exc import SQLAlchemyError

NOT_A_PERSON = (
    "Company data needs a person who is signed in to Daimon in their coding tool. "
    "An agent key can't read it. Sign in with the Daimon plugin and start a new conversation."
)
# The stamp lets no key send here, so an unnamed driver is the person's own second message.
BUSY = (
    "I couldn't confirm who is asking, because another message was still being answered. "
    "Wait until this answer has finished, then ask again."
)
NO_ANSWER = "The company-data server couldn’t answer. Try again later."
EMPTY = "The company-data server answered, but the answer was empty."
NEW_CONVERSATION = (
    "This conversation can't read company data. Start a new conversation, without a file, "
    "signed in to Daimon in your coding tool."
)


class _Decide(Protocol):
    """``decide_personal`` with the application's own dependencies already bound."""

    async def __call__(
        self,
        *,
        entrance: Entrance,
        token: str,
        target: PersonalRegistration,
        admitted: DoorRequest,
    ) -> PersonalDecision: ...


def register_agent_company_data_tools(
    mcp: FastMCP,
    runtime: McpRuntime,
    *,
    decide: _Decide,
    signer: IdentitySigner,
    transport: httpx.AsyncBaseTransport | None = None,
) -> None:
    async def _driver(auth: AuthIdentity) -> tuple[str, AgentChatDriver, str, str]:
        access = get_access_token()
        if (
            access is None
            or access.expires_at is None
            or not auth.is_chat_execution
            or auth.agent_id is not None
            or auth.chat_agent_id is None
            or auth.chat_session_id is None
            or auth.platform_user_id is None
            or auth.platform != "discord"
            or auth.routine_id is not None
            or auth.workflow_run_id is not None
            or auth.execution_id is not None
            or auth.hold is not None
            or auth.requester_account_id is not None
        ):
            raise ToolError(NOT_A_PERSON)
        async with runtime.session_factory() as db:
            found = await find_agent_chat_session(
                db, grant=auth.chat_session_id, account_id=auth.account_id
            )
        if found is None or found.channel_id is not None:
            raise ToolError(NOT_A_PERSON)
        try:
            session = await retrieve_session(
                runtime.client, found.managed_session_id, scope=mcp_scope(auth)
            )
        except (anthropic.APIError, MuxError):
            raise ToolError(NO_ANSWER) from None
        # The stamp set at the start keeps shared memory read-only and keys out of the
        # transcript; a conversation without it is not private, whoever drives it now.
        stamp = (session.metadata or {}).get(MA_METADATA_KEY_PRIVATE_DM)
        if stamp != private_person_stamp(auth.account_id):
            raise ToolError(NEW_CONVERSATION)
        driver = AgentChatDriver(
            auth.tenant_id,
            auth.account_id,
            auth.platform_user_id,
            auth.chat_agent_id,
            auth.chat_session_id,
            datetime.fromtimestamp(access.expires_at, UTC),
        )
        return found.managed_session_id, driver, access.token, session.agent.name

    def _target(workspace: str | None, server: str | None, agent_name: str) -> PersonalRegistration:
        settings = runtime.settings
        names = (
            {server}
            if server is not None
            else {
                door.name
                for door in settings.mcp_identity.doors
                if agent_name in (door.agents or ())
            }
        )
        targets = [
            target
            for target in personal_registrations(settings)
            if target.workspace_id == workspace and target.registration.name in names
        ]
        if len(targets) > 1:
            choices = ", ".join(sorted(target.registration.name for target in targets))
            raise ToolError(f"This agent has several company-data servers. Pass server: {choices}.")
        if not targets:
            raise ToolError(refusal_answer("connection")[1])
        return targets[0]

    async def _ask(
        ctx: Context, server: str | None, method: str, params: dict[str, JsonValue]
    ) -> dict[str, JsonValue]:
        # Who asks comes first: nobody else learns which servers exist.
        auth = await _auth(ctx)
        session_id, driver, token, agent_name = await _driver(auth)
        target = _target(auth.external_id, server, agent_name)
        body: dict[str, JsonValue] = {"jsonrpc": "2.0", "id": 1, "method": method}
        if params:
            body["params"] = params
        try:
            decision = await decide(
                entrance=driver,
                token=token,
                target=target,
                admitted=DoorRequest(body, PROTOCOL_VERSION),
            )
        except PersonalRefused as refused:
            if refused.reason == "driver":
                raise ToolError(BUSY) from None
            if refused.reason in ("invalid", "coding"):
                # The shared words offer a personal key, which can't read here.
                raise ToolError(NOT_A_PERSON) from None
            if refused.reason == "tool" and isinstance(refused.detail, dict):
                error = cast("dict[str, JsonValue]", refused.detail["error"])
                raise ToolError(str(error["message"])) from None
            raise ToolError(refusal_answer(refused.reason)[1]) from None
        reply = await exchange_personal(decision, signer=signer, transport=transport)
        if reply.answer is None:
            raise ToolError(NO_ANSWER)
        if method == "tools/call":
            # Committed before the agent sees a word, an error's included. If it can't be
            # recorded, the agent gets nothing.
            try:
                async with runtime.session_factory.begin() as db:
                    recorded = await mark_company_data_read(db, managed_session_id=session_id)
            except SQLAlchemyError:
                recorded = False
            if not recorded:
                raise ToolError(NO_ANSWER)
        return cast("dict[str, JsonValue]", reply.answer["result"])

    @mcp.tool
    async def find_company_data(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, names: list[str] | None = None, server: str | None = None
    ) -> list[dict[str, JsonValue]]:
        """List the company data this person may read. Pass ``names`` to get the inputs of
        the tools you will read with ``read_company_data``. Leave ``server`` out."""
        result = await _ask(ctx, server, "tools/list", {})
        tools = cast("list[dict[str, JsonValue]]", result["tools"])
        if names is None:
            return [
                {"name": tool["name"], "about": str(tool.get("description", ""))[:160]}
                for tool in tools
            ]
        return [t for t in tools if t["name"] in names]

    @mcp.tool
    async def read_company_data(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        tool: str,
        arguments: dict[str, JsonValue] | None = None,
        server: str | None = None,
    ) -> str:
        """Read company data as the person who asked. It changes nothing."""
        result = await _ask(ctx, server, "tools/call", {"name": tool, "arguments": arguments or {}})
        content = cast("list[dict[str, JsonValue]]", result["content"])
        said = "\n".join(str(block["text"]) for block in content if block["type"] == "text")
        if result.get("isError") is True:
            raise ToolError(said or NO_ANSWER)
        # FastMCP sends an empty list as structured content alone.
        if not said and "structuredContent" in result:
            said = json.dumps(result["structuredContent"], ensure_ascii=False)
        return said or EMPTY
