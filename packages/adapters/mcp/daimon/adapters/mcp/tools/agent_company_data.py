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
from anthropic.types.beta.beta_managed_agents_session_agent import (
    BetaManagedAgentsSessionAgent as SessionAgent,
)
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.company_data_changes import (
    BAD_TEAM,
    CONFIRM_TOOLS,
    NOTHING,
    OFF,
    TOOL_DENIED,
    ChangeDesk,
    ChangeRefused,
    outcome,
)
from daimon.adapters.mcp.door_transport import DoorRequest
from daimon.adapters.mcp.file_access import FileDesk
from daimon.adapters.mcp.personal_decision import (
    AgentChatDriver,
    PersonalDecision,
    PersonalRefused,
)
from daimon.adapters.mcp.personal_relay import exchange_personal, note_refused, refusal_answer
from daimon.adapters.mcp.resource_ports import mcp_scope, retrieve_session
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools.agent_chat import session_setup
from daimon.core.company_data_calls import CallLog, OpenCall, called_tool, note
from daimon.core.defaults.metadata import MA_METADATA_KEY_PRIVATE_DM, private_person_stamp
from daimon.core.door_registration import PersonalRegistration, personal_registrations
from daimon.core.door_selection import door_declaration
from daimon.core.evals.eval_tenant import is_eval_tenant
from daimon.core.mcp_identity import IdentitySigner
from daimon.core.mcp_rpc import PROTOCOL_VERSION
from daimon.core.mux_compat import retrieve_agent
from daimon.core.ops_catalog import OTHER
from daimon.core.stores.session_settle_state import (
    find_agent_chat_session,
    mark_company_data_read,
)
from daimon_door import JsonValue, digest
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
TEAM_CHECK_FAILED = "Nothing changed. I couldn’t check which team is connected. Try again."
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
        entrance: AgentChatDriver,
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
    desk: ChangeDesk,
    files: FileDesk,
    calls: CallLog,
    transport: httpx.AsyncBaseTransport | None = None,
) -> None:
    async def _record(ctx: Context, server: str | None, tool: str) -> OpenCall:
        auth = await _auth(ctx)
        found, name = called_tool(runtime.settings.mcp_identity.doors, server, tool)
        return OpenCall(
            tenant_id=auth.tenant_id,
            account_id=auth.requester_account_id or auth.account_id,
            agent_id=auth.chat_agent_id,
            server=found,
            tool=name,
            place="app",
            entry="coding_tool",
            platform=auth.platform or OTHER,
            counted=not is_eval_tenant(auth.tenant_id),
        )

    async def _driver(auth: AuthIdentity) -> tuple[str, AgentChatDriver, str, SessionAgent]:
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
            note("refused", "not_a_person")
            raise ToolError(NOT_A_PERSON)
        async with runtime.session_factory() as db:
            found = await find_agent_chat_session(
                db, grant=auth.chat_session_id, account_id=auth.account_id
            )
        if found is None or found.channel_id is not None:
            note("refused", "not_a_person")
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
            note("refused", "new_conversation")
            raise ToolError(NEW_CONVERSATION)
        driver = AgentChatDriver(
            auth.tenant_id,
            auth.account_id,
            auth.platform_user_id,
            auth.chat_agent_id,
            auth.chat_session_id,
            datetime.fromtimestamp(access.expires_at, UTC),
        )
        return found.managed_session_id, driver, access.token, session.agent

    async def _setup(
        ctx: Context, driver: AgentChatDriver, target: PersonalRegistration, agent_id: str
    ) -> str:
        """Read the current agent so a change to its setup ends the permission."""
        try:
            agent = await retrieve_agent(
                runtime.client,
                agent_id,
                scope=mcp_scope(await _auth(ctx)),
                records=runtime.session_factory,
            )
        except anthropic.NotFoundError:
            agent = None
        except (anthropic.APIError, MuxError):
            raise ToolError(NO_ANSWER) from None
        if agent is None or agent.archived_at is not None:
            await files.agent_gone(driver, target)
            note("refused", "connection")
            raise ToolError(refusal_answer("connection")[1])
        return digest(session_setup(agent))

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
            note("refused", "connection")
            choices = ", ".join(sorted(target.registration.name for target in targets))
            raise ToolError(f"This agent has several company-data servers. Pass server: {choices}.")
        if not targets:
            note("refused", "connection")
            raise ToolError(refusal_answer("connection")[1])
        return targets[0]

    async def _requester(
        ctx: Context, server: str | None
    ) -> tuple[str, AgentChatDriver, str, PersonalRegistration, SessionAgent]:
        # Who asks comes first: nobody else learns which servers exist.
        auth = await _auth(ctx)
        session_id, driver, token, agent = await _driver(auth)
        return session_id, driver, token, _target(auth.external_id, server, agent.name), agent

    async def _call(
        driver: AgentChatDriver,
        token: str,
        target: PersonalRegistration,
        method: str,
        params: dict[str, JsonValue],
        *,
        for_change: str | None = None,
    ) -> tuple[PersonalDecision, dict[str, JsonValue]]:
        """Exchange one personal request. Callers handing read content to the agent use _ask."""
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
            note_refused(refused)
            if refused.reason == "driver":
                message = BUSY
            elif refused.reason == "invalid":
                message = NOT_A_PERSON
            elif refused.reason == "tool" and isinstance(refused.detail, dict):
                error = cast("dict[str, JsonValue]", refused.detail["error"])
                message = str(error["message"])
            else:
                message = refusal_answer(refused.reason)[1]
            raise ToolError(f"{NOTHING} {message}" if for_change is not None else message) from None
        if for_change is not None and for_change in decision.scope.tools.denied:
            note("refused", "tool")
            raise ToolError(TOOL_DENIED)
        reply = await exchange_personal(
            decision,
            signer=signer,
            transport=transport,
            changes=method == "tools/list" and await desk.enabled(),
        )
        if reply.answer is None:
            raise ToolError(TEAM_CHECK_FAILED if for_change is not None else NO_ANSWER)
        return decision, cast("dict[str, JsonValue]", reply.answer["result"])

    async def _mark_read(session_id: str, *, after_edit: bool = False) -> None:
        # Committed before the agent sees a word, an error's included. If it can't be
        # recorded, the agent gets nothing.
        try:
            async with runtime.session_factory.begin() as db:
                recorded = await mark_company_data_read(db, managed_session_id=session_id)
        except SQLAlchemyError:
            recorded = False
        if not recorded:
            if not after_edit:
                note("failed", "read_unrecorded")
            raise ToolError(NO_ANSWER)

    async def _check_team(
        driver: AgentChatDriver,
        token: str,
        target: PersonalRegistration,
        tool: str,
        arguments: dict[str, JsonValue],
    ) -> None:
        declaration = door_declaration(runtime.settings, target.registration)
        if declaration is None:
            raise ToolError(f"{NOTHING} {refusal_answer('connection')[1]}")
        door = declaration.door
        card = door.cards.get(tool)
        if door.from_apps.get(tool) not in ("everyday", "sensitive") or card is None:
            return
        if "team" not in dict(card.fields):
            return
        has_team_lookup = "connected_teams" in dict(door.tools)
        team = arguments.get("team")
        if "team" not in arguments and has_team_lookup:
            raise ToolError(
                "Nothing changed. Call connected_teams with the change's tool name first. "
                "If more than one is connected, ask the person which team to use."
            )
        if not isinstance(team, str) or not team or team != team.strip():
            raise ToolError(BAD_TEAM)
        if not has_team_lookup:
            return
        _, answer = await _call(
            driver,
            token,
            target,
            "tools/call",
            {"name": "connected_teams", "arguments": {"tool": tool}},
            for_change=tool,
        )
        structured = answer.get("structuredContent")
        teams = structured.get("teams") if isinstance(structured, dict) else None
        if (
            answer.get("isError") is True
            or not isinstance(structured, dict)
            or structured.get("tool") != tool
            or not isinstance(structured.get("connection"), str)
            or not isinstance(teams, list)
            or any(not isinstance(name, str) for name in teams)
        ):
            if answer.get("isError") is not True:
                note("failed", "invalid_response")
            raise ToolError(TEAM_CHECK_FAILED)
        if team not in teams:
            raise ToolError("Nothing changed. That team isn't connected.")

    @mcp.tool
    async def find_company_data(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, names: list[str] | None = None, server: str | None = None
    ) -> list[dict[str, JsonValue]]:
        """List the company data this person may read and the changes an agent may prepare.
        Pass ``names`` to get the inputs for ``read_company_data`` or
        ``prepare_company_data_change``. Leave ``server`` out."""
        _, driver, token, target, _ = await _requester(ctx, server)
        decision, result = await _call(driver, token, target, "tools/list", {})
        tools = cast("list[dict[str, JsonValue]]", result["tools"])
        door = decision.server.door
        kinds = dict(door.tools)
        listed: list[dict[str, JsonValue]] = []
        for tool in tools:
            name = str(tool["name"])
            if names is not None and name not in names:
                continue
            entry: dict[str, JsonValue] = (
                {"name": name, "about": str(tool.get("description", ""))[:160]}
                if names is None
                else dict(tool)
            )
            if door.from_apps.get(name) == "file":
                entry["change"] = "Works on one file the person opened: prepare_file_access first."
            elif kinds.get(name) != "read":
                entry["change"] = "Prepare it with prepare_company_data_change."
            listed.append(entry)
        return listed

    @mcp.tool
    async def prepare_company_data_change(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        tool: str,
        arguments: dict[str, JsonValue],
        retry_of: str | None = None,
        server: str | None = None,
    ) -> str:
        """Prepare one change to company data for the person to confirm in their own app.
        This tool changes nothing. If the change takes a team, set ``team`` to its exact name.
        If the server lists ``connected_teams``, use ``read_company_data`` to call it with the
        change's tool name. Ask which team to use if several are connected.
        Pass ``retry_of``, the earlier request, only when the person knowingly asks again
        after an unknown or partial result."""
        with calls.call(await _record(ctx, server, tool)) as call:
            _, driver, token, target, _ = await _requester(ctx, server)
            call.server, call.tool = called_tool(
                runtime.settings.mcp_identity.doors, target.registration.name, tool
            )
            if not await desk.enabled():
                note("refused", "not_prepared")
                raise ToolError(OFF)
            try:
                await _check_team(driver, token, target, tool, arguments)
                change = await desk.prepare(
                    driver=driver,
                    token=token,
                    target=target,
                    tool=tool,
                    arguments=arguments,
                    retry_of=retry_of,
                )
            except ChangeRefused as refused:
                if call.outcome not in ("refused", "failed"):
                    note("refused", "not_prepared")
                raise ToolError(str(refused)) from None
            except ToolError:
                if call.outcome not in ("refused", "failed", "tool_error"):
                    note("refused", "not_prepared")
                raise
            # The change is counted once the person confirms it.
            call.counted = False
        if change.state != "waiting":
            return f"Request {change.code}. {outcome(change)}"
        minutes = max(1, int((change.expires_at - datetime.now(UTC)).total_seconds() // 60))
        summary = f"Nothing has changed yet. Request {change.code} waits {minutes} minutes: "
        return (
            f"{summary}{change.change}\nThe person's app gets this from Daimon and asks them "
            f"through {CONFIRM_TOOLS[change.kind]}. Say that it waits for their confirmation, "
            "and stop there."
        )

    @mcp.tool
    async def prepare_file_access(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, file: str, server: str | None = None
    ) -> str:
        """Ask the person to let you read the outline of and edit one Google file for 30 minutes.
        Pass the file's id. It gives you the file's title and owner, and changes nothing."""
        with calls.call(await _record(ctx, server, "")) as call:
            session_id, driver, token, target, agent = await _requester(ctx, server)
            call.server, call.tool = called_tool(
                runtime.settings.mcp_identity.doors, target.registration.name, ""
            )
            try:
                change = await files.prepare(
                    driver=driver,
                    token=token,
                    target=target,
                    file=file,
                    agent=agent.name,
                    setup=await _setup(ctx, driver, target, agent.id),
                )
            except ChangeRefused as refused:
                if call.outcome is None:
                    note("refused", "not_prepared")
                await _mark_read(session_id)
                raise ToolError(str(refused)) from None
            # The title is the file owner's own text, so it counts as company data.
            await _mark_read(session_id)
        return (
            f"Nothing is open yet. Request {change.code}: {change.change}\n"
            "The person's app gets this from Daimon and asks them. Say that it waits for their "
            "yes, and stop there."
        )

    @mcp.tool
    async def edit_open_file(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, tool: str, arguments: dict[str, JsonValue], server: str | None = None
    ) -> str:
        """Edit the file the person opened for this conversation, with one of the file tools
        ``find_company_data`` lists. No approval per edit; it says so when the file is closed."""
        with calls.call(await _record(ctx, server, tool)) as call:
            session_id, driver, token, target, agent = await _requester(ctx, server)
            call.server, call.tool = called_tool(
                runtime.settings.mcp_identity.doors, target.registration.name, tool
            )
            try:
                said = await files.edit(
                    driver=driver,
                    token=token,
                    target=target,
                    tool=tool,
                    arguments=arguments,
                    setup=await _setup(ctx, driver, target, agent.id),
                )
            except ChangeRefused as refused:
                if call.outcome is None:
                    note("refused", "not_admitted")
                await _mark_read(session_id, after_edit=True)
                raise ToolError(str(refused)) from None
            await _mark_read(session_id, after_edit=True)
            return said

    @mcp.tool
    async def read_company_data(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        tool: str,
        arguments: dict[str, JsonValue] | None = None,
        server: str | None = None,
    ) -> str:
        """Read company data as the person who asked. It changes nothing."""
        with calls.call(await _record(ctx, server, tool)) as call:
            session_id, driver, token, target, agent = await _requester(ctx, server)
            call.server, call.tool = called_tool(
                runtime.settings.mcp_identity.doors, target.registration.name, tool
            )
            if files.works_on_a_file(target, tool):
                try:
                    said = await files.read(
                        driver=driver,
                        token=token,
                        target=target,
                        tool=tool,
                        arguments=arguments or {},
                        setup=await _setup(ctx, driver, target, agent.id),
                    )
                except ChangeRefused as refused:
                    if call.outcome is None:
                        note("refused", "not_admitted")
                    await _mark_read(session_id)
                    raise ToolError(str(refused)) from None
                await _mark_read(session_id)
                return said
            _, result = await _call(
                driver, token, target, "tools/call", {"name": tool, "arguments": arguments or {}}
            )
            await _mark_read(session_id)
        content = cast("list[dict[str, JsonValue]]", result["content"])
        said = "\n".join(str(block["text"]) for block in content if block["type"] == "text")
        if result.get("isError") is True:
            raise ToolError(said or NO_ANSWER)
        # FastMCP sends an empty list as structured content alone.
        if not said and "structuredContent" in result:
            said = json.dumps(result["structuredContent"], ensure_ascii=False)
        return said or EMPTY
