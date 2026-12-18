"""Ask other agents for help inside this turn (`daimon.core.helpers`).

The tools only record asks and read replies; the process running the asking
turn runs the helpers. A wait returns before an MCP client's call timeout, and
the agent waits again with `wait_for_helpers`.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from time import monotonic
from typing import Annotated

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._owner import caller_owned_ids, owned_in
from daimon.adapters.mcp.tools._rule_view import load_caller_view, load_policy_or_refuse
from daimon.adapters.mcp.tools.setup_target import refuse_helper, require_turn_origin
from daimon.core.anthropic_guard import anthropic_disabled
from daimon.core.authz import Action, AgentReach, Place, authorize, build_agent_ref, build_subject
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.helpers import MAX_ASKS
from daimon.core.scope import ScopeContext
from daimon.core.self_helpers import SELF
from daimon.core.stores import helper_asks
from daimon.core.stores.domain import HelperAskRow, HelperAskStatus, TurnOriginRow
from daimon.core.stores.file_uploads import list_landed_uploads
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.stores.selfhosted_resources import list_live_agent_facts
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field

#: Longest one call waits for replies: well inside an MCP client's call timeout.
WAIT_S = 50.0
_POLL_S = 1.0
#: A longer reply is cut, so one helper cannot fill the asking agent's context.
MAX_REPLY_CHARS = 20_000
MAX_MESSAGE_CHARS = 20_000
#: How a copy of the asking agent is named in its replies and refusals.
COPY_NAME = "Your copy"
COPY_PURPOSE = "A fresh copy of you for part of the work. It shares no files with you."
ASK_AGENTS = "ask_agents"


class HelperAgent(BaseModel):
    agent_id: str
    name: str
    purpose: str | None = None


class HelperList(BaseModel):
    helpers: list[HelperAgent]


class HelperFile(BaseModel):
    id: str
    name: str
    size: int
    url: str


class HelperAnswer(BaseModel):
    ask_id: str
    helper: str
    status: HelperAskStatus
    reply: str | None = None
    files: list[HelperFile] = []


class HelperAnswers(BaseModel):
    answers: list[HelperAnswer]


def _answer(ask: HelperAskRow, app_root: str | None) -> HelperAnswer:
    reply = ask.reply
    if reply is not None and len(reply) > MAX_REPLY_CHARS:
        reply = reply[:MAX_REPLY_CHARS] + "\n[reply cut]"
    files = [
        HelperFile(
            id=f.id,
            name=f.name,
            size=f.size,
            url=f"{app_root}/helper-files/{ask.files_token}/{f.id}",
        )
        for f in ask.reply_files
        if app_root is not None and ask.files_token is not None
    ]
    return HelperAnswer(
        ask_id=str(ask.id), helper=ask.helper_name, status=ask.status, reply=reply, files=files
    )


async def _asks_others(runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow) -> bool:
    """Whether `ask_agents` is on where this turn runs, for its agent."""
    features = await resolve_features(
        runtime.session_factory,
        runtime.settings,
        FeaturePlace.of(
            auth.tenant_id,
            origin.platform,
            origin.parent_channel_id,
            origin.thread_id,
            agent_id=origin.responder_ma_agent_id,
        ),
        keys=(ASK_AGENTS,),
    )
    return features.on(ASK_AGENTS)


async def _workspace_agents(
    runtime: McpRuntime, auth: AuthIdentity
) -> list[BetaManagedAgentsAgent]:
    """The workspace's agents; a self-hosted turn reads its own records, with no Anthropic call."""
    if auth.anthropic_disabled or anthropic_disabled():
        async with runtime.session_factory() as session:
            return await list_live_agent_facts(session, tenant_id=auth.tenant_id)
    return await list_agents_by_tenant(
        runtime.client, tenant_id=auth.tenant_id, records=runtime.session_factory
    )


async def askable_agents(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow
) -> list[HelperAgent]:
    """The agents this turn may ask: `self` first when it may ask copies of itself, then,
    in a turn that serves asks with `ask_agents` on, every other live, named agent the
    person may find (`list_agents`) and ask here (`Action.ASK_AGENT`). A person from
    another organisation asks copies only."""
    roster = (
        [HelperAgent(agent_id=origin.responder_ma_agent_id, name=SELF, purpose=COPY_PURPOSE)]
        if origin.self_helpers
        else []
    )
    if (
        not origin.serves_helpers
        or origin.sender_foreign
        or not await _asks_others(runtime, auth, origin)
    ):
        return roster
    agents = await _workspace_agents(runtime, auth)
    caller = await load_caller_view(
        runtime,
        auth,
        agents=agents,
        location_channel_id=origin.parent_channel_id,
        location_thread_id=origin.thread_id,
    )
    # The view's policy is open for an admin, who finds every agent; asking still obeys it.
    policy = await load_policy_or_refuse(runtime, auth.tenant_id)
    owned = await caller_owned_ids(runtime, auth)
    async with runtime.session_factory() as session:
        channel = await resolve(
            session,
            context=ScopeContext(
                tenant_id=auth.tenant_id,
                channel_id=origin.parent_channel_id,
                platform=origin.platform,
            ),
            default=runtime.deployment_default,
        )
    subject = build_subject(
        is_admin=auth.is_platform_admin,
        platform_user_id=auth.platform_user_id,
        via_agent_key=auth.is_external_agent,
        role_ids=auth.verified_role_ids,
        verified_membership=True if auth.verified_role_ids else None,
        client=auth.client,
    )
    place = Place.from_origin(
        parent_channel_id=origin.parent_channel_id, thread_id=origin.thread_id
    )
    for agent in agents:
        name = agent.metadata.get(MA_METADATA_KEY_NAME)
        if agent.archived_at is not None or not name or agent.id == origin.responder_ma_agent_id:
            continue
        mine = owned_in(owned, auth, agent.id)
        if (mine or caller.sees_agent(agent)) and authorize(
            policy,
            subject=subject,
            action=Action.ASK_AGENT,
            agent=build_agent_ref(agent.name, agent.metadata, name),
            place=place,
            answers_here=channel.agent_name == name,
            reach=AgentReach(owned=mine),
            hold=auth.hold,
        ):
            roster.append(
                HelperAgent(agent_id=agent.id, name=name, purpose=agent.description or None)
            )
    return roster


async def _wait(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow, ids: list[uuid.UUID]
) -> list[HelperAnswer]:
    until = monotonic() + WAIT_S
    while True:
        async with runtime.session_factory() as session:
            asks = await helper_asks.list_asks(
                session, tenant_id=auth.tenant_id, origin_id=origin.id, ids=ids
            )
        if len(asks) < len(set(ids)):
            raise ToolError("Use the ask ids ask_helper gave you for this message.")
        if all(ask.status not in helper_asks.OPEN for ask in asks) or monotonic() >= until:
            return [_answer(ask, runtime.settings.mcp.app_root_url) for ask in asks]
        await asyncio.sleep(_POLL_S)


async def _list_helpers_impl(
    runtime: McpRuntime, auth: AuthIdentity, *, origin_context_id: str
) -> HelperList:
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    return HelperList(helpers=await askable_agents(runtime, auth, origin))


async def _ask_helper_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin_context_id: str,
    helper: str,
    message: str,
    wait: bool,
    files: list[str] | None = None,
) -> HelperAnswer:
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    if not origin.serves_helpers and await _asks_others(runtime, auth, origin):
        raise ToolError("Helpers can't be asked from this conversation.")
    roster = await askable_agents(runtime, auth, origin)
    chosen = next((h for h in roster if helper.strip() in (h.agent_id, h.name)), None)
    if chosen is None:
        if not await _asks_others(runtime, auth, origin):
            raise ToolError(
                "Asking other agents is off here. An admin can turn on Ask other agents."
            )
        names = ", ".join(h.name for h in roster)
        raise ToolError(
            f"You can't ask that agent here. You can ask: {names}."
            if names
            else "There is no other agent you can ask here."
        )
    if not message.strip():
        raise ToolError("Say what the helper should do.")
    handles = list(dict.fromkeys(h.strip() for h in files or []))
    if len(handles) > helper_asks.MAX_FILES:
        raise ToolError(f"Give a helper at most {helper_asks.MAX_FILES} files per ask.")
    if handles and runtime.settings.mcp.app_root_url is None:
        raise ToolError("Files can't be passed to helpers here: Daimon has no public URL.")
    async with runtime.session_factory.begin() as session:
        if await helper_asks.count_asks(session, origin_id=origin.id) >= MAX_ASKS:
            raise ToolError(f"You asked helpers {MAX_ASKS} times for this message. Answer now.")
        landed = await list_landed_uploads(session, tenant_id=auth.tenant_id, handle_ids=handles)
        missing = set(handles) - {f.id for f in landed}
        if missing:
            raise ToolError(
                f"No uploaded file with handle id {', '.join(sorted(missing))}. Mint one with "
                "create_file_upload_url and PUT the file first."
            )
        ask = await helper_asks.create_ask(
            session,
            tenant_id=auth.tenant_id,
            origin_id=origin.id,
            helper_agent_id=chosen.agent_id,
            helper_name=COPY_NAME if chosen.name == SELF and origin.self_helpers else chosen.name,
            message=message,
            now=datetime.now(UTC),
            files=landed,
        )
    if not wait:
        return _answer(ask, runtime.settings.mcp.app_root_url)
    [answer] = await _wait(runtime, auth, origin, [ask.id])
    return answer


async def _wait_for_helpers_impl(
    runtime: McpRuntime, auth: AuthIdentity, *, origin_context_id: str, ask_ids: list[str]
) -> HelperAnswers:
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    try:
        ids = [uuid.UUID(ask_id) for ask_id in ask_ids]
    except ValueError as exc:
        raise ToolError("Use the ask ids ask_helper gave you for this message.") from exc
    if not ids:
        raise ToolError("Name the asks to wait for.")
    return HelperAnswers(answers=await _wait(runtime, auth, origin, ids))


def register_helper_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool
    async def list_helpers(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
    ) -> HelperList:
        """The agents you may ask for help during this turn with `ask_helper`: id, name, purpose.

        These are the other agents the person may use here, and `self` when you may ask
        copies of yourself. If the person names an agent that is not listed (by name, model
        or role, in any spelling), say so in your first reply and ask whether to go on
        without it.
        """
        return await _list_helpers_impl(
            runtime, await _auth(ctx), origin_context_id=origin_context_id
        )

    @mcp.tool
    async def ask_helper(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        helper: Annotated[str, Field(description="A helper's name or agent id from list_helpers.")],
        message: Annotated[
            str,
            Field(
                description=(
                    "Everything the helper needs: the task, the facts and what to send back. "
                    "It can't see this conversation's history or files you don't pass."
                ),
                max_length=MAX_MESSAGE_CHARS,
            ),
        ],
        wait: Annotated[
            bool,
            Field(description="False to start it and ask other helpers before waiting."),
        ] = True,
        files: Annotated[
            list[str] | None,
            Field(description="Handle ids of files to pass to the helper (see below)."),
        ] = None,
    ) -> HelperAnswer:
        """Ask another agent (`list_helpers`) to do part of this turn's work, on its own model, and get its reply.

        It works for the same person in this conversation, with its own tools, keys and
        rules; nothing it writes is posted, and a write skips its approval card only when
        both your Approvals setting and its own allow writes. Asking the same agent again
        continues its conversation in this thread. `self`, when listed, is a fresh copy of you each time:
        ask it several times without waiting to work in parallel. To ask a copy of yourself
        on another model, make it with `fork_agent(as_helper=true)` and ask that copy. While
        `status` is `queued` or `running`, call `wait_for_helpers` with the `ask_id`.
        Helpers stop when your turn ends, so wait for their replies before you answer.

        A helper other than `self` runs one ask at a time; more asks to it wait until it
        finishes. Send each helper one job, and never ask the helper that built something
        to review it.

        To pass it files: for each, call `create_file_upload_url`, PUT the file with the
        curl it returns, and pass the handle id in `files`. Files the helper sends back
        are in the answer's `files`: download one with `curl -sS -o <name> "<url>"`, or
        pass its `id` to another helper's `files`. Deliver one to the person as you would
        a file you made. The links expire an hour after the ask.
        """  # noqa: E501
        return await _ask_helper_impl(
            runtime,
            await _auth(ctx),
            origin_context_id=origin_context_id,
            helper=helper,
            message=message,
            wait=wait,
            files=files,
        )

    @mcp.tool
    async def wait_for_helpers(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        ask_ids: Annotated[list[str], Field(description="ask_id values from ask_helper.")],
    ) -> HelperAnswers:
        """Wait for helpers' replies; returns when all of them finish or after about a minute.

        Call again for any still `queued` or `running`. Don't write your final answer while
        one is still open: keep waiting. If you must stop, name the helper still running
        and say its work stops with your turn; offer to ask it again in a new message.
        """
        return await _wait_for_helpers_impl(
            runtime, await _auth(ctx), origin_context_id=origin_context_id, ask_ids=ask_ids
        )
