"""Ask other agents for help inside this turn (`daimon.core.helpers`).

The tools only record asks and read replies; the process running the asking
turn runs the helpers. A wait returns before an MCP client's call timeout, and
the agent waits again with `wait_for_helpers`. A turn whose `helper_folder_token`
is empty is served by the previous release: it has no folder, lanes, stopping or
temporary helpers, and keeps the upload handles and `/helper-files` links.
A temporary helper (`new`) is recorded with its model and tools; its model is checked
here, before the ask counts, and its tools by the desk, which knows what the agent has.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from time import monotonic
from typing import Annotated
from urllib.parse import urlsplit

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._owner import caller_owned_ids, owned_in
from daimon.adapters.mcp.tools._rule_view import load_caller_view, load_policy_or_refuse
from daimon.adapters.mcp.tools.setup_target import refuse_helper, require_turn_origin
from daimon.adapters.mcp.tools.thread_model import asking_pick
from daimon.core.admin_actions import DelegatedAction
from daimon.core.anthropic_guard import independent_wake_provider_context
from daimon.core.authz import Action, AgentReach, Place, authorize, build_agent_ref, build_subject
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.helper_folder import (
    FOLDER_FULL,
    FOLDER_FULL_BLOCKED,
    clean_path,
    file_url,
    folder_commands,
)
from daimon.core.helpers import MAX_REPLY_CHARS, STOP_GRACE_S, TEMPORARY_NAME
from daimon.core.scope import ScopeContext
from daimon.core.self_helpers import SELF
from daimon.core.stores import helper_asks, helper_folder
from daimon.core.stores.domain import (
    HelperAskRow,
    HelperAskState,
    HelperAskStatus,
    HelperFolderFileRow,
    HelperSetup,
    TurnOriginRow,
    UploadedFile,
)
from daimon.core.stores.file_uploads import get_upload, list_landed_uploads
from daimon.core.stores.helper_asks import AskLimitReachedError
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.thread_model_switch import HelperModel, helper_model
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

#: Longest one call waits for replies: well inside an MCP client's call timeout.
WAIT_S = 50.0
_POLL_S = 1.0
MAX_MESSAGE_CHARS = 20_000
#: The card cuts a title at this, as it cuts a plan step; a longer one is cut here.
MAX_TITLE_CHARS = 60
#: Most files of one answer listed; the rest are counted.
MAX_ANSWER_FILES = 50
#: How a copy of the asking agent is named in its replies and refusals.
COPY_NAME = "Your copy"
COPY_PURPOSE = "A fresh copy of you for part of the work."
#: What the agent asks to set up a temporary helper, and what one is called with no model named.
NEW = "new"
NEW_NAME = TEMPORARY_NAME
NEW_PURPOSE = (
    "A temporary helper for one job, on any model the person may use here. Nothing is saved."
)
ASK_AGENTS = "ask_agents"
RENAME = "Upload it again under another name."


class HelperAgent(BaseModel):
    agent_id: str
    name: str
    purpose: str | None = None


class HelperAskLine(BaseModel):
    ask_id: str
    helper: str
    title: str | None = None
    status: HelperAskStatus


class FolderCommands(BaseModel):
    pull: str
    push: str
    push_file: str
    delete_file: str


class HelperList(BaseModel):
    helpers: list[HelperAgent]
    asks: list[HelperAskLine] = []
    folder: FolderCommands | None = None
    folder_note: str | None = None


class HelperFile(BaseModel):
    path: str
    size: int
    url: str | None = None
    id: str | None = None


class HelperAnswer(BaseModel):
    ask_id: str
    helper: str
    status: HelperAskStatus
    reply: str | None = None
    files: list[HelperFile] = []
    more_files: int = 0
    folder_note: str | None = None


class HelperAnswers(BaseModel):
    answers: list[HelperAnswer]


def _title(text: str | None) -> str | None:
    """A title as the person reads it: one line, cut at what the card shows."""
    return " ".join((text or "").split())[:MAX_TITLE_CHARS].strip() or None


def _folder_base(runtime: McpRuntime, origin: TurnOriginRow) -> str | None:
    """The link to this turn's folder; None for a turn the previous release serves, or when
    Daimon has no public URL."""
    app_root = runtime.settings.mcp.app_root_url
    if origin.helper_folder_token is None or app_root is None:
        return None
    return f"{app_root}/helper-folder/{origin.helper_folder_token}"


def _blocked_note(runtime: McpRuntime, origin: TurnOriginRow) -> str | None:
    """What an agent whose own sandbox can't reach the folder is told instead of its commands."""
    if not origin.helper_folder_blocked or _folder_base(runtime, origin) is None:
        return None
    host = urlsplit(runtime.settings.mcp.app_root_url or "").hostname
    return (
        "Your sandbox can't open the shared folder: its environment doesn't allow Daimon's "
        f"address ({host}). So don't put files in it or download from it. Write what a helper "
        "needs in `message`, and ask for what you must read in its reply. What a helper saves "
        "comes back in `files`: name its path in `files` to show it to another helper. An admin "
        f"can change this by allowing {host} in the environment."
    )


def _without_links(answer: HelperAnswer, note: str | None) -> HelperAnswer:
    """The answer for an agent that can't open the folder: its files are named, not linked."""
    if note is None or not answer.files:
        return answer
    files = [file.model_copy(update={"url": None}) for file in answer.files]
    return answer.model_copy(update={"files": files, "folder_note": note})


def _answer(
    ask: HelperAskRow,
    app_root: str | None,
    *,
    base: str | None = None,
    folder: list[HelperFolderFileRow] | None = None,
) -> HelperAnswer:
    """An ask as the agent reads it. `base` and `folder` are the turn's folder link and files."""
    mine = [f for f in folder or [] if f.ask_id == ask.id]
    reply = ask.reply
    if reply is not None and len(reply) > MAX_REPLY_CHARS:
        kept = next((f.path for f in mine if f.path.rsplit("/", 1)[-1] == "reply.md"), None)
        whole = f"; all of it is in {kept}" if kept else ""
        reply = f"{reply[:MAX_REPLY_CHARS]}\n[reply cut{whole}]"
    if base is not None:
        files = [HelperFile(path=f.path, size=f.size, url=file_url(base, f.path)) for f in mine]
    else:
        files = [
            HelperFile(
                id=f.id,
                path=f.name,
                size=f.size,
                url=f"{app_root}/helper-files/{ask.files_token}/{f.id}",
            )
            for f in ask.reply_files
            if app_root is not None and ask.files_token is not None
        ]
    return HelperAnswer(
        ask_id=str(ask.id),
        helper=ask.helper_name,
        status=ask.status,
        reply=reply,
        files=files[:MAX_ANSWER_FILES],
        more_files=max(len(files) - MAX_ANSWER_FILES, 0),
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
    """The workspace's agents, Claude's too wherever this install holds an Anthropic key,
    even in a self-hosted turn (the one read its guard allows); with no key, Daimon's own
    records only, with no Anthropic call."""
    async with independent_wake_provider_context():
        return await list_agents_by_tenant(
            runtime.client, tenant_id=auth.tenant_id, records=runtime.session_factory
        )


async def askable_agents(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow
) -> list[HelperAgent]:
    """The agents this turn may ask: `self` first when it may ask copies of itself. Then, in a
    turn that serves asks with `ask_agents` on, `new`, a temporary helper, and every other
    live, named agent the person may find (`list_agents`) and ask here (`Action.ASK_AGENT`).
    A person from another organisation asks neither."""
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
    # Without the token the previous release serves the turn: it would run it as the whole agent.
    if origin.helper_folder_token is not None:
        roster.append(HelperAgent(agent_id=NEW, name=NEW, purpose=NEW_PURPOSE))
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
    runtime: McpRuntime,
    auth: AuthIdentity,
    origin: TurnOriginRow,
    ids: list[uuid.UUID],
    *,
    first: bool = False,
    wait_s: float | None = None,
) -> list[HelperAnswer]:
    """The asks' answers once all are over, or with `first` once one is, or after `wait_s`
    (`WAIT_S`)."""
    until = monotonic() + (WAIT_S if wait_s is None else wait_s)
    base = _folder_base(runtime, origin)
    while True:
        async with runtime.session_factory() as session:
            asks = await helper_asks.list_asks(
                session, tenant_id=auth.tenant_id, origin_id=origin.id, ids=ids
            )
            if len(asks) < len(set(ids)):
                raise ToolError("Use the ask ids ask_helper gave you for this message.")
            over = [ask.status not in helper_asks.OPEN for ask in asks]
            if (any(over) if first else all(over)) or monotonic() >= until:
                folder = (
                    await helper_folder.list_files(session, origin_id=origin.id)
                    if base is not None
                    else None
                )
                note = _blocked_note(runtime, origin)
                return [
                    _without_links(
                        _answer(ask, runtime.settings.mcp.app_root_url, base=base, folder=folder),
                        note,
                    )
                    for ask in asks
                ]
        await asyncio.sleep(_POLL_S)


def _line(state: HelperAskState) -> HelperAskLine:
    return HelperAskLine(
        ask_id=str(state.id), helper=state.helper_name, title=state.title, status=state.status
    )


async def _list_helpers_impl(
    runtime: McpRuntime, auth: AuthIdentity, *, origin_context_id: str
) -> HelperList:
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    async with runtime.session_factory() as session:
        states = await helper_asks.list_states(session, origin_id=origin.id)
    base, note = _folder_base(runtime, origin), _blocked_note(runtime, origin)
    commands = None if base is None or note is not None else folder_commands(base)
    return HelperList(
        helpers=await askable_agents(runtime, auth, origin),
        asks=[_line(state) for state in states],
        folder=None if commands is None else FolderCommands(**commands._asdict()),
        folder_note=note,
    )


async def _shown_files(
    session: AsyncSession,
    runtime: McpRuntime,
    auth: AuthIdentity,
    origin: TurnOriginRow,
    entries: list[str],
) -> list[UploadedFile]:
    """The files to show a helper: each entry is a path in the folder, or an upload handle id
    whose file is put in the folder once (`helper_folder.add_once`)."""
    held = {f.path: f for f in await helper_folder.list_files(session, origin_id=origin.id)}
    handles = [entry for entry in entries if entry not in held]
    landed = {
        f.id: f
        for f in await list_landed_uploads(session, tenant_id=auth.tenant_id, handle_ids=handles)
    }
    missing = [entry for entry in handles if entry not in landed]
    if missing:
        push = folder_commands(_folder_base(runtime, origin) or "").push_file
        instead = _blocked_note(runtime, origin) or f"Put it in the folder first: {push}"
        raise ToolError(
            f"No file {', '.join(missing)} in the folder, and no uploaded file with that handle "
            f"id. {instead}"
        )
    shown: dict[str, UploadedFile] = {}
    for entry in entries:
        if entry in held:
            shown[entry] = UploadedFile(id=entry, name=entry, size=held[entry].size)
            continue
        upload = await get_upload(session, tenant_id=auth.tenant_id, handle_id=entry)
        name = clean_path(landed[entry].name)
        if upload is None or upload.content is None or name is None:
            raise ToolError(
                f"The uploaded file {landed[entry].name} can't be put in the folder. {RENAME}"
            )
        try:
            added = await helper_folder.add_once(
                session,
                access=helper_folder.FolderAccess(origin.id, auth.tenant_id),
                name=name,
                content=upload.content,
                now=datetime.now(UTC),
            )
        except helper_folder.FolderFullError as exc:
            full = FOLDER_FULL_BLOCKED if origin.helper_folder_blocked else FOLDER_FULL
            raise ToolError(full) from exc
        if added is None:
            raise ToolError(
                f"{name} can't go in the folder: it has a folder of that name. {RENAME}"
            )
        path, size = added
        shown[path] = UploadedFile(id=path, name=path, size=size)
    return list(shown.values())


async def _earlier_ask(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow, helper: str
) -> HelperAskRow | None:
    """The ask of this message that `helper` names by its ask id; None when it is not one."""
    try:
        ask_id = uuid.UUID(helper.strip())
    except ValueError:
        return None
    async with runtime.session_factory() as session:
        found = await helper_asks.list_asks(
            session, tenant_id=auth.tenant_id, origin_id=origin.id, ids=[ask_id]
        )
    if not found:
        raise ToolError("No ask with that id in this message. Use an ask_id ask_helper gave you.")
    return found[0]


async def _new_model(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow, model: str
) -> HelperModel:
    """The model named for a temporary helper of this turn's agent, or why it can't run on it."""
    async with independent_wake_provider_context():
        picked = await helper_model(
            await asking_pick(runtime, auth, origin),
            model,
            channel_id=origin.parent_channel_id,
            admin=auth.admin_for(DelegatedAction.AGENT_SETTINGS),
        )
    if isinstance(picked, str):
        raise ToolError(picked)
    return picked


async def _ask_helper_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin_context_id: str,
    helper: str,
    message: str,
    wait: bool,
    files: list[str] | None = None,
    title: str | None = None,
    model: str | None = None,
    tools: list[str] | None = None,
) -> HelperAnswer:
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    if not origin.serves_helpers:
        raise ToolError("Helpers can't be asked from this conversation.")
    base = _folder_base(runtime, origin)
    roster = await askable_agents(runtime, auth, origin)
    earlier = await _earlier_ask(runtime, auth, origin, helper)
    # Asked again by ask id, a helper passes the same checks as a first ask: it must still be
    # on the roster. A temporary helper's agent id is its asker's own, so its lane names it.
    named = helper.strip()
    if earlier is not None:
        temporary = earlier.lane is not None and earlier.lane.startswith(f"{NEW}~")
        named = NEW if temporary else earlier.helper_agent_id
    chosen = next(
        (h for h in roster if named == h.agent_id or (earlier is None and named == h.name)), None
    )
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
    if earlier is not None and chosen.name == SELF and origin.helper_folder_token is None:
        # The desk serving this turn would start a new copy, not go on with that one.
        raise ToolError("A copy can't be asked again in this message. Ask a new copy.")
    if not message.strip():
        raise ToolError("Say what the helper should do.")
    if chosen.agent_id == NEW and earlier is None and not _title(title):
        raise ToolError(
            "Give a new helper a title: a few words on what it does. The person sees it."
        )
    entries = list(dict.fromkeys(h.strip() for h in files or []))
    if len(entries) > helper_asks.MAX_FILES:
        raise ToolError(f"Give a helper at most {helper_asks.MAX_FILES} files per ask.")
    if entries and runtime.settings.mcp.app_root_url is None:
        raise ToolError("Files can't be passed to helpers here: Daimon has no public URL.")
    copy, new = chosen.name == SELF and origin.self_helpers, chosen.agent_id == NEW
    name, agent_id, setup = COPY_NAME if copy else chosen.name, chosen.agent_id, None
    named_model = (model or "").strip() or None
    if (named_model or tools) and (earlier is not None or not new):
        raise ToolError(
            "A helper asked again keeps its model and tools. Leave out model and tools."
            if earlier is not None
            else f"Only {NEW} takes a model or tools. Leave them out, or ask {NEW}."
        )
    if new:
        name, agent_id = NEW_NAME, origin.responder_ma_agent_id
        if earlier is None:
            picked = await _new_model(runtime, auth, origin, named_model) if named_model else None
            name = picked.label if picked else NEW_NAME
            given = (tool.strip() for tool in tools or [])
            setup = HelperSetup(
                model=picked.value if picked else None,
                tools=tuple(dict.fromkeys(tool for tool in given if tool)),
            )
    # A temporary helper always has its lane: without one it would run as the whole agent.
    lane_kind = "new" if new else "self" if copy and base is not None else None
    try:
        async with runtime.session_factory.begin() as session:
            if base is None:
                landed = await list_landed_uploads(
                    session, tenant_id=auth.tenant_id, handle_ids=entries
                )
                if missing := set(entries) - {f.id for f in landed}:
                    raise ToolError(
                        f"No uploaded file with handle id {', '.join(sorted(missing))}. Mint one "
                        "with create_file_upload_url and PUT the file first."
                    )
            else:
                landed = await _shown_files(session, runtime, auth, origin, entries)
            ask = await helper_asks.create_ask(
                session,
                tenant_id=auth.tenant_id,
                origin_id=origin.id,
                helper_agent_id=agent_id,
                helper_name=earlier.helper_name if earlier else name,
                message=message,
                now=datetime.now(UTC),
                files=landed,
                lane=earlier.lane if earlier else None,
                lane_kind=None if earlier else lane_kind,
                title=_title(title) or (earlier.title if earlier else None),
                setup=earlier.setup if earlier else setup,
            )
    except AskLimitReachedError as exc:
        raise ToolError(
            f"You asked helpers {helper_asks.MAX_ASKS} times for this message. Answer now."
        ) from exc
    if not wait:
        return _answer(ask, runtime.settings.mcp.app_root_url)
    [answer] = await _wait(runtime, auth, origin, [ask.id])
    return answer


async def _wait_for_helpers_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin_context_id: str,
    ask_ids: list[str],
    first: bool = False,
) -> HelperAnswers:
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    try:
        ids = [uuid.UUID(ask_id) for ask_id in ask_ids]
    except ValueError as exc:
        raise ToolError("Use the ask ids ask_helper gave you for this message.") from exc
    if not ids:
        raise ToolError("Say which helpers to wait for: pass their ask ids.")
    return HelperAnswers(answers=await _wait(runtime, auth, origin, ids, first=first))


async def _stop_helper_impl(
    runtime: McpRuntime, auth: AuthIdentity, *, origin_context_id: str, ask_id: str
) -> HelperAnswer:
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    if origin.helper_folder_token is None:
        raise ToolError("Helpers can't be stopped in this message.")
    try:
        ids = [uuid.UUID(ask_id)]
    except ValueError as exc:
        raise ToolError("Use an ask id ask_helper gave you for this message.") from exc
    async with runtime.session_factory.begin() as session:
        found = await helper_asks.list_asks(
            session, tenant_id=auth.tenant_id, origin_id=origin.id, ids=ids
        )
        if not found:
            raise ToolError(
                "No ask with that id in this message. Use an ask id ask_helper gave you."
            )
        stopped = await helper_asks.request_stop(
            session, origin_id=origin.id, conversation=found[0].conversation, now=datetime.now(UTC)
        )
    [answer] = await _wait(runtime, auth, origin, [stopped or found[0].id], wait_s=STOP_GRACE_S)
    return answer


def register_helper_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool
    async def list_helpers(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
    ) -> HelperList:
        """Who you may ask for help in this turn, the helpers you have asked, and the shared folder.

        `helpers` is who `ask_helper` can ask (id, name, purpose): `self` is a copy of
        you, `new` a temporary helper on any model the person may use here. `asks` is the
        helpers you asked in this message (id, helper, title, status). `folder` holds the
        commands to get, put back and delete files in the folder you share with them. If your
        sandbox can't open that folder, `folder_note` says what to do instead.

        If the person names an agent that is not listed, say so in your first reply and ask
        whether to go on without it. A model they name ("ask Astra") is not a missing agent:
        ask `new` on that model.
        """
        return await _list_helpers_impl(
            runtime, await _auth(ctx), origin_context_id=origin_context_id
        )

    @mcp.tool
    async def ask_helper(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        helper: Annotated[
            str,
            Field(
                description=(
                    "A helper's name or agent id from list_helpers, `new` for a temporary "
                    "helper, or the ask_id of an earlier ask to message that helper again."
                )
            ),
        ],
        message: Annotated[
            str,
            Field(
                description=(
                    "Everything the helper needs: the task, the facts and what to send back. "
                    "It can't see this conversation or files you don't share."
                ),
                max_length=MAX_MESSAGE_CHARS,
            ),
        ],
        wait: Annotated[
            bool,
            Field(description="False to start it and go on, then call wait_for_helpers."),
        ] = True,
        files: Annotated[
            list[str] | None,
            Field(description="Paths in the shared folder to show the helper (see below)."),
        ] = None,
        title: Annotated[
            str | None,
            Field(
                description=(
                    "What this helper is doing, in a few words, for the person; required with "
                    f"`new`. Cut at {MAX_TITLE_CHARS} characters."
                )
            ),
        ] = None,
        model: Annotated[
            str | None,
            Field(description=("Only with `new`: the model the person named, in their words.")),
        ] = None,
        tools: Annotated[
            list[str] | None,
            Field(
                description=(
                    "Only with `new`: what the job needs of `web_search`, `web_fetch`, your "
                    "connected servers by name, and `daimon-mcp`."
                )
            ),
        ] = None,
    ) -> HelperAnswer:
        """Ask another agent to do part of this turn's work, and get its reply.

        `helper` is a name from `list_helpers`, `self` for a copy of you (each ask starts a
        new one), or `new` for a temporary helper. A temporary helper needs a `title`, and
        nothing of it is saved. Name a `model` only when the person did, and `tools` only
        for what the job needs, never more than you have. When the person wants another
        model's answer or a second opinion ("ask Astra"), use `new` on that model, never an
        agent made for another purpose, and never create or copy one.

        The helper works for the same person. Its reply comes back to you, not to the
        person. A write that needs the person's approval asks them on a card that names the
        helper. Send each helper one job, and never ask the helper that built something to
        review it.

        To work in parallel, ask each helper with `wait=false`, then call `wait_for_helpers`
        (`first=true` to take replies as they finish). A message to a helper that is still
        working waits until its reply ends. To redirect it now, call `stop_helper`, then ask
        again with its `ask_id` as `helper`: it goes on in the same conversation, with the
        same model and tools. Copies, temporary helpers and agents made in this turn share
        one spending limit, and stop when it is used up.
        An agent made in this turn can use only what its maker has, until the person's next
        message.

        You and your helpers share one folder for this message; `list_helpers` gives its
        commands. Put files in it and list their paths in `files` to show them to a helper.
        A handle id from `create_file_upload_url` works too: the file is copied in once, under
        its name, numbered (`data-2.csv`) when another file has that name. What a helper
        writes in the folder comes back in the answer's `files` (`path`, `size`, `url`):
        download one with `curl -sS -o <name> "<url>"`, or follow `folder_note` when it has no
        `url`. Send one to the person as you would a file you made.

        Helpers and the folder end with your turn: wait for replies before you answer.
        """
        return await _ask_helper_impl(
            runtime,
            await _auth(ctx),
            origin_context_id=origin_context_id,
            helper=helper,
            message=message,
            wait=wait,
            files=files,
            title=title,
            model=model,
            tools=tools,
        )

    @mcp.tool
    async def wait_for_helpers(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        ask_ids: Annotated[list[str], Field(description="ask_id values from ask_helper.")],
        first: Annotated[
            bool,
            Field(
                description=(
                    "True to return as soon as one of them has finished. "
                    "Leave out asks that already finished."
                )
            ),
        ] = False,
    ) -> HelperAnswers:
        """Wait for helpers' replies: returns when all finish, or after under a minute.

        Call again for any still `queued` or `running`. Don't write your final answer while
        one is still open: keep waiting. If you must stop, name the helper still running and
        say its work stops with your turn; offer to ask it again in a new message.
        """
        return await _wait_for_helpers_impl(
            runtime,
            await _auth(ctx),
            origin_context_id=origin_context_id,
            ask_ids=ask_ids,
            first=first,
        )

    @mcp.tool
    async def stop_helper(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        ask_id: Annotated[str, Field(description="The ask_id from ask_helper.")],
    ) -> HelperAnswer:
        """Stop a helper: its running ask and any waiting for it end, and its work stops.

        The answer holds what it had written and saved so far; while it is still `running`,
        call `wait_for_helpers`. Ask it again with its `ask_id` as `helper` to go on in the
        same conversation.
        """
        return await _stop_helper_impl(
            runtime, await _auth(ctx), origin_context_id=origin_context_id, ask_id=ask_id
        )
