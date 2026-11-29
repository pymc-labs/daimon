"""Daimon's reshaped tidy tools: `fix_post` corrects a post, `delete_post` deletes one.

Both are fronts on the older tools' internals (`tools/tidy.py`, `channels.py`), so a call
runs the same steps in the same order as the older tool it stands for: `fix_post` as
edit_message, rename_thread or archive_thread, and `delete_post` as delete_message,
delete_reply or delete_thread. Audit rows and the per-reply and per-hour limits name that
older tool, so both sets share one budget. Each call is checked by the capability of the
older tool it resolves to (`capability_refusal`). `delete_post` runs only once the person
approved it on its card, checked here as `approve_reach` checks its own; `fix_post` never
waits for one.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Annotated, Final, Literal

import discord
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import card_satisfied
from daimon.adapters.mcp.middleware.capability_gate import capability_refusal
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._outbound import turn_scope
from daimon.adapters.mcp.tools._session_gate import session_card_gap
from daimon.adapters.mcp.tools._tidy import (
    _NO_AGENT_MSG,  # pyright: ignore[reportPrivateUsage]
    TidyResult,
    executing_agent_id,
)
from daimon.adapters.mcp.tools.channels import rename_thread_on_platform
from daimon.adapters.mcp.tools.discord._client import (
    _require_bot_token,  # pyright: ignore[reportPrivateUsage]
    _resolve_channel,  # pyright: ignore[reportPrivateUsage]
    rest_client,
)
from daimon.adapters.mcp.tools.discord._read import (
    _parse_link_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.own_tool_texts import (
    DELETE_POST_INPUTS,
    DELETE_POST_TEXT,
    FIX_POST_INPUTS,
    FIX_POST_TEXT,
)
from daimon.adapters.mcp.tools.slack._parse_link import (
    _slack_parse_link_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.teams._read import (
    _teams_parse_link_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.tidy import (
    archive_thread_for,
    delete_message_for,
    delete_reply_for,
    delete_thread_for,
    edit_message_for,
)
from daimon.core.security_audit import record_denial
from daimon.core.stores.agent_posts import (
    AgentPostRow,
    find_own_posts,
    get_post,
    list_recent_posts,
)
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field

_ONE_CHANGE: Final = "Give exactly one of `text`, `rename` or `archive`. Nothing was changed."
_NO_TARGET: Final = (
    "Name the post by `message` (its id or link), or give `in` alone for your latest post "
    "there. Nothing was changed."
)
_BY_ID_OR_LINK: Final = (
    "Give the place as a link or an id: a name is not looked up here. Nothing was changed."
)
_NO_ID_MATCH: Final = (
    "No post of yours has that id. Give its link, or the place it is in with `in`. "
    "Nothing was changed."
)
_TWO_PLACES: Final = (
    "Posts of yours in more than one place have that id. Give its link, or the place it "
    "is in with `in`. Nothing was changed."
)
_NONE_THERE: Final = (
    "You have no post there that can be changed. Name it by `message`. Nothing was changed."
)
_NO_THREAD: Final = "Name the thread by `message` or `in`, its id or link. Nothing was changed."
_NO_OLD_TEXT: Final = "The earlier text can't be read back here."
_NO_DELETE_CARD: Final = (
    "Deleting waits for the person's approval card, which this conversation can't show, "
    "so nothing was deleted. Tell the person."
)
_NO_THREAD_DELETE: Final = (
    "A thread can't be deleted here; delete your own messages in it one by one with "
    "delete_post. Nothing was deleted."
)


class FixedPost(BaseModel):
    """What fix_post changed, with its value before and after the change. `old` is None
    where it could not be read back; the same call with `old` puts it back."""

    platform: str
    channel_id: str
    message_id: str
    action: Literal["edited", "renamed", "archived", "archive_scheduled", "reopened"]
    old: str | bool | None
    new: str | bool
    note: str | None = None


@dataclass(frozen=True)
class _Named:
    """What an id or a link names: its place, if it says, and its message or thread."""

    channel_id: str | None
    message_id: str | None
    thread_ts: str | None = None


_DISCORD_ID: Final = re.compile(r"\d+")
#: What a channel or thread id looks like on each platform, so a bare word is never read as
#: one: a Discord id (digits), a Slack channel id with an optional thread ts, a Teams
#: conversation id.
_ID_SHAPES: Final[dict[str, re.Pattern[str]]] = {
    "discord": _DISCORD_ID,
    "slack": re.compile(r"[CDG][A-Z0-9]+(:\d+\.\d+)?"),
    "teams": re.compile(r"[^\s:]+:[^\s]+"),
}


def _is_link(value: str) -> bool:
    return value.startswith(("http://", "https://"))


def _link(auth: AuthIdentity, value: str) -> _Named:
    if auth.platform == "slack":
        slack = _slack_parse_link_impl(value)
        return _Named(slack.channel_id, slack.message_ts, slack.thread_ts or slack.message_ts)
    if auth.platform == "teams":
        teams = _teams_parse_link_impl(value)
        return _Named(teams.channel_id, teams.message_id or teams.thread_id)
    link = _parse_link_impl(value, caller_guild_id=auth.external_id)
    # A thread's link names the thread as its channel; it stands for the thread itself.
    return _Named(link.channel_id, link.message_id or link.channel_id)


def _message(auth: AuthIdentity, value: str) -> _Named:
    """A post or a thread named by `message`: a link says where it is, an id does not."""
    text = value.strip()
    if _is_link(text):
        return _link(auth, text)
    return _Named(None, text or None)


def _place(auth: AuthIdentity, value: str) -> _Named:
    """The channel or thread `in` names, by id or link. Slack's `channel:ts` is a thread."""
    text = value.strip()
    if _is_link(text):
        named = _link(auth, text)
        if auth.platform == "discord":
            return _Named(named.channel_id, None)
        return _Named(named.channel_id, None, named.thread_ts)
    if not _ID_SHAPES.get(auth.platform or "discord", _DISCORD_ID).fullmatch(text):
        raise ToolError(_BY_ID_OR_LINK)
    if auth.platform == "slack":
        channel, _, ts = text.partition(":")
        return _Named(channel, None, ts or None)
    return _Named(text, None)


async def _own_post(
    runtime: McpRuntime, auth: AuthIdentity, *, message: str | None, place: str | None
) -> tuple[str, str, AgentPostRow | None]:
    """The channel and message a call names, with the agent's record of it if there is one.

    The record only picks where to look and which older tool runs; that tool still checks
    the post is the agent's own, where it is, and who is asking, before anything changes.
    """
    agent_id = executing_agent_id(auth)
    if agent_id is None:
        raise ToolError(_NO_AGENT_MSG)
    platform = auth.platform or "discord"
    if message is not None:
        named = _message(auth, message)
        if not named.message_id:
            raise ToolError(_NO_TARGET)
        channel_id = named.channel_id
        if channel_id is None and place is not None:
            channel_id = _place(auth, place).channel_id
        async with runtime.session_factory() as session:
            if channel_id is None:
                rows = await find_own_posts(
                    session,
                    tenant_id=auth.tenant_id,
                    platform=platform,
                    agent_id=agent_id,
                    message_id=named.message_id,
                )
                if len({row.channel_id for row in rows}) > 1:
                    raise ToolError(_TWO_PLACES)
                if not rows:
                    raise ToolError(_NO_ID_MATCH)
                return rows[0].channel_id, rows[0].message_id, rows[0]
            row = await get_post(
                session,
                tenant_id=auth.tenant_id,
                platform=platform,
                channel_id=channel_id,
                message_id=named.message_id,
            )
            if row is None and platform == "discord" and named.message_id == channel_id:
                # A Discord thread's own link names the thread as its channel, and its row
                # is kept under the parent: only a thread row of exactly that id counts.
                threads = await find_own_posts(
                    session,
                    tenant_id=auth.tenant_id,
                    platform=platform,
                    agent_id=agent_id,
                    message_id=channel_id,
                )
                row = next((t for t in threads if t.kind == "thread"), None)
                if row is not None:
                    return row.channel_id, row.message_id, row
        # The place named is binding: the older tool acts there or refuses.
        return channel_id, named.message_id, row
    if place is None:
        raise ToolError(_NO_TARGET)
    where = _place(auth, place)
    assert where.channel_id is not None
    async with runtime.session_factory() as session:
        rows = await list_recent_posts(
            session,
            tenant_id=auth.tenant_id,
            platform=platform,
            channel_id=where.channel_id,
            agent_id=agent_id,
            limit=1,
            thread_ts=where.thread_ts,
        )
    if not rows:
        raise ToolError(_NONE_THERE)
    return rows[0].channel_id, rows[0].message_id, rows[0]


def _thread(auth: AuthIdentity, *, message: str | None, place: str | None) -> str:
    """The thread a rename or an archive names, by `message` or `in`."""
    value = message if message is not None else place
    if value is None or not value.strip():
        raise ToolError(_NO_THREAD)
    text = value.strip()
    if _is_link(text):
        named = _link(auth, text)
        return named.channel_id or ""
    return text


async def _refuse_part(
    runtime: McpRuntime, auth: AuthIdentity, old: str, origin_context_id: str | None
) -> None:
    """Refuse the part a call resolved to as its older tool is refused: its capability is
    Off here. The older tool's limits, audit and guards run inside it."""
    refusal = await capability_refusal(runtime, auth, old, origin_context_id)
    if refusal is not None:
        raise ToolError(refusal)


# --- fix_post ------------------------------------------------------------------------


async def _thread_name(runtime: McpRuntime, thread_id: str) -> str | None:
    """A Discord thread's name before a rename. Shown only once the rename itself has
    passed every check, so this read shows nothing the caller may not see."""
    if not thread_id.isdigit():
        return None
    try:
        async with rest_client(_require_bot_token(runtime)) as c:
            channel = await _resolve_channel(c, thread_id)
    except (discord.HTTPException, ToolError):
        return None
    return channel.name if isinstance(channel, discord.Thread) else None


async def fix_post_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    message: str | None = None,
    place: str | None = None,
    text: str | None = None,
    rename: str | None = None,
    archive: bool | None = None,
    origin_context_id: str | None = None,
) -> FixedPost:
    changes = [value for value in (text, rename, archive) if value is not None]
    if len(changes) != 1:
        raise ToolError(_ONE_CHANGE)
    platform = auth.platform or "discord"
    if text is not None:
        await _refuse_part(runtime, auth, "edit_message", origin_context_id)
        channel_id, message_id, _ = await _own_post(runtime, auth, message=message, place=place)
        old: list[str | None] = []
        sent: list[str] = []
        edited = await edit_message_for(
            runtime,
            auth,
            channel_id=channel_id,
            message_id=message_id,
            content=text,
            origin_context_id=origin_context_id,
            read_old=old.append,
            read_new=sent.append,
        )
        return FixedPost(
            platform=edited.platform,
            channel_id=edited.channel_id,
            message_id=edited.message_id,
            action="edited",
            old=old[0] if old else None,
            new=sent[0] if sent else text,
            note=None if old else _NO_OLD_TEXT,
        )
    if rename is not None:
        await _refuse_part(runtime, auth, "rename_thread", origin_context_id)
        if platform == "teams":
            raise ToolError("Renaming a thread isn't available here. Nothing was changed.")
        thread_id = _thread(auth, message=message, place=place)
        before = await _thread_name(runtime, thread_id) if platform == "discord" else None
        renamed = await rename_thread_on_platform(
            runtime, auth, thread_id=thread_id, name=rename, tool_name="Renaming a thread"
        )
        return FixedPost(
            platform=platform,
            channel_id=renamed.parent_id,
            message_id=renamed.id,
            action="renamed",
            old=before,
            new=renamed.name,
        )
    assert archive is not None
    await _refuse_part(runtime, auth, "archive_thread", origin_context_id)
    thread_id = _thread(auth, message=message, place=place)
    was: list[bool] = []
    result = await archive_thread_for(
        runtime,
        auth,
        thread_id=thread_id,
        origin_context_id=origin_context_id,
        tool_name="Archiving a thread",
        archived=archive,
        read_old=was.append,
    )
    action = result.action
    assert action in ("archived", "archive_scheduled", "reopened")
    return FixedPost(
        platform=result.platform,
        channel_id=result.channel_id,
        message_id=result.message_id,
        action=action,
        old=was[0] if was else None,
        new=archive,
    )


# --- delete_post ---------------------------------------------------------------------


async def require_delete_card(runtime: McpRuntime, auth: AuthIdentity) -> None:
    """Refuse unless the person approved this call on its card, as `approve_reach` does:
    a live reply with an origin whose conversation asks on `delete_post`, or on a provider
    turn the one call its card confirmed. A routine, a workflow step or an outside client
    has no card to show, so it is refused, and nothing is read or deleted before this."""
    scope = await turn_scope(runtime, auth)
    if (
        scope.kind != "live"
        or scope.origin is None
        or (auth.no_confirmation_surface and not card_satisfied(auth))
        or await session_card_gap(runtime, auth, scope.origin, tool_name="delete_post") is not None
    ):
        record_denial("delete_no_card")
        raise ToolError(_NO_DELETE_CARD)


DeletePart = Literal["delete_message", "delete_reply", "delete_thread"]
#: The roles whose message stands for its whole reply: an answer, a routine's result. A
#: card, or a post recorded with no role (before roles were kept), goes alone.
_WHOLE_REPLY: Final = frozenset({"answer", "routine"})


async def _slack_thread_root(runtime: McpRuntime, row: AgentPostRow) -> bool:
    """Whether a Slack post roots a thread holding the agent's own replies: Slack keeps a
    thread as its root message, so its replies are what make it one."""
    if row.thread_ts not in (None, row.message_id):
        return False
    async with runtime.session_factory() as session:
        rows = await list_recent_posts(
            session,
            tenant_id=row.tenant_id,
            platform=row.platform,
            channel_id=row.channel_id,
            agent_id=row.agent_id,
            limit=2,
            thread_ts=row.message_id,
        )
    return any(other.message_id != row.message_id for other in rows)


async def _delete_part(runtime: McpRuntime, row: AgentPostRow | None) -> DeletePart:
    """Which older delete a post goes to: a thread to the thread delete; a message of an
    answer or a routine's result to the reply delete, so every part of it goes; anything
    else (a card, a post of unknown role, an unrecorded one) to the message delete, which
    deletes just it or refuses what is not the agent's. Never more than the role says."""
    if row is None:
        return "delete_message"
    if row.kind == "thread":
        return "delete_thread"
    # A Slack thread is its root message. Only a root the agent opened the thread with (a
    # tool post) or an answer's own message stands for it; a card or a post of unknown
    # role with replies under it still goes alone.
    widens = row.source == "tool" or row.role in _WHOLE_REPLY
    if row.platform == "slack" and widens and await _slack_thread_root(runtime, row):
        return "delete_thread"
    if row.role in _WHOLE_REPLY:
        return "delete_reply"
    return "delete_message"


async def delete_post_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    message: str,
    origin_context_id: str | None = None,
) -> TidyResult:
    """Only on the person's card; then through the older delete for what `message` is."""
    await require_delete_card(runtime, auth)
    channel_id, message_id, row = await _own_post(runtime, auth, message=message, place=None)
    part = await _delete_part(runtime, row)
    if part == "delete_thread":
        assert row is not None
        thread = row.message_id if row.platform != "slack" else f"{row.channel_id}:{row.message_id}"

        async def check(old: str) -> None:
            # A Slack thread is known to be shared only once it is read: then the root
            # alone goes, as delete_message, so it is that tool's capability that counts.
            await _refuse_part(runtime, auth, old, origin_context_id)

        return await delete_thread_for(
            runtime,
            auth,
            thread_id=thread,
            origin_context_id=origin_context_id,
            teams_refusal=_NO_THREAD_DELETE,
            shared_root_alone=True,
            check_part=check,
        )
    await _refuse_part(runtime, auth, part, origin_context_id)
    delete = delete_reply_for if part == "delete_reply" else delete_message_for
    return await delete(
        runtime,
        auth,
        channel_id=channel_id,
        message_id=message_id,
        origin_context_id=origin_context_id,
    )


def register_own_tidy_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(name="fix_post", description=FIX_POST_TEXT, tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def fix_post(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        message: Annotated[str | None, Field(description=FIX_POST_INPUTS["message"])] = None,
        in_: Annotated[str | None, Field(alias="in", description=FIX_POST_INPUTS["in"])] = None,
        text: Annotated[str | None, Field(description=FIX_POST_INPUTS["text"])] = None,
        rename: Annotated[str | None, Field(description=FIX_POST_INPUTS["rename"])] = None,
        archive: Annotated[bool | None, Field(description=FIX_POST_INPUTS["archive"])] = None,
        origin_context_id: Annotated[
            str | None, Field(description=FIX_POST_INPUTS["origin_context_id"])
        ] = None,
    ) -> FixedPost:
        return await fix_post_impl(
            runtime,
            await _auth(ctx),
            message=message,
            place=in_,
            text=text,
            rename=rename,
            archive=archive,
            origin_context_id=origin_context_id,
        )

    @mcp.tool(name="delete_post", description=DELETE_POST_TEXT, tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def delete_post(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        message: Annotated[str, Field(description=DELETE_POST_INPUTS["message"])],
        origin_context_id: Annotated[
            str | None, Field(description=DELETE_POST_INPUTS["origin_context_id"])
        ] = None,
    ) -> TidyResult:
        return await delete_post_impl(
            runtime, await _auth(ctx), message=message, origin_context_id=origin_context_id
        )


__all__ = ["FixedPost", "delete_post_impl", "fix_post_impl", "register_own_tidy_tools"]
