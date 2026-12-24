"""Discord search_messages implementation.

All filters go server-side on ``GET /guilds/{guild_id}/messages/search``.
Thread hits survive visibility filtering via the response ``threads[]``
parent map (fallback per-hit resolution).  202 index-building bodies are
detected by body shape and raise a retry hint.
"""

from __future__ import annotations

from typing import Any, Literal

import discord
import discord.http
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import OPEN_READ_POLICY, ChannelReadPolicy
from daimon.adapters.mcp.tools._for_now import ToolFailedForNow
from daimon.adapters.mcp.tools.discord._client import (
    _fetch_known_channels,  # pyright: ignore[reportPrivateUsage]
    _require_bot_token,  # pyright: ignore[reportPrivateUsage]
    _require_discord_identity,  # pyright: ignore[reportPrivateUsage]
    _require_guild_channel,  # pyright: ignore[reportPrivateUsage]
    _require_guild_id,  # pyright: ignore[reportPrivateUsage]
    _resolve_channel,  # pyright: ignore[reportPrivateUsage]
    _resolve_member,  # pyright: ignore[reportPrivateUsage]
    rest_client,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.discord._models import AttachmentRow, MessageRow, SearchResult
from daimon.adapters.mcp.tools.discord._visibility import (
    _bot_lacks_read_permission,  # pyright: ignore[reportPrivateUsage]
    _bot_read_error,  # pyright: ignore[reportPrivateUsage]
    _check_history_permission,  # pyright: ignore[reportPrivateUsage]
    _check_thread_view,  # pyright: ignore[reportPrivateUsage]
    _check_view_permission,  # pyright: ignore[reportPrivateUsage]
    _history_allowed,  # pyright: ignore[reportPrivateUsage]
    _is_thread_member,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.discord_card import component_text
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, ValidationError

# ---------------------------------------------------------------------------
# Strict response models (module-private)
# ---------------------------------------------------------------------------


class _SearchAuthor(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str
    username: str
    bot: bool = False


class _SearchAttachment(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str
    filename: str
    url: str
    size: int


class _SearchReference(BaseModel):
    model_config = ConfigDict(extra="ignore")

    channel_id: str | None = None


class _SearchHit(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str
    channel_id: str
    author: _SearchAuthor
    content: str = ""
    timestamp: str = ""
    attachments: list[_SearchAttachment] = []
    hit: bool = False
    # Kept so a THREAD_CREATED notice (type 18, content = the thread's name) can
    # be withheld when the thread it references is sealed.
    type: int = 0
    message_reference: _SearchReference | None = None
    # A card of Daimon's own has no content: its words are in its components
    # (a card) or its embeds (one posted before cards).
    components: list[dict[str, Any]] = []
    embeds: list[dict[str, Any]] = []

    def text(self) -> str:
        """The hit's words: its content, else the card's text."""
        if self.content:
            return self.content
        embed_text = [
            str(part)
            for embed in self.embeds
            for part in (embed.get("title"), embed.get("description"))
            if part
        ]
        return "\n".join([*component_text(self.components), *embed_text])


_THREAD_CREATED = 18
_PUBLIC_THREAD_TYPES = frozenset(
    {discord.ChannelType.public_thread.value, discord.ChannelType.news_thread.value}
)
"""Public threads, forum posts and announcement threads: each lies in its parent's room."""


def _names_a_withheld_thread(hit: _SearchHit, read_policy: ChannelReadPolicy) -> bool:
    """Same rule as channel history: a thread-created notice naming a sealed
    thread is withheld; one naming no thread is withheld whenever anything is sealed."""
    if hit.type != _THREAD_CREATED:
        return False
    thread_id = hit.message_reference.channel_id if hit.message_reference else None
    if thread_id is None:
        return read_policy.withholds_hits
    return not read_policy.allows(thread_id, hit.channel_id)


class _SearchThread(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str
    parent_id: str | None = None
    type: int


class _SearchResponse(BaseModel):
    """Strict parse of the guild-search success body.

    ``messages`` is required — a 202 body lacking it triggers ValidationError,
    which the caller converts to the retry ToolError.
    """

    model_config = ConfigDict(extra="ignore")

    messages: list[list[_SearchHit]]
    total_results: int
    threads: list[_SearchThread] | None = None


# ---------------------------------------------------------------------------
# Implementation
# ---------------------------------------------------------------------------


async def _search_messages_impl(  # pyright: ignore[reportUnusedFunction]
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    content: str | None = None,
    channel_ids: list[str] | None = None,
    author_ids: list[str] | None = None,
    author_types: list[Literal["user", "bot", "webhook"]] | None = None,
    mentions: list[str] | None = None,
    has: list[Literal["image", "video", "file", "sticker", "embed", "link", "poll", "sound"]]
    | None = None,
    limit: int = 25,
    offset: int = 0,
    read_policy: ChannelReadPolicy = OPEN_READ_POLICY,
) -> SearchResult:
    # 1. Auth gates
    user_id = _require_discord_identity(auth)
    guild_id = _require_guild_id(auth)
    token = _require_bot_token(runtime)

    # Require at least one filter
    if (
        content is None
        and not channel_ids
        and not author_ids
        and not author_types
        and not mentions
        and not has
    ):
        raise ToolError("provide at least one search filter")

    # 2. Clamp limit/offset to the endpoint's real constraints
    clamped_limit = max(1, min(limit, 25))
    clamped_offset = max(0, min(offset, 9975))

    async with rest_client(token) as c:
        # 3. Resolve member FIRST (load-bearing ordering)
        guild, member = await _resolve_member(c, guild_id, user_id)

        # 4. Pre-validate channel_ids BEFORE the search route is hit.
        #    Any denial raises without leaking total_results. The guild check
        #    comes first because the admin early-exits in the view checks are
        #    keyed to the caller's perms in THIS guild and must not validate a
        #    channel belonging to another tenant's guild.
        if channel_ids:
            for ch_id in channel_ids:
                try:
                    raw_ch = await _resolve_channel(c, ch_id)
                except discord.Forbidden as exc:
                    if exc.code == 50001:
                        raise _bot_read_error(ch_id) from exc
                    raise
                guild_ch = _require_guild_channel(raw_ch, guild_id)
                if isinstance(guild_ch, discord.Thread):
                    await _check_thread_view(c, guild_ch, member, user_id)
                    read_policy.require(
                        ch_id,
                        str(guild_ch.parent_id),
                        caller_checked=_history_allowed(guild_ch, member),
                        public_thread=guild_ch.type.value in _PUBLIC_THREAD_TYPES,
                    )
                else:
                    _check_view_permission(guild_ch, member)
                    read_policy.require(ch_id, caller_checked=_history_allowed(guild_ch, member))
                _check_history_permission(guild_ch, member)

        # 5. Build per-channel visibility data from fetch_channels.
        #    Absence does NOT mean invisible — it means "resolve it".
        channels = await _fetch_known_channels(guild)
        view_by_channel_id: dict[str, bool] = {}
        manage_threads_by_channel_id: dict[str, bool] = {}
        for ch in channels:
            ch_id_str = str(ch.id)
            perms = ch.permissions_for(member)
            # Search returns earlier messages, so it needs Read Message History
            # too (`_check_history_permission`); a thread inherits its parent's.
            view_by_channel_id[ch_id_str] = perms.view_channel and perms.read_message_history
            manage_threads_by_channel_id[ch_id_str] = perms.manage_threads

        # 6. Build server-side filter params
        params: dict[str, str | int | list[str]] = {
            "limit": clamped_limit,
            "offset": clamped_offset,
        }
        if content is not None:
            params["content"] = content
        if channel_ids:
            params["channel_id"] = [str(c_id) for c_id in channel_ids]
        if author_ids:
            params["author_id"] = [str(a_id) for a_id in author_ids]
        if author_types:
            params["author_type"] = list(author_types)
        if mentions:
            params["mentions"] = [str(m_id) for m_id in mentions]
        if has:
            params["has"] = list(has)

        route = discord.http.Route(
            "GET",
            "/guilds/{guild_id}/messages/search",
            guild_id=int(guild_id),
        )
        try:
            body: dict[str, object] = await c.http.request(route, params=params)  # type: ignore[assignment]  # discord.py http.request returns Any
        except discord.Forbidden as exc:
            if exc.code == 50001:
                if channel_ids:
                    raise _bot_read_error(channel_ids[0]) from exc
                raise ToolError(
                    "daimon's Discord role can't search this server; a server admin can grant "
                    "View Channel and Read Message History"
                ) from exc
            raise

        # 7. Parse strictly — fail loudly on unexpected shapes
        try:
            parsed = _SearchResponse.model_validate(body)
        except ValidationError as err:
            # 202 detection: body lacks "messages" and has 202 markers
            if "messages" not in body and (
                "retry_after" in body or "documents_indexed" in body or body.get("code") == 110000
            ):
                raise ToolError("Search index is building. Retry in a few seconds.") from err
            raise ToolError("unexpected search response format — please retry") from err

        # 8. Build thread parent map from response threads[]
        thread_by_id: dict[str, _SearchThread] = {}
        if parsed.threads:
            for t in parsed.threads:
                thread_by_id[t.id] = t

        # 9. Visibility filter per hit (cache decisions per channel_id)
        visible_hits: list[_SearchHit] = []
        view_cache: dict[str, bool] = {}
        # Thread -> parent, for the sealed-channel rule below.
        parent_by_channel_id: dict[str, str] = {
            t_id: t.parent_id for t_id, t in thread_by_id.items() if t.parent_id
        }
        # Threads Discord says are public: each lies in its parent's room.
        public_threads: set[str] = {
            t_id for t_id, t in thread_by_id.items() if t.type in _PUBLIC_THREAD_TYPES
        }

        for group in parsed.messages:
            # Hit selection: pick hit=true, fallback to group[0]
            hit = next((m for m in group if m.hit), group[0] if group else None)
            if hit is None:
                continue
            # Before the per-channel cache: this is a per-message rule, and the
            # notice sits in an open parent whose other hits stay visible.
            if _names_a_withheld_thread(hit, read_policy):
                continue

            ch_id = hit.channel_id
            if ch_id in view_cache:
                if view_cache[ch_id]:
                    visible_hits.append(hit)
                continue

            can_view = False

            if ch_id in view_by_channel_id:
                # Channel is in fetch_channels — use the cached perm
                can_view = view_by_channel_id[ch_id]
            elif ch_id in thread_by_id:
                # Hit is in a thread from the response threads[] map
                thread_info = thread_by_id[ch_id]
                parent_id = thread_info.parent_id
                if parent_id:
                    # Check parent view permission
                    parent_view = view_by_channel_id.get(parent_id)
                    if parent_view is None:
                        # Parent not in fetch_channels — resolve it
                        try:
                            raw_parent = await _resolve_channel(c, parent_id)
                            if isinstance(raw_parent, (discord.abc.GuildChannel, discord.Thread)):
                                _check_view_permission(raw_parent, member)
                                _check_history_permission(raw_parent, member)
                                parent_view = True
                            else:
                                parent_view = False
                        except ToolError:
                            parent_view = False
                    if parent_view:
                        # For private threads, additionally require manage_threads
                        # or thread membership
                        if thread_info.type == discord.ChannelType.private_thread.value:
                            manage = manage_threads_by_channel_id.get(parent_id, False)
                            if not manage and not member.guild_permissions.administrator:
                                # Try thread membership
                                try:
                                    raw_thread = await _resolve_channel(c, ch_id)
                                    if isinstance(raw_thread, discord.Thread):
                                        can_view = await _is_thread_member(raw_thread, int(user_id))
                                except ToolFailedForNow:
                                    raise
                                except ToolError:
                                    can_view = False
                            else:
                                can_view = True
                        else:
                            can_view = True
            else:
                # Unknown channel id — resolve it (never default-invisible)
                try:
                    raw_ch = await _resolve_channel(c, ch_id)
                    if isinstance(raw_ch, discord.Thread):
                        parent_by_channel_id[ch_id] = str(raw_ch.parent_id)
                        if raw_ch.type.value in _PUBLIC_THREAD_TYPES:
                            public_threads.add(ch_id)
                        await _check_thread_view(c, raw_ch, member, user_id)
                        _check_history_permission(raw_ch, member)
                        can_view = True
                    elif isinstance(raw_ch, discord.DMChannel):
                        can_view = False
                    else:
                        _check_view_permission(raw_ch, member)
                        _check_history_permission(raw_ch, member)
                        can_view = True
                except ToolFailedForNow:
                    raise
                except ToolError:
                    can_view = False

            # A sealed channel's hits are withheld outside it, like an invisible one's. A hit
            # the caller can view and read (View, History, thread membership, as computed
            # above for this very channel) is evidence enough for own-DM reach.
            can_view = can_view and read_policy.allows(
                ch_id,
                parent_by_channel_id.get(ch_id),
                caller_checked=True,
                public_thread=ch_id in public_threads,
            )
            view_cache[ch_id] = can_view
            if can_view:
                visible_hits.append(hit)

        # A search that returned a limited room's hits through reach latches the turn.
        await read_policy.record_reach(runtime)

        # 10. Map visible hits → MessageRow
        rows: list[MessageRow] = []
        for hit in visible_hits:
            rows.append(
                MessageRow(
                    id=hit.id,
                    channel_id=hit.channel_id,
                    author_id=hit.author.id,
                    author_username=hit.author.username,
                    role="assistant" if hit.author.bot else "user",
                    content=hit.text(),
                    timestamp=hit.timestamp,
                    attachments=[
                        AttachmentRow(
                            id=str(a.id),
                            filename=a.filename,
                            url=a.url,
                            size=a.size,
                        )
                        for a in hit.attachments
                    ],
                )
            )

        # 11. Envelope
        showing = len(rows)
        consumed = len(parsed.messages)
        # When channel_ids is not provided, total_results is the guild-wide
        # count from the bot's perspective — suppress it to avoid leaking the
        # existence/volume of messages in channels the caller cannot view.
        # Once anything is sealed, a scoped count could include hits in a sealed
        # thread under a scoped parent, so it reports only what is shown too.
        exact_count = bool(channel_ids) and not read_policy.withholds_hits
        effective_total = parsed.total_results if exact_count else showing
        hint: str | None = None
        if read_policy.withholds_hits:
            # With anything sealed, the raw total (and a page's raw size) could
            # count withheld hits, so the hint rests on what is shown: a full
            # page of visible rows may have more behind it.
            if showing == clamped_limit:
                hint = (
                    f"More results may be available. "
                    f"Use offset={clamped_offset + consumed} to continue."
                )
        elif clamped_offset + consumed < parsed.total_results:
            if exact_count:
                hint = (
                    f"More results available. Use offset={clamped_offset + consumed} to continue."
                )
            elif showing > 0:
                hint = (
                    f"More results may be available. "
                    f"Use offset={clamped_offset + consumed} to continue."
                )
            # Unscoped page with zero visible rows: stay silent. Any hint here
            # would reveal that hidden matches exist — the same count oracle
            # the suppressed total closes.

        if not rows and channel_ids:
            for ch_id in channel_ids:
                try:
                    raw_ch = await _resolve_channel(c, ch_id)
                except discord.Forbidden as exc:
                    if exc.code == 50001:
                        raise _bot_read_error(ch_id) from exc
                    raise
                guild_ch = _require_guild_channel(raw_ch, guild_id)
                if missing := await _bot_lacks_read_permission(guild, guild_ch):
                    raise _bot_read_error(guild_ch, missing_history=missing == "history")
        return SearchResult(
            total_results=effective_total,
            showing=showing,
            offset=clamped_offset,
            rows=rows,
            hint=hint,
        )
