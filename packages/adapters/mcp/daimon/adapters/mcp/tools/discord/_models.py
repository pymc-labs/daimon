"""Pydantic row models for Discord MCP tool results."""

from __future__ import annotations

from typing import Literal

import discord
from daimon.adapters.mcp.tools._untrusted import UntrustedMarker, UntrustedResult
from daimon.core.discord_card import component_text
from pydantic import BaseModel


class AttachmentRow(BaseModel):
    id: str
    filename: str
    url: str
    size: int


class MessageRow(BaseModel):
    id: str
    channel_id: str
    author_id: str
    content: str
    timestamp: str  # ISO-8601
    attachments: list[AttachmentRow] = []
    author_username: str = ""
    role: Literal["user", "assistant"] = "user"
    trust: UntrustedMarker | None = None
    """"untrusted" when this row was read back rather than just sent by daimon."""


class ChannelRow(BaseModel):
    id: str
    name: str
    type: str  # e.g. "text", "forum", "voice", "category"
    category_id: str | None = None


class ThreadRow(BaseModel):
    id: str
    name: str
    parent_id: str
    archived: bool
    message_count: int
    last_activity: str  # ISO-8601


class ParsedLink(BaseModel):
    guild_id: str
    channel_id: str
    message_id: str | None = None
    link_type: Literal["channel", "message_or_thread"]
    hint: str


class ReadThreadResult(UntrustedResult):
    rows: list[MessageRow]
    next_before: str | None = None
    hint: str | None = None


class ReadChannelResult(UntrustedResult):
    rows: list[MessageRow]
    next_before: str | None = None
    hint: str | None = None


class SearchResult(UntrustedResult):
    total_results: int
    showing: int
    offset: int
    rows: list[MessageRow]
    hint: str | None = None


class DisplayIdentityRow(BaseModel):
    guild_id: str
    display_name: str
    avatar_url: str
    hint: str


def _to_message_row(m: discord.Message) -> MessageRow:  # pyright: ignore[reportUnusedFunction]  # imported by _read/_send
    return MessageRow(
        id=str(m.id),
        channel_id=str(m.channel.id),
        author_id=str(m.author.id),
        # A card of Daimon's own has no content; its words are in its components.
        content=m.content or "\n".join(component_text(m.components)),
        timestamp=m.created_at.isoformat(),
        attachments=[
            AttachmentRow(id=str(a.id), filename=a.filename, url=a.url, size=a.size)
            for a in m.attachments
        ],
        author_username=m.author.name,
        role="assistant" if m.author.bot else "user",
    )
