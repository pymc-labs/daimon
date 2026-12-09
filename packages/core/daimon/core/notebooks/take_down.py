"""Take down a published notebook: its journal rows, the one sender, and the one routine that
settles an undo and tells the person.

A publication is a journal row written when its upload link is made (`record_publication`): it
says Daimon made a link, not that anything went live. An undo is a second row, the claim,
`intended` until the notebook host proves an answer. A publication has one claim in any state
but `failed` (the journal's one-undo index), so a proved "not the current one" frees the next
ask. The claim's `outside` holds the publication's name and link, the lease of its one sender,
the host's first proved answer and, for a claim asked from a chat, where to tell the person.

Rows are the workspace's and are written with the data store's login; it does not use the
change runner's `Entry`, whose target is a record id: a notebook's target is its host name.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal

from daimon.core.audience import scope
from daimon.core.ids import ChangeId, IdentityRef, TenantId
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

TOOL: Final = "create_notebook_upload_url"
"""The journal's `tool` for a notebook publication, by either tool name that publishes one."""


class Place(BaseModel):
    """Where to tell a person the result of their undo later: a wake's address (the chat
    thread, the person and the agent that was there). The web app, MCP clients and the CLI
    have none."""

    model_config = ConfigDict(frozen=True)

    platform: Literal["discord", "slack", "teams"]
    parent_channel_id: str
    thread_id: str
    account_id: uuid.UUID
    user_id: str
    agent_ma_id: str
    agent_name: str


@dataclass(frozen=True, slots=True)
class Claim:
    """An undo of a publication, in any state but `failed`."""

    id: ChangeId
    state: str
    answer: str | None
    """The host's first proved answer; None until there is one."""
    place: Place | None


@dataclass(frozen=True, slots=True)
class Publication:
    id: ChangeId
    slug: str
    link: str
    created_at: datetime
    claim: Claim | None


_INSERT = (
    "INSERT INTO public.change_journal (id, tenant_id, tool, op, target, maker, undo_how, "
    "state, after, undoes, outside, settled_at, created_at) VALUES (:i, :t, :tool, :op, :slug, "
    ":maker, :how, :state, CAST(:after AS jsonb), :undoes, CAST(:outside AS jsonb), :settled, "
    ":now)"
)
_PUBLISH = text(_INSERT)
_CLAIM = text(_INSERT + " ON CONFLICT (undoes) WHERE state <> 'failed' DO NOTHING RETURNING id")
_OWN = text(
    "SELECT p.id, p.target, p.outside->>'link', p.created_at, c.id, c.state, "
    "c.outside->>'answer', c.outside->'place' "
    "FROM public.change_journal p LEFT JOIN public.change_journal c "
    "ON c.undoes = p.id AND c.state <> 'failed' "
    "WHERE p.id = :i AND p.maker = :m AND p.tool = :tool AND p.op = 'publish'"
)
_TOOL_OF = text("SELECT tool FROM public.change_journal WHERE id = :i AND maker = :m")


def _place(raw: object) -> Place | None:
    return None if raw is None else Place.model_validate(raw)


async def record_publication(
    engine: AsyncEngine, tenant_id: TenantId, maker: IdentityRef, slug: str, link: str,
    now: datetime,
) -> ChangeId:  # fmt: skip
    """Journal that a link labelled `link` was made for `slug`, in its own transaction, before
    the link is returned. It holds no source, URL or token."""
    change = ChangeId(uuid.uuid4())
    outside = {"service": "notebook_host", "slug": slug, "link": link}
    async with engine.begin() as conn:
        await scope(conn, tenant_id)
        await conn.execute(
            _PUBLISH,
            {
                "i": change, "t": tenant_id, "tool": TOOL, "op": "publish", "slug": slug,
                "maker": maker.key(), "how": "take_down", "state": "confirmed",
                "after": json.dumps({"link": link}), "undoes": None,
                "outside": json.dumps(outside), "settled": now, "now": now,
            },
        )  # fmt: skip
    return change


async def own_publication(
    conn: AsyncConnection, tenant_id: TenantId, change: ChangeId, maker: IdentityRef
) -> Publication | None:
    """The publication `change` if `maker` made it in this workspace, with its open or settled
    claim; None for a missing one, someone else's or another tool's, all alike."""
    await scope(conn, tenant_id)
    found = (await conn.execute(_OWN, {"i": change, "m": maker.key(), "tool": TOOL})).first()
    if found is None:
        return None
    pid, slug, link, created_at, cid, state, answer, place = tuple(found)
    claim = (
        None
        if cid is None
        else Claim(ChangeId(uuid.UUID(str(cid))), str(state), answer, _place(place))
    )
    return Publication(ChangeId(uuid.UUID(str(pid))), str(slug), str(link), created_at, claim)


async def tool_of(
    conn: AsyncConnection, tenant_id: TenantId, change: ChangeId, maker: IdentityRef
) -> str | None:
    """The tool that made `maker`'s change `change`, so the one Undo tool picks its act; None
    for a missing change or someone else's, alike."""
    await scope(conn, tenant_id)
    found = (await conn.execute(_TOOL_OF, {"i": change, "m": maker.key()})).first()
    return None if found is None else str(found[0])


@dataclass(frozen=True, slots=True)
class Ask:
    """One person's Undo of their publication `change` in a workspace, and the chat it was
    asked from, if any."""

    tenant_id: TenantId
    change: ChangeId
    maker: IdentityRef
    place: Place | None = None


class _Outside(BaseModel):
    """A claim's `outside` as it is first written: the publication's name and link, the
    lease of its one sender and, for a chat's ask, where to tell the person."""

    service: Literal["notebook_host"] = "notebook_host"
    slug: str
    link: str
    lease: str
    place: Place | None = None


async def claim_undo(
    conn: AsyncConnection, ask: Ask, pub: Publication, *, now: datetime, lease_until: datetime
) -> ChangeId | None:
    """The undo's claim, `intended` and leased to the caller until `lease_until`; None when
    the publication already has one in any state but `failed`."""
    change = ChangeId(uuid.uuid4())
    outside = _Outside(slug=pub.slug, link=pub.link, lease=lease_until.isoformat(), place=ask.place)
    await scope(conn, ask.tenant_id)
    written = await conn.execute(
        _CLAIM,
        {
            "i": change, "t": ask.tenant_id, "tool": TOOL, "op": "take_down", "slug": pub.slug,
            "maker": ask.maker.key(), "how": "none", "state": "intended", "after": None,
            "undoes": pub.id, "outside": outside.model_dump_json(exclude_none=True),
            "settled": None, "now": now,
        },
    )  # fmt: skip
    return change if written.first() is not None else None
