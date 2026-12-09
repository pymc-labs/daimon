"""Take down a published notebook: its journal rows, the one sender, and the one routine that
settles an undo and tells the person.

A publication is a journal row written when its upload link is made (`record_publication`): it
says Daimon made a link, not that anything went live. An undo is a second row, the claim,
`intended` until the notebook host proves an answer. A publication has one claim in any state
but `failed` (the journal's one-undo index), so a proved "not the current one" frees the next
ask. The claim's `outside` holds the publication's name and link, the lease of its one sender,
the host's first proved answer and, for a claim asked from a chat, where to tell the person.

One routine settles a claim, for an Undo the person asks for (`press`) and for the scheduler's
pass that sends again (`redrive`) alike (`settle_and_deliver`): it keeps the host's first proved
answer, queues the chat's result wake where the claim has a chat, and only then settles. An
answer that proves nothing settles nothing, and nothing frees a claim because time passed.

The lease keeps two of Daimon's attempts on one claim from overlapping for its length, and no
more: every attempt ends inside its lease (`IN_CALL`, `PASS_BUDGET`), but a request the host
already accepted may outlive its caller; the host's lock on the name serialises it.

Rows are the workspace's and are written with the data store's login; it does not use the
change runner's `Entry`, whose target is a record id: a notebook's target is its host name.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final, Literal

import httpx
from daimon.core.audience import scope
from daimon.core.changes import NO_SUCH_CHANGE, UNDO_WINDOW
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.wakes import enqueue_wake
from daimon.core.ids import ChangeId, IdentityRef, TenantId
from daimon.core.notebooks.host_client import HostAnswer, take_down_on_host
from daimon.core.stores.task_continuations import get_continuation
from pydantic import BaseModel, ConfigDict, HttpUrl, SecretStr
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

TOOL: Final = "create_notebook_upload_url"
"""The journal's `tool` for a notebook publication, by either tool name that publishes one."""

LEASE: Final = timedelta(seconds=60)
"""How long one attempt holds a claim's send before another may take it. It frees nothing."""
IN_CALL: Final = 25.0
"""Seconds an Undo call waits for the host and the settlement, then ends unresolved. The host
answers a take-down that waits for a publish holding the name within that publish's start-up
limit (`spawn_timeout_seconds`, 20 s); its 60 s validation is not waited for."""
PASS_BUDGET: Final = 60.0
"""Seconds one pass of the scheduler may spend; no row starts after it."""
MAX_SENDS: Final = 20
PER_WORKSPACE: Final = 2

PROVED: Final = frozenset({"removed", "other", "editor", "none"})
"""The answers that settle a claim: `removed` as `confirmed`, the others as `failed`."""

# Each ending says only what the host proved, then what the person can do.
WORDS: Final[dict[str, str]] = {
    "removed": "This published version was taken down. A later publication is not affected.",
    "other": (
        "The host found a different publication at that name. This request left it alone. "
        "If this upload is still going, it may publish later; ask me to undo it after that."
    ),
    "editor": (
        "The host found an editable copy at that name. This request left it alone. "
        "If this upload is still going, it may publish later; ask me to undo it after that."
    ),
    "none": (
        "The host found no published notebook there. An upload still in progress may appear "
        "later; undo it after that."
    ),
}
UNRESOLVED: Final = (
    "I haven't confirmed that this version is down. I'll keep trying. Open the link to check "
    "what is available now. If you still need help, ask an admin or an owner."
)
"""Every ending the host has not settled, where no chat can be told the result later (the web
app, MCP clients, the CLI): a deliberate difference from a chat
(`tests/parity/test_undo_deliberate_gaps.py`)."""
UNRESOLVED_IN_CHAT: Final = (
    "I haven't confirmed that this version is down. I'll keep trying and tell you in the chat "
    "where you asked. Open the link to check what is available now. If you still need help, "
    "ask an admin or an owner."
)
"""Every ending the host has not settled, for a claim whose result goes to a chat."""
EXPIRED: Final = (
    "The 30-day Undo window has ended. Ask me to take down the notebook that's there now."
)
NO_SUCH: Final = NO_SUCH_CHANGE.format(noun="change")
"""The one answer for a change that is missing, someone else's or another tool's."""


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
_OPEN = "id = :i AND state = 'intended'"
_LEASE = text(
    "UPDATE public.change_journal SET outside = outside || jsonb_build_object('lease', "
    f"CAST(:until AS text)) WHERE {_OPEN} AND "
    "COALESCE((outside->>'lease')::timestamptz, '-infinity') <= :now RETURNING id"
)
# A chat's ask fills a destination only before an answer is held: the routine reads the
# destination after it holds the answer, so a destination it did not read is never stored.
_FILL = text(
    "UPDATE public.change_journal SET outside = outside || jsonb_build_object('place', "
    f"CAST(:p AS jsonb)) WHERE {_OPEN} AND NOT outside ? 'place' AND NOT outside ? 'answer' "
    "RETURNING id"
)
_ANSWER = text(
    "UPDATE public.change_journal SET outside = outside || jsonb_build_object('answer', "
    f"CAST(:a AS text)) WHERE {_OPEN} AND NOT outside ? 'answer'"
)
_HELD = text(
    "SELECT state, outside->>'answer', outside->'place' FROM public.change_journal WHERE id = :i"
)
# The state comes from the answer the row holds, in the statement that settles it: a settled
# row is never written again, so a later answer cannot replace confirmed evidence.
_SETTLE = text(
    "UPDATE public.change_journal SET state = CASE outside->>'answer' WHEN 'removed' "
    "THEN 'confirmed' ELSE 'failed' END, settled_at = :now WHERE "
    f"{_OPEN} AND outside ? 'answer'"
)
# The claims a pass may send, least recently attempted first (a lease is its attempt's time
# plus `LEASE`), so a claim the host never settles keeps its claim but not its turn.
_DUE = text(
    "SELECT id, target, outside->>'link', outside ? 'answer' FROM public.change_journal "
    "WHERE state = 'intended' AND undoes IS NOT NULL AND tool = :tool AND "
    "COALESCE((outside->>'lease')::timestamptz, '-infinity') <= :now "
    "ORDER BY (outside->>'lease')::timestamptz NULLS FIRST, created_at, id LIMIT :n"
)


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


Send = Callable[[str, str], Awaitable[HostAnswer]]
"""Send one take-down request for `(slug, link)` to the notebook host."""
Tell = Callable[[TenantId, ChangeId, Place, str], Awaitable[None]]
"""Queue the result's words to the person in their chat, once per claim."""


@dataclass(frozen=True, slots=True)
class Io:
    """How a take-down reaches the notebook host and tells the person."""

    send: Send
    tell: Tell


@dataclass(frozen=True, slots=True)
class Bounds:
    """What one scheduler pass may spend: each claim's lease, the pass's seconds, the
    requests in all and the claims from one workspace."""

    lease: timedelta = LEASE
    budget: float = PASS_BUDGET
    max_sends: int = MAX_SENDS
    per_workspace: int = PER_WORKSPACE


PASS: Final = Bounds()
"""The scheduler's bounds."""


def host_sender(host: HttpUrl | None, secret: SecretStr | None, client: httpx.AsyncClient) -> Send:
    """The sender of every path, on `client`: a deployment with no notebook host proves
    nothing, as a host without the route does."""

    async def send(slug: str, link: str) -> HostAnswer:
        if host is None or secret is None:
            return "unavailable"
        return await take_down_on_host(
            slug=slug, link=link, host_url=host, admin_secret=secret, client=client
        )

    return send


def _within_lease(seconds: float, lease: timedelta) -> None:
    if seconds > lease.total_seconds():
        raise ValueError("an attempt must end inside its lease")


async def _lease(
    conn: AsyncConnection, tenant_id: TenantId, claim: ChangeId, now: datetime, lease: timedelta
) -> bool:
    """Take the claim's next send, if no other attempt holds it now."""
    await scope(conn, tenant_id)
    taken = await conn.execute(_LEASE, {"i": claim, "now": now, "until": (now + lease).isoformat()})
    return taken.first() is not None


async def settle_and_deliver(
    engine: AsyncEngine, tenant_id: TenantId, claim: ChangeId, answer: HostAnswer, tell: Tell,
    now: datetime,
) -> str | None:  # fmt: skip
    """The one routine that ends a claim: keep `answer` if it is the first proved one, queue
    the held answer's words to the claim's chat if it has one, then settle from the held
    answer. Returns the held answer; None while none is held, and the claim stays open."""
    async with engine.begin() as conn:
        await scope(conn, tenant_id)
        if answer in PROVED:
            await conn.execute(_ANSWER, {"a": answer, "i": claim})
        state, held, place = tuple((await conn.execute(_HELD, {"i": claim})).one())
    if held is None or state != "intended":
        return held
    if (where := _place(place)) is not None:
        await tell(tenant_id, claim, where, WORDS[held])
    async with engine.begin() as conn:
        await scope(conn, tenant_id)
        await conn.execute(_SETTLE, {"i": claim, "now": now})
    return held


def _unresolved(place: Place | None) -> str:
    return UNRESOLVED if place is None else UNRESOLVED_IN_CHAT


@dataclass(frozen=True, slots=True)
class _Taken:
    """The claim an ask works on, whether it sends, and the claim's chat."""

    claim: ChangeId
    pub: Publication
    sends: bool
    place: Place | None


async def _take(conn: AsyncConnection, ask: Ask, now: datetime, lease: timedelta) -> _Taken | str:
    """The claim this ask works on; or the words it ends with at once."""
    tenant_id, change, maker, place = ask.tenant_id, ask.change, ask.maker, ask.place
    pub = await own_publication(conn, tenant_id, change, maker)
    if pub is None:
        return NO_SUCH
    held = pub.claim
    if held is None:
        if now - pub.created_at > UNDO_WINDOW:
            return EXPIRED
        fresh = await claim_undo(conn, ask, pub, now=now, lease_until=now + lease)
        if fresh is not None:
            return _Taken(fresh, pub, True, place)
        again = await own_publication(conn, tenant_id, change, maker)  # another ask won
        held = None if again is None else again.claim
        if held is None:
            return _unresolved(place)
    if held.state != "intended":
        return WORDS[str(held.answer)]
    where = held.place
    if where is None and place is not None and held.answer is None:
        filled = await conn.execute(_FILL, {"i": held.id, "p": place.model_dump_json()})
        where = place if filled.first() is not None else None
    if held.answer is None and not await _lease(conn, tenant_id, held.id, now, lease):
        return _unresolved(where)
    return _Taken(held.id, pub, held.answer is None, where)


async def press(
    engine: AsyncEngine, ask: Ask, *, now: datetime, io: Io, lease: timedelta = LEASE,
    wait: float = IN_CALL,
) -> str:  # fmt: skip
    """Undo the asker's publication; the person's words. Every path calls it. A
    missing publication or someone else's gets one answer before any host call. The claim's
    stored chat is where a later result goes: a chat's ask fills it while it is empty. A
    repeated ask sends nothing while another attempt holds the claim. The whole call ends
    within `wait`, the claim left as it is."""
    _within_lease(wait, lease)
    where, ending = ask.place, None
    try:
        async with asyncio.timeout(wait):
            async with engine.begin() as conn:
                taken = await _take(conn, ask, now, lease)
            if isinstance(taken, str):
                return taken
            where = taken.place
            answer: HostAnswer = "no_answer"
            if taken.sends:
                answer = await io.send(taken.pub.slug, taken.pub.link)
            ending = await settle_and_deliver(
                engine, ask.tenant_id, taken.claim, answer, io.tell, now
            )
    except TimeoutError:
        pass
    return _unresolved(where) if ending is None else WORDS[ending]


@dataclass(frozen=True, slots=True)
class PassResult:
    sent: int = 0
    settled: int = 0


async def redrive(
    engine: AsyncEngine, tenant_ids: Sequence[TenantId], *, start: int,
    now: Callable[[], datetime], io: Io, bounds: Bounds = PASS,
) -> PassResult:  # fmt: skip
    """One bounded pass over open claims, workspaces taken round the list from `start`. At
    most `max_sends` requests in all and `per_workspace` claims from one workspace, the least
    recently attempted first; each claim is leased just before its send, and no claim starts
    once `budget` seconds have passed (`Bounds`). A claim the host does not settle stays
    open."""
    lease, budget, max_sends = bounds.lease, bounds.budget, bounds.max_sends
    _within_lease(budget, lease)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + budget
    sent = settled = 0
    count = len(tenant_ids)
    ordered = [tenant_ids[(start + i) % count] for i in range(count)]
    try:
        async with asyncio.timeout_at(deadline):
            for tenant_id in ordered:
                if sent >= max_sends:
                    break
                async with engine.begin() as conn:
                    await scope(conn, tenant_id)
                    due = (
                        await conn.execute(
                            _DUE, {"now": now(), "n": bounds.per_workspace, "tool": TOOL}
                        )
                    ).all()
                for cid, slug, link, answered in due:
                    if sent >= max_sends or loop.time() >= deadline:
                        break
                    claim = ChangeId(uuid.UUID(str(cid)))
                    async with engine.begin() as conn:
                        if not await _lease(conn, tenant_id, claim, now(), lease):
                            continue
                    answer: HostAnswer = "no_answer"
                    if not answered:
                        sent += 1
                        answer = await io.send(str(slug), str(link))
                    if await settle_and_deliver(engine, tenant_id, claim, answer, io.tell, now()):
                        settled += 1
    except TimeoutError:
        pass
    return PassResult(sent, settled)


def chat_teller(
    sessionmaker: async_sessionmaker[AsyncSession], *, now: Callable[[], datetime]
) -> Tell:
    """Tell by a wake in the chat the person asked from (`reason="job_finished"`), keyed by
    the claim, so a second delivery of one claim queues nothing."""

    async def tell(tenant_id: TenantId, claim: ChangeId, place: Place, words: str) -> None:
        request = ContinuationRequest(
            tenant_id=tenant_id, platform=place.platform,
            parent_channel_id=place.parent_channel_id, thread_id=place.thread_id,
            requester_account_id=place.account_id, requester_external_user_id=place.user_id,
            target_ma_agent_id=place.agent_ma_id, target_name=place.agent_name,
            reason="job_finished", requested_work=f"Tell the person, in these words: {words}",
            idempotency_key=uuid.uuid5(uuid.NAMESPACE_URL, f"take_down:{claim}"),
        )  # fmt: skip
        try:
            await enqueue_wake(sessionmaker, request, available_at=now())
        except IntegrityError:
            # Two deliveries of one claim at once: the other's wake is the one.
            async with sessionmaker() as session:
                if await get_continuation(session, idempotency_key=request.idempotency_key):
                    return
            raise

    return tell
