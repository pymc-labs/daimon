"""Human asks on chat: what an approval or question posts, where each post landed, and the
reminders, updates and owner notice that follow.

An ask goes by DM to each person the wait names (`deliver: dm`), or as one root message in
a channel that opens a thread and tags them (`deliver: thread`); the inbox lists it either
way. A test run asks its tester only. Each post is a `workflow_deliveries` job, so a
Finish's rules apply at post time; a post records where it landed (`workflow_wait_posts`),
which is what lets a reply there answer. A held or refused ask stays in the inbox and tells
the owner once.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Final, Literal, cast

from daimon.core.delivery import note_words
from daimon.core.notice_facts import fact_lines, moment
from daimon.core.stores import (
    workflow_deliveries,
    workflow_runs,
    workflow_triggers,
    workflow_waits,
    workflows,
)
from daimon.core.stores.workflow_deliveries import DeliveryKind, DeliveryRow
from daimon.core.stores.workflow_run_events import NewEvent, append_events
from daimon.core.stores.workflow_runs import RunRow
from daimon.core.stores.workflow_waits import Wait, WaitPost
from daimon.core.workflows.delivery import (
    ASK_CLOSED,
    MENTION_CAP,
    NOTHING_TO_POST,
    Reach,
    address,
    dm_target,
    queue_post,
    target_for,
)
from daimon.core.workflows.engine import Event
from daimon.core.workflows.views import people_of
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession

__all__ = [
    "Ask",
    "ALWAYS_ALLOW",
    "AskShape",
    "ask_of",
    "queue",
    "queue_answered",
    "queue_reminders",
    "queue_updates",
    "record_post",
    "reminders_of",
    "reply_words",
    "tell_owner_undelivered",
    "update_of",
]

AskShape = Literal["approve", "choice", "text", "form", "question"]
#: The route that adds a tool to a step for good. Typed, it is the whole reply, so
#: "always ask me first" does not choose it.
ALWAYS_ALLOW: Final = ("always", "Always allow")


def route_label(route: str) -> str:
    """The word a button, and a recap of its answer, uses for a route."""
    words = route.replace("_", " ")
    return words[:1].upper() + words[1:]


@dataclass(frozen=True)
class Box:
    """One answer field asked in chat: free text, or a pick when `choices` is set."""

    name: str
    title: str
    choices: tuple[str, ...] = ()
    required: bool = True
    #: The field's `maxLength`; the platform's own limit (`PLATFORM_LIMITS`) applies when smaller.
    max_length: int | None = None


def box_of(raw: dict[str, Any]) -> Box:
    """A `Box` from an ask payload's `fields` entry."""
    choices = cast("list[object]", raw.get("choices") or [])
    return Box(
        str(raw["name"]),
        str(raw["title"]),
        tuple(str(c) for c in choices),
        raw.get("required") is not False,
        max_length=n if isinstance(n := raw.get("max_length"), int) else None,
    )


@dataclass(frozen=True)
class Ask:
    """What a wait's chat posts carry, built by the code that opens the wait. `text` is the
    body under the title, which `queue` makes the post's heading."""

    deliver: str
    workflow: str
    title: str
    text: str
    shape: AskShape
    #: `(name, label)` per button, the primary last.
    routes: tuple[tuple[str, str], ...]
    home: str | None = None
    #: `origin`, a channel or thread id, rendered when the spec templated it.
    channel: str | None = None
    #: A templated channel must land in these (`delivery.address`).
    templated: bool = False
    destinations: tuple[str, ...] = ()
    files: tuple[dict[str, JsonValue], ...] = ()
    #: A form's fields, asked in the platform's modal.
    fields: tuple[Box, ...] = field(default=())
    #: A reply that starts with no option word is an answer too (`otherwise`).
    otherwise: bool = False


def _hint(ask: Ask) -> str:
    if ask.shape == "form":
        return "Use the Answer button to fill it in."
    if ask.shape in ("text", "question"):
        return "Reply here or use the Answer button."
    if ask.otherwise:
        return "Use a button, or reply here."
    return f"Use a button, or reply {reply_words(ask.routes)}."


def reply_words(routes: Sequence[tuple[str, str]]) -> str:
    """How a typed answer names its route (`answers.claim_reply`)."""
    words = " or ".join(label.casefold() for name, label in routes if (name, label) != ALWAYS_ALLOW)
    alone = f", or with only {ALWAYS_ALLOW[1].casefold()}" if ALWAYS_ALLOW in routes else ""
    return f"starting with {words}{alone}"


def ask_of(payload: dict[str, Any]) -> dict[str, Any] | None:
    """A delivery's ask part, or None for a Finish or notice."""
    raw = payload.get("ask")
    return raw if isinstance(raw, dict) else None  # pyright: ignore[reportUnknownVariableType]


def _targets(run: RunRow, addressees: Sequence[str], ask: Ask) -> list[dict[str, Any]]:
    if run.mode == "test":
        return [dm_target(run.run_as_account_id, home=ask.home)]
    if ask.deliver == "dm":
        return [dm_target(a, home=ask.home) for a in addressees]
    channel = ask.channel or ask.home
    if ask.deliver != "thread" or channel is None:
        return []
    target = address(
        channel,
        templated=ask.templated,
        home=ask.home,
        mode="live",
        run_as=None,
        owner=None,
        reach=Reach(ask.destinations, run.origin),
    )
    # An origin message on Discord gets its thread first, and the ask goes in it.
    return [target | {"open_thread": target["kind"] == "channel" and "open_on" not in target}]


async def queue(
    session: AsyncSession,
    *,
    run: RunRow,
    wait_id: uuid.UUID,
    addressees: Sequence[str],
    ask: Ask,
) -> list[Event]:
    """One post per DM addressee, or one thread root; none for an inbox-only ask."""
    events: list[Event] = []
    for target in _targets(run, addressees, ask):
        payload: dict[str, Any] = {
            "text": "\n\n".join(
                p for p in (f"## {' '.join(ask.title.split())}", ask.text, _hint(ask)) if p
            ),
            "files": list(ask.files),
            "workflow": ask.workflow,
            "run_number": run.number,
            "speaker": None if run.run_as_account_id is None else str(run.run_as_account_id),
            "home": ask.home,
            # A thread ask tags the people it asks; a DM reaches them already.
            "mention": []
            if target.get("kind") == "dm"
            else [f"person:{a}" for a in addressees][:MENTION_CAP],
            "ask": {
                "wait_id": str(wait_id),
                "title": ask.title,
                "shape": ask.shape,
                "routes": [{"name": n, "label": label} for n, label in ask.routes],
                "fields": [
                    {"name": b.name, "title": b.title, "choices": list(b.choices)}
                    | ({} if b.required else {"required": False})
                    | ({} if b.max_length is None else {"max_length": b.max_length})
                    for b in ask.fields
                ],
                "addressee": target.get("account_id"),
                **({"otherwise": True} if ask.otherwise else {}),
                "body": ask.text,
            },
        }
        delivery_id = await workflow_deliveries.queue_delivery(
            session,
            tenant_id=run.tenant_id,
            workflow_id=run.workflow_id,
            run_id=run.id,
            wait_id=wait_id,
            kind="ask",
            target=target,
            payload=payload,
        )
        events.append(
            Event("delivery.queued", None, {"delivery_id": str(delivery_id), "kind": "ask"})
        )
    return events


async def record_post(
    session: AsyncSession,
    row: DeliveryRow,
    *,
    platform: str,
    channel_id: str,
    thread_id: str | None,
    message_id: str,
    link: str | None = None,
    at: datetime,
) -> WaitPost | None:
    """Where an ask landed, so a reply there answers it; `wait.posted` on the run's ledger.

    `thread_id` is the thread the ask went into. It is kept only for a thread the ask owns:
    one rooted at the ask, or one this run's posts opened. Any message there answers. In
    another thread only a reply to the ask does; the rest is ordinary chat."""
    ask = ask_of(row.payload)
    if row.kind != "ask" or ask is None or row.wait_id is None or row.run_id is None:
        return None
    if (
        thread_id is not None
        and not _rooted(thread_id, message_id)
        and thread_id not in await workflow_deliveries.opened_threads(session, row.run_id)
    ):
        thread_id = None
    raw = ask.get("addressee")
    addressee = uuid.UUID(raw) if isinstance(raw, str) else None
    post = await workflow_waits.record_post(
        session,
        tenant_id=row.tenant_id,
        wait_id=row.wait_id,
        platform=platform,
        channel_id=channel_id,
        thread_id=thread_id,
        message_id=message_id,
        addressee_account_id=addressee,
    )
    sent: dict[str, JsonValue] = {
        "platform": platform,
        "kind": "dm" if row.target.get("kind") == "dm" else "thread",
        "addressee": raw if isinstance(raw, str) else None,
        "link": link,
        "at": at.isoformat(),
    }
    await append_events(
        session,
        run_id=row.run_id,
        events=[NewEvent("wait.posted", None, {"id": str(row.wait_id), "sent": sent})],
        actor="delivery",
        at=at,
    )
    return post


def _rooted(thread_id: str, message_id: str) -> bool:
    """A thread started on the ask: Slack `<channel>:<ts>`, Teams `<channel>;messageid=<id>`,
    or a Discord thread made from the message, which takes the message's id."""
    return re.split(r"[:=]", thread_id)[-1] == message_id


async def _queue_on_posts(
    session: AsyncSession,
    wait: Wait,
    *,
    kind: DeliveryKind,
    target_kind: str,
    text: Callable[[WaitPost], str],
) -> int:
    run = await workflow_runs.get_run(session, wait.run_id)
    if run is None:
        return 0
    sent = await workflow_deliveries.deliveries_of_wait(session, wait.id)
    base = next((d.payload for d in sent if d.kind == "ask"), None)
    if base is None:
        return 0
    posts = await workflow_waits.posts_of_wait(session, wait.id)
    for post in posts:
        await workflow_deliveries.queue_delivery(
            session,
            tenant_id=wait.tenant_id,
            workflow_id=run.workflow_id,
            run_id=run.id,
            wait_id=wait.id,
            kind=kind,
            target={
                "kind": target_kind,
                "channel_id": post.channel_id,
                "thread_id": post.thread_id,
                "message_id": post.message_id,
            },
            payload={
                "text": text(post),
                "files": [],
                "workflow": base.get("workflow"),
                "run_number": base.get("run_number"),
                "speaker": base.get("speaker"),
                "update": kind == "ask_update",
                "direct": post.addressee_account_id is not None,
                # A settled question needs no reminder, so its update takes them away.
                "reminders": _reminders(sent, post) if kind == "ask_update" else [],
            },
        )
    return len(posts)


def _reminders(sent: Sequence[DeliveryRow], post: WaitPost) -> list[str]:
    """The reminders posted under the ask at `post`, by message id."""
    return [
        str(d.placed["message"])
        for d in sent
        if d.kind == "reminder"
        and d.placed
        and d.placed.get("message")
        and (d.target.get("channel_id"), d.target.get("message_id"))
        == (post.channel_id, post.message_id)
    ]


def reminders_of(payload: dict[str, Any]) -> list[str]:
    """The reminders an ask's update deletes, by message id."""
    return [str(m) for m in cast("list[object]", payload.get("reminders") or [])]


async def queue_reminders(session: AsyncSession, wait: Wait) -> int:
    """A reminder in each DM or thread the ask went to."""
    title = str((wait.shown or {}).get("title") or "This question")
    text = f"Reminder: {title} is still waiting for an answer."
    return await _queue_on_posts(
        session, wait, kind="reminder", target_kind="reply", text=lambda _: text
    )


async def queue_updates(
    session: AsyncSession, wait: Wait, status: str, *, own: Mapping[uuid.UUID, str] | None = None
) -> int:
    """Each posted ask edited to say how it ended; its buttons go. A person in `own` reads
    their own words in their DM."""
    asked = [
        d for d in await workflow_deliveries.deliveries_of_wait(session, wait.id) if d.kind == "ask"
    ]
    ask = ask_of(asked[0].payload) if asked else None
    title = " ".join(str(ask.get("title") or "").split()) if ask else ""
    body = str(ask.get("body") or "") if ask else ""

    def text(post: WaitPost) -> str:
        account = post.addressee_account_id
        said = (own or {}).get(account, status) if account is not None else status
        return "\n\n".join(p for p in (f"## {title}" if title else "", body, said) if p)

    return await _queue_on_posts(session, wait, kind="ask_update", target_kind="edit", text=text)


async def queue_answered(session: AsyncSession, wait: Wait, *, by: uuid.UUID, label: str) -> int:
    """`queue_updates` for an answer: everyone reads who gave it, except the person who did,
    in their own DM."""
    names = await people_of(session, wait.tenant_id, [by])
    name = names[by].name if by in names else "someone"
    return await queue_updates(session, wait, f"{label} by {name}.", own={by: f"{label}."})


async def update_of(
    session: AsyncSession, wait_id: uuid.UUID, *, channel_id: str, message_id: str
) -> DeliveryRow | None:
    """The newest update queued for the ask at this message: its words now that it is over."""
    found = [
        d
        for d in await workflow_deliveries.deliveries_of_wait(session, wait_id)
        if d.kind == "ask_update"
        and (d.target.get("channel_id"), d.target.get("message_id")) == (channel_id, message_id)
    ]
    return found[-1] if found else None


#: Notes that mean there was nothing to tell: the post was empty or its wait already closed.
_QUIET: Final = frozenset({ASK_CLOSED, NOTHING_TO_POST, "no_result"})


async def tell_owner_undelivered(
    session: AsyncSession, row: DeliveryRow, note: str | None, *, now: datetime
) -> None:
    """An ask or a Finish's result that did not go: tell the owner, once per wait for an ask;
    the inbox still lists an ask. For results of runs chat messages started, which may come
    each minute, once a day per workflow and reason; for a reaction, never. The notice goes to
    the home channel, or to the owner by DM when the home channel is where the post failed."""
    if row.kind not in ("ask", "finish") or row.run_id is None or note in _QUIET:
        return
    if row.target.get("kind") == "react":
        return
    ask = row.kind == "ask"
    if ask and row.wait_id is None:
        return
    if ask and any(
        d.kind == "notice"
        for d in await workflow_deliveries.deliveries_of_wait(
            session, cast("uuid.UUID", row.wait_id)
        )
    ):
        return
    workflow = await workflows.get_workflow(
        session, tenant_id=row.tenant_id, workflow_id=row.workflow_id
    )
    if workflow is None or workflow.owner_account_id is None:
        return
    details = ask_of(row.payload) or {}
    raw = details.get("addressee")
    speaker = _account(row.payload.get("speaker"))
    wanted = [a for a in (_account(raw), speaker) if a is not None]
    names = await people_of(session, row.tenant_id, wanted)
    who = "the people it asks"
    if (addressee := _account(raw)) is not None:
        who = names[addressee].name if addressee in names else "a person"
    run_as = names[speaker].name if speaker is not None and speaker in names else None
    why = note_words(note, who=run_as) or "the post was not allowed"
    home = row.payload.get("home") if ask else workflow.home_channel_id
    # The place that failed is not a place to say so: the owner hears by DM instead.
    target = (
        target_for("home", home=home, mode="live", run_as=None, owner=None)
        if isinstance(home, str) and row.target.get("home") is not True
        else dm_target(workflow.owner_account_id, home=None)
    )
    run = await workflow_runs.get_run(session, row.run_id)
    if run is None or (not ask and run.mode != "live"):
        return
    topic = f"undelivered:{note}"
    daily = not ask and run.trigger_kind == "message"
    if daily and await workflow_triggers.notice_sent_since(
        session, workflow_id=workflow.id, topic=topic, since=now - timedelta(days=1)
    ):
        return
    # Lazy: the notices module reads the run's views, which reach this one.
    from daimon.core.workflows.notices import chat_platform

    facts = fact_lines(
        ("Run", str(run.number)),
        ("Tried", moment(now, await chat_platform(session, row.tenant_id))),
        ("Step", str(details.get("title") or "") if ask else None),
        ("Cause", f"{why[:1].upper()}{why[1:]}."),
    )
    title = f"could not ask {who}" if ask else "result not posted"
    await queue_post(
        session,
        run=run,
        workflow=workflow,
        kind="notice",
        targets=[target],
        text=f"{facts}\n\nThe question waits in the Workflows inbox." if ask else facts,
        files=[],
        speaker=workflow.owner_account_id,
        wait_id=row.wait_id if ask else None,
        extra={"title": f"{workflow.name}{' ' if ask else ': '}{title}"}
        | ({"topic": topic} if daily else {}),
    )


def _account(raw: object) -> uuid.UUID | None:
    try:
        return uuid.UUID(raw) if isinstance(raw, str) else None
    except ValueError:
        return None
