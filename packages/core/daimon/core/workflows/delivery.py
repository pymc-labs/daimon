"""Workflow posts: what a run queues when it ends, and the rules each post passes.

A Finish with `deliver` queues one `finish` post when its run succeeds, and a post step
one `post` as it runs (`queue_deliver`). A live run that fails or times out queues one
`notice` to the owner, unless the run before it failed too. Every one of them is written by
`queue_post`. A Finish or post speaks for the run-as person, a notice for the owner.

A templated `to`, `also` or `mention` must land in the spec's `destinations`, a thread
under a listed channel, the run's origin or a thread this run's posts opened. A templated
`to` or `also` may also DM a person this run's asks DMed, who it reaches already; anything else
is refused `not_a_destination` (at queue time, or at post time where only the platform knows
a thread's parent). Literal ids were approved at publish. At post time the
rules of a routine's result apply (`clear_post`, then `post_refusal` once the adapter has
placed the channel): a live workspace, a readable access policy, a speaker still allowed
to invoke, no write protection, the audience gate, and reach. The adapter checks that
the speaker may post in the channel themselves.

A post to a person's DM (`owner`, `run_as`, an ask's addressee, and every test run, which
delivers to the tester) goes on the workspace's platform when it has DMs on and the person
is linked there; the channel rules then have no channel to check.
"""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, Final, Literal, cast

import structlog
from anthropic import AsyncAnthropic
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Action, Place, Subject, Surface, authorize
from daimon.core.config import DirectMessagePolicy, Settings, env_admits
from daimon.core.delivery import (
    CREATOR_ACCESS_UNAVAILABLE,
    FILES_FAILED,
    DeliveryOutcome,
    job_payload,
    note_words,
)
from daimon.core.errors import UserFacingError
from daimon.core.fire.subject import Subject as Facts
from daimon.core.media.filenames import sanitize_title
from daimon.core.membership import MembershipResolver
from daimon.core.membership_subject import resolve_subject
from daimon.core.notice_facts import fact_lines
from daimon.core.outbound.mentions import (
    Platform,
    RenderedPost,
    attribution_line,
    render_post,
    source_line,
)
from daimon.core.outbound.opt_out import untag_opted_out
from daimon.core.outbound.reach import ReachPlan, ReachTally, check_reach
from daimon.core.output_delivery import (
    MAX_BYTES_CEILING,
    DeliverableFile,
    file_label,
)
from daimon.core.routine_delivery import creator_refusal_for
from daimon.core.routine_files import UNREADABLE, RoutineFile, deliverable
from daimon.core.routine_hold import DeliveryGate, workflow_delivery_gate
from daimon.core.routine_service import PlacementUnchecked
from daimon.core.rule_views import keeps_routine_inside
from daimon.core.stores import (
    platform_names,
    web_people,
    workflow_deliveries,
    workflow_runs,
    workflow_threads,
    workflow_waits,
)
from daimon.core.stores import workflows as workflows_store
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.accounts import get_account
from daimon.core.stores.direct_messages import dm_enabled
from daimon.core.stores.domain import Role
from daimon.core.stores.identity import platform_external_ids
from daimon.core.stores.lead_intake import notice_accounts
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workflow_deliveries import DeliveryRow
from daimon.core.stores.workflow_runs import RunRow
from daimon.core.stores.workflows import WorkflowRow
from daimon.core.turn.reply_links import display_reply_links
from daimon.core.web_links import WebAt
from daimon.core.workflows import people
from daimon.core.workflows.engine import (
    STEP_WARNING,
    Event,
    RunEnd,
    RunFacts,
    StepView,
    earlier_file_ids,
    expression_context,
    file_refs,
)
from daimon.core.workflows.expressions import ExpressionError, expressions_in, render
from daimon.core.workflows.spec import (
    Deliver,
    FinishNode,
    MentionTrigger,
    MessageTrigger,
    PostNode,
    Spec,
    private_steps,
)
from pydantic import JsonValue, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = [
    "ASK_CLOSED",
    "DM_OFF",
    "NOTHING_TO_POST",
    "NOT_A_DESTINATION",
    "PostFiles",
    "ThreadAlive",
    "Reach",
    "WorkflowPost",
    "address",
    "clear_post",
    "DestinationProblems",
    "destination_problems",
    "files_after_post",
    "is_direct",
    "load_files",
    "place_refusal",
    "origin_target",
    "post_refusal",
    "post_text",
    "prepare_files",
    "queue_deliver",
    "queue_failure_notice",
    "queue_finish",
    "queue_post",
    "reach_limits",
    "target_for",
    "titled_thread",
    "unsent_line",
    "with_cut",
]

log = structlog.get_logger(__name__)

DM_OFF: Final[str] = "dm_disabled"
#: An ask or reminder whose wait closed before it went: nothing to post, no one to tell.
ASK_CLOSED: Final[str] = "ask_closed"
#: The title of a notice queued before notices carried their own.
NOTICE_TITLE: Final[str] = "Workflow run failed"
#: A templated address outside the spec's destinations, the run's origin and its own threads.
NOT_A_DESTINATION: Final[str] = "not_a_destination"
_KEYWORDS: Final = frozenset({"home", "owner", "run_as", "origin"})
#: What one post carries at most; the rest is cut and logged (`_cut`).
TITLE_CAP: Final = 100
ALSO_CAP: Final = 5
MENTION_CAP: Final = 10
MAX_FILES: Final = 10
PostKind = Literal["finish", "post", "notice"]
_SLACK_THREAD: Final[re.Pattern[str]] = re.compile(r"([CG][A-Z0-9]{2,}):([0-9]+\.[0-9]+)")
_TEAMS_THREAD: Final[str] = ";messageid="


def target_for(
    to: str,
    *,
    home: str | None,
    mode: str,
    run_as: uuid.UUID | None,
    owner: uuid.UUID | None,
) -> dict[str, Any]:
    """Where `deliver.to` points: `home`, `owner`, `run_as`, or a channel or thread id.

    A Slack thread is `<channel>:<ts>`, a Teams one `<channel>;messageid=<id>`; a Discord
    thread is a channel id the poster resolves. A test run delivers to the tester only.
    """
    if mode == "test" or to in ("owner", "run_as"):
        account = owner if to == "owner" and mode == "live" else run_as
        return dm_target(account, home=home)
    channel = home if to == "home" else to
    thread: str | None = None
    if channel is not None and _TEAMS_THREAD in channel:
        channel, _, thread = channel.partition(_TEAMS_THREAD)
    elif channel is not None and (match := _SLACK_THREAD.fullmatch(channel)):
        channel, thread = match.group(1), match.group(2)
    return {
        "kind": "channel" if thread is None else "thread",
        "channel_id": channel,
        "thread_id": thread,
        "home": channel is not None and channel == home,
    }


def recipient(run: RunRow, spec: Spec) -> uuid.UUID | None:
    """Whom `run_as` addresses: who started the run by hand, else its maker. Always the maker
    when it is sealed or reads their personal memory."""
    by_hand = run.mode == "live" and run.trigger_kind in ("manual", "mention", "call")
    if by_hand and not spec.sealed and not private_steps(spec):
        return run.started_by or run.run_as_account_id
    return run.run_as_account_id


def dm_target(account: uuid.UUID | str | None, *, home: str | None) -> dict[str, Any]:
    """A DM to `account`. `via` is the home channel, where Teams finds the person's roster id."""
    return {"kind": "dm", "account_id": None if account is None else str(account), "via": home}


@dataclass(frozen=True)
class Reach:
    """Where a templated address may land besides a listed destination."""

    destinations: tuple[str, ...] = ()
    #: The chat message the run started from (`workflow_runs.origin`).
    origin: Mapping[str, Any] | None = None
    #: Threads this run's own posts opened.
    opened: frozenset[str] = frozenset()
    #: `person:<account id>` of each person this run's asks DMed.
    asked: frozenset[str] = frozenset()


def origin_target(
    origin: Mapping[str, Any], *, home: str | None, title: str | None = None
) -> dict[str, Any]:
    """The thread the run started from. A Slack or Teams message not in a thread is replied
    under; a Discord one gets a thread on it (`open_on`, named `title`)."""
    platform = origin.get("platform")
    channel, thread = str(origin.get("channel") or ""), origin.get("thread")
    message = origin.get("message")
    live: dict[str, Any] = {"home": home, "mode": "live", "run_as": None, "owner": None}
    if platform == "discord":
        # A Discord thread is a channel: an origin in one names it as its channel.
        target = target_for(str(thread or channel), **live)
        return (
            target
            if thread or not message
            else target | {"open_on": str(message)} | ({"title": title} if title else {})
        )
    if thread is None and (platform != "teams" or _TEAMS_THREAD not in channel) and message:
        thread = message
    if thread is None or _TEAMS_THREAD in channel:
        return target_for(channel, **live)
    under = str(thread).rsplit(":", 1)[-1]
    return target_for(f"{channel}{_TEAMS_THREAD if platform == 'teams' else ':'}{under}", **live)


def _reaction_target(run: RunRow) -> dict[str, Any] | None:
    """The message a live run started from, to react on: in its thread when it is in one, which
    on Discord is a channel. None when no person's Discord message started it: started from a
    card, a run's `origin` is that card."""
    origin = run.origin or {}
    if run.mode != "live" or run.trigger_kind not in ("mention", "message"):
        return None
    if origin.get("platform") != "discord" or not origin.get("message"):
        return None
    channel = str(origin.get("thread") or origin.get("channel") or "")
    return {"kind": "react", "channel_id": channel, "message_id": str(origin["message"])}


def _titled(target: dict[str, Any], title: str | None) -> dict[str, Any]:
    return target | {"title": title} if title and target["kind"] == "channel" else target


def _place(target: Mapping[str, Any]) -> tuple[object, object]:
    return target.get("channel_id"), target.get("thread_id")


def address(
    value: str,
    *,
    templated: bool,
    home: str | None,
    mode: str,
    run_as: uuid.UUID | None,
    owner: uuid.UUID | None,
    reach: Reach,
    title: str | None = None,
) -> dict[str, Any]:
    """Where one `to` value points. A templated one outside `reach` is refused here, or checked
    at post time against the listed channels (`within`) when only the platform knows whether
    it is a thread under one of them."""
    if mode == "test":
        return dm_target(run_as, home=home)
    if value == "origin":
        if reach.origin is None:
            return _titled(
                target_for("home", home=home, mode=mode, run_as=run_as, owner=owner), title
            )
        return origin_target(reach.origin, home=home, title=title)
    if value.startswith("person:"):
        target = dm_target(value.removeprefix("person:"), home=home)
        listed = not templated or value in reach.destinations or value in reach.asked
        return target if listed else target | {"refused": NOT_A_DESTINATION}
    target = _titled(target_for(value, home=home, mode=mode, run_as=run_as, owner=owner), title)
    if not templated or value in _KEYWORDS or value in reach.destinations:
        return target
    origin = None if reach.origin is None else origin_target(reach.origin, home=home)
    if (
        value in reach.opened
        or (origin is not None and _place(target) in (_place(origin), (origin["channel_id"], None)))
        or (target["kind"] == "thread" and target["channel_id"] in reach.destinations)
    ):
        return target
    channels = [d for d in reach.destinations if not d.startswith("person:")]
    return target | ({"within": channels} if channels else {"refused": NOT_A_DESTINATION})


def _flat(value: JsonValue) -> list[str]:
    return [str(v) for v in value if v is not None] if isinstance(value, list) else [str(value)]


async def queue_post(
    session: AsyncSession,
    *,
    run: RunRow,
    workflow: WorkflowRow,
    kind: PostKind,
    targets: Sequence[dict[str, Any]],
    text: str,
    files: list[JsonValue],
    speaker: uuid.UUID | None,
    mention: Sequence[str] = (),
    step_id: uuid.UUID | None = None,
    wait_id: uuid.UUID | None = None,
    extra: Mapping[str, Any] | None = None,
    status: Literal["pending", "skipped"] = "pending",
    note: str | None = None,
) -> tuple[uuid.UUID, list[Event]]:
    """The one writer of a run's own posts (Finish, post step, notice):
    the first target is the post, any others its `also` DMs. `extra` adds payload fields.
    Returns the post's id and the ledger events."""
    payload: dict[str, Any] = {
        **(extra or {}),
        "text": text,
        "files": files,
        "workflow": workflow.name,
        "run_number": run.number,
        "speaker": None if speaker is None else str(speaker),
        "mention": list(mention),
    }
    ids: list[uuid.UUID] = []
    for index, target in enumerate(targets):
        ids.append(
            await workflow_deliveries.queue_delivery(
                session,
                tenant_id=run.tenant_id,
                workflow_id=run.workflow_id,
                run_id=run.id,
                wait_id=wait_id,
                step_id=step_id if index == 0 else None,
                kind=kind,
                target=target,
                payload=payload if index == 0 else payload | {"mention": []},
                status=status,
                note=note,
            )
        )
    events = [Event("delivery.queued", None, {"delivery_id": str(i), "kind": kind}) for i in ids]
    return ids[0], events


#: The note of a post with no words and no files, which settles without going.
NOTHING_TO_POST: Final = "nothing_to_post"


async def queue_deliver(
    session: AsyncSession,
    *,
    run: RunRow,
    workflow: WorkflowRow,
    spec: Spec,
    deliver: Deliver,
    context: dict[str, JsonValue],
    now: datetime,
    kind: Literal["finish", "post"],
    fallback: JsonValue = None,
    step_id: uuid.UUID | None = None,
    step_key: str | None = None,
) -> tuple[uuid.UUID, list[Event]]:
    """Render a Finish's or post step's `deliver` and queue it; the message is `fallback`
    unless it names one. `step_key` keys the post's send-time warnings to its step, so a
    private post's are hidden as its files are. Raises `ExpressionError`."""
    if deliver.react is not None:
        # The emoji is the post's text, so an empty one settles as any empty post does.
        emoji = _text(render(deliver.react, context, now=now)).strip()
        on = _reaction_target(run)
        return await queue_post(
            session,
            run=run,
            workflow=workflow,
            kind=kind,
            targets=[on or {"kind": "react"}],
            text=emoji,
            files=[],
            status="pending" if emoji and on else "skipped",
            note=None if emoji and on else NOTHING_TO_POST,
            speaker=run.run_as_account_id,
            step_id=step_id,
        )
    home, owner = _home(spec, workflow.home_channel_id), workflow.owner_account_id
    reach = Reach(
        tuple(spec.destinations or ()),
        run.origin,
        frozenset(await workflow_deliveries.opened_threads(session, run.id)),
        frozenset(f"person:{a}" for a in await workflow_waits.dm_addressee_ids(session, run.id)),
    )

    def rendered(template: str) -> list[str]:
        return _flat(render(template, context, now=now))

    title = None
    cuts: list[str | None] = []
    if deliver.thread is not None:
        # An empty title would post at the channel root: the run's label names its thread.
        asked = " ".join(rendered(deliver.thread))
        title = (asked or run.label or f"Run {run.number}")[:TITLE_CAP]
        cuts.append(_cut(run, "title", len(asked), TITLE_CAP))
    to = " ".join(rendered(deliver.to))
    run_as = recipient(run, spec)
    common: dict[str, Any] = {"home": home, "mode": run.mode, "run_as": run_as}
    also: list[dict[str, Any]] = []
    mention: list[str] = []
    live = run.mode == "live"
    named = [(raw, rendered(raw)) for raw in deliver.also or []] if live else []
    tagged = [(raw, rendered(raw)) for raw in deliver.mention or []] if live else []
    person_to = [to] if live and to.startswith("person:") else []
    chat = [
        v
        for v in [*person_to, *reach.destinations, *(v for _, vs in named + tagged for v in vs)]
        if live and people.chat_user(v)
    ]
    found = await people.resolve(session, run.tenant_id, chat)
    dropped = [people.unlinked(v) for v in dict.fromkeys(chat) if v not in found]

    def linked(values: list[str]) -> list[str]:
        """A chat user id as its account (`person:<id>`); one linked to no one is left out."""
        return [
            f"person:{found[v]}" if v in found else v
            for v in values
            if not people.chat_user(v) or v in found
        ]

    if live:
        reach = replace(reach, destinations=tuple(linked(list(reach.destinations))))
    # `to` names a person as `also` does; one linked to no one finds no one to send to.
    target = address(
        f"person:{found[to]}" if to in found else to,
        templated=bool(expressions_in(deliver.to)),
        owner=owner,
        reach=reach,
        title=title,
        **common,
    )
    if live:
        for raw, values in named:
            for value in linked(values):
                person = {"owner": owner, "run_as": run_as}.get(value, value)
                to_person = value if value.startswith("person:") else f"person:{person}"
                templated = bool(expressions_in(raw)) and value not in ("owner", "run_as")
                also.append(
                    address(to_person, templated=templated, owner=owner, reach=reach, **common)
                )
        for raw, values in tagged:
            kept = linked(values)
            if expressions_in(raw) and any(v not in reach.destinations for v in kept):
                target = target | {"refused": NOT_A_DESTINATION}
            mention += kept
    cuts += [
        _cut(run, "also", len(also), ALSO_CAP),
        _cut(run, "mentions", len(mention), MENTION_CAP),
    ]
    message = None if deliver.message is None else render(deliver.message, context, now=now)
    rendered_files = render(deliver.files, context, now=now)
    # Only files this run's steps hold: a forged `file_id` from an input names nothing.
    held = earlier_file_ids(context)
    files = cast("list[JsonValue]", list(file_refs(rendered_files, held)))
    asked_files = len(_flat(rendered_files)) if rendered_files else 0
    if asked_files > len(files):
        cut = _cut(run, "files", asked_files, MAX_FILES, kept=len(files))
        cuts.append(cut if kind == "post" else None)  # a Finish's engine step warned already
    text = _text(fallback if deliver.message is None else message)
    post_id, events = await queue_post(
        session,
        run=run,
        workflow=workflow,
        kind=kind,
        targets=[target, *also[:ALSO_CAP]],
        text=text,
        files=files,
        # Nothing to say and no files: nothing goes, so a files-only post with none is quiet.
        status="pending" if text or files else "skipped",
        note=None if text or files else NOTHING_TO_POST,
        speaker=run.run_as_account_id,
        mention=mention[:MENTION_CAP],
        step_id=step_id,
        extra=({"as_agent": deliver.as_agent} if isinstance(deliver, PostNode) else {})
        | ({"step": step_key} if step_key else {}),
    )
    warned = [Event(STEP_WARNING, None, {"warning": "post_cut", "message": c}) for c in cuts if c]
    if left_out := people.dropped_warning(dropped):
        warned.append(Event(STEP_WARNING, None, left_out))
    return post_id, [*events, *warned]


_CUT_WORDS: Final = {
    "title": "The thread title was cut to {cap} characters.",
    "also": "Only the first {cap} of the {asked} people named in also got a direct message.",
    "mentions": "Only the first {cap} of the {asked} mentions were kept.",
    "files": "A post carries at most {cap} of this run's files; {kept} of the {asked} named went.",
}


def _cut(run: RunRow, what: str, asked: int, cap: int, *, kept: int | None = None) -> str | None:
    """What a post's caps or the held-files filter left out, logged and, in words, for the run's
    ledger (a `step.warning`), so a short post is explained."""
    if asked <= cap and (kept is None or kept >= asked):
        return None
    log.warning("workflow_post.cut", run_id=str(run.id), what=what, asked=asked, cap=cap, kept=kept)
    return _CUT_WORDS[what].format(asked=asked, cap=cap, kept=kept)


def _home(spec: Spec, home_channel_id: str | None) -> str | None:
    return spec.home.channel if spec.home is not None else home_channel_id


def _text(value: JsonValue) -> str:
    if value is None:
        return ""
    return value if isinstance(value, str) else json.dumps(value, indent=2, ensure_ascii=False)


async def queue_finish(
    session: AsyncSession,
    *,
    run: RunRow,
    workflow: WorkflowRow,
    spec: Spec,
    steps: list[StepView],
    facts: RunFacts,
    node_id: str,
) -> list[Event]:
    """Queue the Finish `node_id`'s post; its message is the output unless it names one."""
    node = spec.nodes.get(node_id)
    if not isinstance(node, FinishNode) or node.deliver is None:
        return []
    output = next((s.output for s in reversed(steps) if s.node_id == node_id), None)
    try:
        _, events = await queue_deliver(
            session,
            run=run,
            workflow=workflow,
            spec=spec,
            deliver=node.deliver,
            context=expression_context(spec, steps, node_id, facts),
            now=facts.now,
            kind="finish",
            fallback=output,
        )
    except ExpressionError as err:
        # The engine rendered the same templates when the Finish ran, so this needs a changed
        # context; the run keeps its output and posts nothing, and says so.
        log.warning("workflow_finish.not_posted", run_id=str(run.id), error=str(err))
        return [Event("delivery.finish_not_posted", None, {"message": str(err)})]
    return events


async def queue_failure_notice(
    session: AsyncSession,
    *,
    run: RunRow,
    workflow: WorkflowRow,
    spec: Spec,
    end: RunEnd,
    dm_policies: Mapping[uuid.UUID, DirectMessagePolicy],
) -> Event | None:
    """Tell the owner when a live run fails, once per streak of failures: what failed, when,
    at which step and why, as each reader may know it. For the workflow lead intake is bound
    to, tell the people lead intake's policy names instead, by DM: the owner and home channel
    are lead intake's, not theirs to hear from."""
    owner = workflow.owner_account_id
    if run.mode != "live" or end.status not in ("failed", "timed_out") or owner is None:
        return None
    if await workflow_runs.previous_end(session, workflow_id=run.workflow_id, before=run.id) in (
        "failed",
        "timed_out",
    ):
        return None
    home = _home(spec, workflow.home_channel_id)
    told = await _lead_intake_card_accounts(session, workflow, dm_policies)
    targets = (
        [dm_target(account, home=home) for account in told]
        if told
        else [
            target_for("home", home=home, mode=run.mode, run_as=run.run_as_account_id, owner=owner)
            if home is not None
            else dm_target(owner, home=None)
        ]
    )
    # Lazy: the run's views reach this module through the asks.
    from daimon.core.workflows.notices import failure_text

    what = "ran out of time" if end.status == "timed_out" else "failed"
    queued: list[Event] = []
    for target in targets:
        _, events = await queue_post(
            session,
            run=run,
            workflow=workflow,
            kind="notice",
            targets=[target],
            # A channel has many readers, so it is told what anyone may know.
            text=await failure_text(session, run.id, spec, reader=_uuid(target.get("account_id"))),
            files=[],
            speaker=owner,
            extra={"title": f"{workflow.name} {what}"},
        )
        queued += events
    return queued[0]


def is_direct(row: DeliveryRow) -> bool:
    """Whether the post goes to a person's DM, or edits or replies to one there."""
    return row.target.get("kind") == "dm" or row.payload.get("direct") is True


@dataclass(frozen=True)
class WorkflowPost:
    """A workflow post cleared to go, with what the adapter needs to place and send it."""

    row: DeliveryRow
    policy: TenantAccessPolicy
    speaker: str
    channel_id: str
    thread_id: str | None
    #: None for a DM, which no channel rule covers.
    gate: DeliveryGate | None
    link: str | None
    #: A DM's recipient on the platform; `channel_id` is then the target's `via`, or "".
    dm_to: str | None = None
    #: A reminder or an ask's update goes to this earlier post (`reply`, `edit` targets); a
    #: reaction goes on this message (`react`).
    message_id: str | None = None
    #: Under the channel, the thread with this exact title (`titled_thread`).
    title: str | None = None
    #: Discord: the origin message to open the thread on, unless the channel is a thread.
    open_on: str | None = None

    @property
    def notice(self) -> bool:
        return self.row.kind == "notice"

    @property
    def heading(self) -> str:
        """A notice's title: which workflow, and what went wrong."""
        return str(self.row.payload.get("title") or NOTICE_TITLE)

    @property
    def home(self) -> bool:
        return self.row.target.get("home") is True

    @property
    def as_agent(self) -> str | None:
        """The agent a Post goes out as, where agent identity is on (`resolve_post_identity`)."""
        agent = self.row.payload.get("as_agent")
        return agent if isinstance(agent, str) and self.dm_to is None else None

    @property
    def reaction(self) -> bool:
        return self.row.target.get("kind") == "react"

    @property
    def placed(self) -> bool:
        """A reminder or update in a place an ask already passed the rules for."""
        return self.row.target.get("kind") in ("reply", "edit")


def reach_limits(settings: Settings) -> ReachPlan:
    """The operator's reach limits, which a workflow post stays inside without approval."""
    o = settings.outbound
    return ReachPlan(threads=o.max_threads, places=o.max_places, people=o.max_people)


async def run_link(
    links: WebAt | None, row: DeliveryRow, channel_id: str, thread_id: str | None
) -> str | None:
    """The run's web page, or None where the web app is off or `web_awareness` is Off at the
    channel and thread the post goes to."""
    number = row.payload.get("run_number")
    if links is None or row.run_id is None or number is None:
        return None
    web = await links(row.tenant_id, channel_id, thread_id)
    page = None if web is None else web.workflow(row.workflow_id)
    return None if page is None else f"{page}/runs/{number}"


async def clear_post(
    sessionmaker: async_sessionmaker[AsyncSession],
    row: DeliveryRow,
    *,
    platform: str,
    dm_policies: Mapping[uuid.UUID, DirectMessagePolicy],
    links: WebAt | None = None,
    membership_resolver: MembershipResolver | None = None,
) -> WorkflowPost | str:
    """The post with its policy if it may go at all, else the skip note.

    `dm_policies` is the deprecated env DM policy (`env_admits`): a DM it leaves out is skipped.

    Asked before the adapter resolves or sends anything, and again before each file.
    """
    target = row.target
    kind = target.get("kind")
    async with sessionmaker() as session:
        tenant = await get_tenant(session, row.tenant_id)
        if tenant is None or tenant.archived_at is not None:
            return "tenant_archived"
        if isinstance(refused := target.get("refused"), str):
            return refused
        if row.kind in ("ask", "reminder") and row.wait_id is not None:
            wait = await workflow_waits.get_wait(session, row.wait_id, tenant_id=row.tenant_id)
            if wait is None or wait.status != "waiting":
                return ASK_CLOSED
        dm_to: str | None = None
        if kind == "dm":
            recipient = _uuid(target.get("account_id"))
            if recipient is None:
                return "destination_unavailable"
            if not await dm_enabled(session, tenant_id=row.tenant_id):
                return DM_OFF
            dm_to = (
                await platform_external_ids(
                    session, tenant_id=row.tenant_id, platform=platform, account_ids=[recipient]
                )
            ).get(recipient)
            if dm_to is None:
                return "recipient_not_on_platform"
            if not env_admits(dm_policies, row.tenant_id, dm_to):
                return DM_OFF
            channel_id = str(target.get("via") or "")
        else:
            channel_id = target.get("channel_id")
            if not isinstance(channel_id, str) or not channel_id:
                return "destination_unavailable"
        try:
            policy = await load_access_policy(session, tenant_id=row.tenant_id)
        except AccessPolicyUnreadable:
            return "access_policy_unreadable"
        if dm_to is not None and await _made_sealed(session, row, policy):
            return "restricted_source"
        thread = target.get("thread_id")
        message = target.get("message_id")
        if kind == "edit":
            # Daimon edits its own ask; no one speaks.
            return WorkflowPost(
                row=row,
                policy=policy,
                speaker="",
                channel_id=channel_id,
                thread_id=thread if isinstance(thread, str) else None,
                gate=None,
                link=None,
                message_id=message if isinstance(message, str) else None,
            )
        account_id = _uuid(row.payload.get("speaker"))
        speaker = (
            None
            if account_id is None
            else (
                await platform_external_ids(
                    session, tenant_id=row.tenant_id, platform=platform, account_ids=[account_id]
                )
            ).get(account_id)
        )
        if account_id is None or speaker is None:
            return "speaker_not_on_platform"
        account = await get_account(session, account_id)
    if refusal := await speaker_refusal(
        sessionmaker,
        membership_resolver,
        policy,
        tenant_id=row.tenant_id,
        platform=platform,
        speaker=speaker,
        is_admin=account is not None and account.role is Role.ADMIN,
    ):
        return refusal
    gate: DeliveryGate | None = None
    if dm_to is None and kind != "reply":
        try:
            gate = await workflow_delivery_gate(
                sessionmaker,
                tenant_id=row.tenant_id,
                platform=platform,
                channel_id=channel_id,
                agent=str(row.payload.get("workflow") or "workflow"),
            )
        except Exception:  # named boundary: an unreadable audience mode refuses the post
            return "audience_unreadable"
    thread_id = thread if isinstance(thread, str) else None
    title, open_on = target.get("title"), target.get("open_on")
    return WorkflowPost(
        row=row,
        policy=policy,
        speaker=speaker,
        channel_id=channel_id,
        thread_id=thread_id,
        gate=gate,
        link=await run_link(links, row, channel_id, thread_id),
        dm_to=dm_to,
        message_id=message if isinstance(message, str) else None,
        title=title if isinstance(title, str) and kind == "channel" else None,
        open_on=open_on if isinstance(open_on, str) and kind == "channel" else None,
    )


#: The words a `to` names instead of a channel.
_NAMED_PLACES: Final = frozenset({"home", "owner", "run_as", "origin"})

#: The surface's check that a place takes posts: raises `UserFacingError` for one that is gone
#: or closed. The kind is None where the id alone can't tell (a Discord thread is a channel).
DestinationCheck = Callable[[Literal["channel", "thread"] | None, str], Awaitable[object]]


@dataclass(frozen=True)
class DestinationProblems:
    """Plain lines, one a place: what stops a post (`errors`), what only a run can tell, and
    the places the surface could not be asked about just now (`unchecked`)."""

    errors: list[str]
    warnings: list[str]
    unchecked: list[str] = field(default_factory=list[str])


#: Ends a warning about what each run finds out again.
EACH_RUN: Final = "Each run checks this again."
#: One bound for asking the surface about every place at once.
PROBE_BUDGET_S: Final = 10.0
#: A channel or thread id each platform can have: Slack's thread `<channel>:<ts>`, Teams's
#: `<channel>;messageid=<id>`, a Discord thread a channel id.
CHANNEL_ID: Final[dict[str, re.Pattern[str]]] = {
    "discord": re.compile(r"\d+"),
    "slack": re.compile(r"[CGD][A-Z0-9]+(:\d+\.\d+)?"),
    "teams": re.compile(r"[^\s<>{}]+"),
}
_UNCHECKED: Final = object()


def _can_be_id(platform: str, place: str) -> bool:
    pattern = CHANNEL_ID.get(platform)
    return pattern is None or pattern.fullmatch(place) is not None


def _literal_places(spec: Spec) -> tuple[list[str], bool]:
    """The channel and thread ids a spec names outright, and whether it posts direct messages."""
    places: list[str] = [spec.home.channel] if spec.home else []
    places += [d for d in spec.destinations or [] if not d.startswith("person:")]
    dms = False
    for node in spec.nodes.values():
        inner = getattr(node, "do", node)  # a for_each posts what its body does
        deliver = inner.deliver if isinstance(inner, FinishNode) else inner
        if not isinstance(deliver, Deliver):
            continue
        for place in [deliver.to, *(deliver.also or [])]:
            if expressions_in(place):
                continue
            if place in _NAMED_PLACES - {"home", "origin"} or place.startswith("person:"):
                dms = True
            elif place not in _NAMED_PLACES:
                places.append(place)
    return list(dict.fromkeys(places)), dms


def _mention_channels(spec: Spec) -> list[str]:
    """The channels a mention or message trigger listens in, which Daimon must be able to
    read."""
    triggers = [t for t in spec.triggers or [] if isinstance(t, MentionTrigger | MessageTrigger)]
    found = [c for t in triggers for c in t.channels or []]
    return list(dict.fromkeys(found))


async def destination_problems(
    sm: async_sessionmaker[AsyncSession],
    spec: Spec,
    *,
    tenant_id: uuid.UUID,
    publisher_id: uuid.UUID,
    resolve: DestinationCheck | None = None,
) -> DestinationProblems:
    """What would stop the spec's literal places taking a post, in plain words.

    The checks every post makes before it goes (`clear_post`), run as the publisher the
    posts speak for; direct messages switched off; and, where the surface has one, its
    `DestinationResolver` (it raises for a channel that is gone or closed to the bot). A
    channel Daimon has not seen yet (a new one) is a warning, an error only when the resolver
    says so; one the resolver could not be asked about just now is `unchecked`. Mention
    channels are asked about too, as warnings: who may post there is each author's. Places a
    run chooses by template are not checked."""
    found = DestinationProblems([], [], [])
    places, dms = _literal_places(spec)
    probe: list[tuple[str, bool]] = []
    home = spec.home.channel if spec.home else None
    async with sm() as session:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None:
            return found
        if dms and not await dm_enabled(session, tenant_id=tenant_id):
            found.errors.append(f"Direct messages are off here: {note_words(DM_OFF)}")
        # An id the platform can't have is a `bad_channel` error already: nothing to ask about.
        places = [p for p in places if _can_be_id(tenant.platform, p)]
        for place in places:
            target = target_for(place, home=home, mode="live", run_as=None, owner=None)
            row = DeliveryRow(
                id=uuid.uuid4(), tenant_id=tenant_id, workflow_id=uuid.uuid4(), run_id=None,
                wait_id=None, step_id=None, kind="post", target=target,
                payload={"speaker": str(publisher_id), "workflow": spec.name},
                status="pending", lease_owner=None, lease_expires_at=None, note=None,
                created_at=datetime.now(UTC), sent_at=None,
            )  # fmt: skip
            cleared = await clear_post(sm, row, platform=tenant.platform, dm_policies={})
            # Discord reads the publisher's live membership, which only the surface can ask.
            if isinstance(cleared, str) and not (
                cleared in ("invoker_not_allowed", CREATOR_ACCESS_UNAVAILABLE)
                and tenant.platform == "discord"
            ):
                found.errors.append(f"{place}: {note_words(cleared)}")
                continue
            probe.append((place, False))
        probe += [
            (c, True)
            for c in _mention_channels(spec)
            if c not in places and _can_be_id(tenant.platform, c)
        ]
        unseen: list[str] = []
        for place, _ in probe:
            # A Slack or Teams thread is listed under its channel.
            channel = target_for(place, home=home, mode="live", run_as=None, owner=None)
            if not await platform_names.get_channel_row(
                session,
                tenant_id=tenant_id,
                platform=tenant.platform,
                channel_id=str(channel["channel_id"]),
            ):
                unseen.append(place)
    if resolve is None:
        found.warnings.extend(
            f"{p}: Daimon has not seen this channel yet, so it can't check it; check the id"
            for p in unseen
        )
        return found
    # Asked once the session is closed: a slow platform holds no connection.
    answers = await _ask(resolve, tenant.platform, [place for place, _ in probe])
    for (place, mention), answer in zip(probe, answers, strict=True):
        if answer is _UNCHECKED:
            found.unchecked.append(place)
        elif isinstance(answer, str):
            # The routine resolvers' words, said of the workflow.
            words = answer.replace("a routine", "the workflow").replace(" Nothing was saved.", "")
            if mention:
                found.warnings.append(f"Messages in {place} may not reach Daimon: {words}")
            else:
                found.errors.append(f"{place}: {words}")
    return found


async def _ask(resolve: DestinationCheck, platform: str, places: Sequence[str]) -> list[object]:
    """The surface's answer for each place, all asked at once within `PROBE_BUDGET_S`: None
    when it takes posts, its words when it refuses, `_UNCHECKED` when it could not say."""

    async def one(place: str) -> object:
        try:
            await resolve(_kind_of(platform, place), place)
        except PlacementUnchecked as err:
            reason = type(err).__name__
        except UserFacingError as err:
            return str(err)
        except Exception as err:
            reason = type(err).__name__
        else:
            return None
        log.warning(
            "workflow_destination.unchecked",
            reason="destination_unchecked",
            rule="destination_resolver",
            error_type=reason,
            place=place,
        )
        return _UNCHECKED

    tasks = [asyncio.ensure_future(one(place)) for place in places]
    if not tasks:
        return []
    _, pending = await asyncio.wait(tasks, timeout=PROBE_BUDGET_S)
    for task in pending:
        task.cancel()
    if pending:
        log.warning(
            "workflow_destination.unchecked",
            reason="destination_unchecked",
            rule="probe_budget",
            places=len(pending),
            budget_s=PROBE_BUDGET_S,
        )
    return [_UNCHECKED if t in pending else t.result() for t in tasks]


def _kind_of(platform: str, place: str) -> Literal["channel", "thread"] | None:
    if platform == "discord":
        return None
    thread = _SLACK_THREAD.fullmatch(place) or _TEAMS_THREAD in place
    return "thread" if thread else "channel"


async def _lead_intake_card_accounts(
    session: AsyncSession,
    workflow: WorkflowRow,
    dm_policies: Mapping[uuid.UUID, DirectMessagePolicy],
) -> list[uuid.UUID]:
    """Who a failure card of lead intake's bound workflow goes to by DM: the people its
    policy names whom a DM reaches, by the checks `clear_post` makes when it posts (DMs on,
    the env DM policy, the workflow not made where content stays). Empty when none is
    reached, so the card goes to the home channel or the owner as before."""
    tenant = await get_tenant(session, workflow.tenant_id)
    platform = tenant.platform if tenant else ""
    try:
        told = await notice_accounts(session, workflow.tenant_id, workflow.id, platform=platform)
    except ValidationError:
        log.warning("workflow.failure_notice.policy_unreadable", workflow_id=str(workflow.id))
        return []
    if not told or not await dm_enabled(session, tenant_id=workflow.tenant_id):
        return []
    try:
        policy = await load_access_policy(session, tenant_id=workflow.tenant_id)
    except AccessPolicyUnreadable:
        return []
    if _sealed_where_made(workflow, policy):
        return []
    dm_to = await platform_external_ids(
        session, tenant_id=workflow.tenant_id, platform=platform, account_ids=told
    )
    return [
        account
        for account in told
        if (to := dm_to.get(account)) is not None
        and env_admits(dm_policies, workflow.tenant_id, to)
    ]


async def _made_sealed(session: AsyncSession, row: DeliveryRow, policy: TenantAccessPolicy) -> bool:
    """Whether the workflow was made where content stays, so posts nothing by DM: the
    routine rule (`keeps_routine_inside`) on its `made_in`."""
    workflow = await workflows_store.get_workflow(
        session, tenant_id=row.tenant_id, workflow_id=row.workflow_id
    )
    return workflow is None or _sealed_where_made(workflow, policy)


def _sealed_where_made(workflow: WorkflowRow, policy: TenantAccessPolicy) -> bool:
    if workflow.made_in is None:
        return False
    made = workflow.made_in
    facts = Facts(
        id=workflow.id, tenant_id=workflow.tenant_id, created_by_user_id=None, agent_id="",
        agent_name="", cron_expr="", timezone="UTC", trigger_message="",
        destination_kind="dm", source_provenance_known=made["known"],
        source_channel_id=made["channel_id"], source_thread_id=made["thread_id"],
    )  # fmt: skip
    return keeps_routine_inside(policy, facts)


def _uuid(raw: object) -> uuid.UUID | None:
    try:
        return uuid.UUID(raw) if isinstance(raw, str) else None
    except ValueError:
        return None


async def speaker_refusal(
    sessionmaker: async_sessionmaker[AsyncSession],
    membership_resolver: MembershipResolver | None,
    policy: TenantAccessPolicy,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    speaker: str,
    is_admin: bool,
) -> str | None:
    """Why `speaker` (a platform user id) may not post for a workflow here, or None. On
    Discord, as for a routine's creator: their fresh membership, verified, and the right to
    act for a creator on the workflow surface; elsewhere the creator rule."""
    if platform == "discord":
        subject = await resolve_subject(
            sessionmaker,
            membership_resolver,
            tenant_id=tenant_id,
            user_id=speaker,
            require_fresh=True,
        )
        if subject.verified_membership is None:
            return CREATOR_ACCESS_UNAVAILABLE
        if not subject.verified_membership or not authorize(
            policy, subject=subject, action=Action.ACT_FOR_CREATOR, surface=Surface.WORKFLOW
        ):
            return "invoker_not_allowed"
        return None
    return creator_refusal_for(policy, creator_platform_user_id=speaker, creator_is_admin=is_admin)


async def place_refusal(
    gate: DeliveryGate,
    policy: TenantAccessPolicy,
    *,
    place_id: str,
    parent_channel_id: str | None = None,
    category_id: str | None = None,
    posts: bool = True,
) -> str | None:
    """Why a workflow may not post in this place, or None: the place's audience under its
    gate, and the tenant's posting rule on the workflow surface. A reaction (`posts=False`)
    writes nothing, so only the audience holds it."""
    try:
        audience = await gate.audience(place_id, parent_channel_id)
    except Exception:  # named boundary: an unreadable audience refuses the post
        return "audience_unreadable"
    decision = authorize(
        policy,
        subject=Subject(),
        action=Action.POST,
        surface=Surface.WORKFLOW,
        place=Place(
            channel_id=place_id, parent_channel_id=parent_channel_id, category_id=category_id
        ),
        hold=gate.post_hold,
        audience=audience,
    )
    if decision.reason == "audience_contained":
        return "audience_contained"
    if posts and not decision:
        return "protected_channel"
    return None


async def post_refusal(
    post: WorkflowPost,
    *,
    place_id: str,
    parent_channel_id: str | None = None,
    category_id: str | None = None,
    limits: ReachPlan,
    mentioned: tuple[str, ...] = (),
) -> str | None:
    """Why the placed post must not go, or None. `place_id` is the channel or thread posted
    into; a Slack or Teams thread is placed at its channel. A DM or edit has no gate."""
    within = post.row.target.get("within")
    if isinstance(within, list) and not {place_id, parent_channel_id} & set(
        cast("list[str]", within)
    ):
        return NOT_A_DESTINATION
    if post.gate is None:
        return None
    if refusal := await place_refusal(
        post.gate,
        post.policy,
        place_id=place_id,
        parent_channel_id=parent_channel_id,
        category_id=category_id,
    ):
        return refusal
    # An ask tags only the people its wait asks, whom the published spec names (`asks.queue`).
    tagged = frozenset[str]() if post.row.kind == "ask" else frozenset(mentioned)
    call = ReachTally(places=frozenset() if post.home else frozenset({place_id}), people=tagged)
    verdict = check_reach(
        plan=ReachPlan(), so_far=ReachTally(), call=call, limits=limits, approved=None
    )
    return None if verdict == "ok" else "reach"


async def _mention_tags(
    sm: async_sessionmaker[AsyncSession], row: DeliveryRow, platform: Platform
) -> str:
    """The post's `mention` list as the platform's tags. A role is named, never pinged: every
    post turns role and group pings off (`render_post`), and Teams posts tag no one."""
    raw = cast("list[object]", row.payload.get("mention") or [])
    values = [str(v) for v in raw]
    people = [a for v in values if (a := _uuid(v.removeprefix("person:"))) is not None]
    async with sm() as session:
        ids = await platform_external_ids(
            session, tenant_id=row.tenant_id, platform=platform, account_ids=people
        )
        names = (
            await web_people.get_people_for_accounts(
                session, tenant_id=row.tenant_id, account_ids=set(people)
            )
            if platform == "teams"
            else {}
        )
    tags: list[str] = []
    for value in values:
        account = _uuid(value.removeprefix("person:"))
        if platform == "teams":
            if account is not None and account in names:
                tags.append(f"@{names[account].display_name}")
        elif account is not None and (user := ids.get(account)) is not None:
            tags.append(f"<@{user}>")
        elif value.startswith("role:"):
            role = value.removeprefix("role:")
            tags.append(f"<@&{role}>" if platform == "discord" else f"<!subteam^{role}>")
    return " ".join(tags)


@dataclass(frozen=True)
class PostFiles:
    """A post's files: those its message carries, those posted after it, and a line in its
    words for each that cannot go."""

    attach: tuple[RoutineFile, ...] = ()
    later: tuple[RoutineFile, ...] = ()
    lines: tuple[str, ...] = ()
    #: For the run's owner, one per file cut for size: what the ledger's warning says.
    cut: tuple[str, ...] = ()


def prepare_files(post: WorkflowPost, *, per_file: int, per_message: int) -> PostFiles:
    """The post's files by the platform's limits: on the message while they fit `per_message`
    together, else after it while each fits `per_file`. A file over `per_file` is not sent;
    its line says so and where the file is. A limit of 0 means the platform takes none that
    way, whatever the file's size."""
    attach: list[RoutineFile] = []
    later: list[RoutineFile] = []
    lines: list[str] = []
    cut: list[str] = []
    room = per_message
    for ref in job_payload(post.row).files:
        if not per_file or ref.size_bytes > per_file:
            name = file_label(ref.filename, ref.size_bytes)
            lines.append(f"{name} can't be attached here. {_elsewhere(post)}")
            cut.append(_too_large(name))
        elif per_message and ref.size_bytes <= room:
            attach.append(ref)
            room -= ref.size_bytes
        else:
            later.append(ref)
    # Over Daimon's own ceiling: `job_payload` drops the ref, so the post is silent about it.
    raw_files: list[object] = post.row.payload.get("files") or []
    for raw in raw_files:
        if not isinstance(raw, dict):
            continue
        size = cast("dict[str, Any]", raw).get("size_bytes")
        if isinstance(size, int) and size > MAX_BYTES_CEILING:
            name = str(cast("dict[str, Any]", raw).get("filename") or "file")
            cut.append(_too_large(file_label(name, size)))
    return PostFiles(tuple(attach), tuple(later), tuple(lines), tuple(cut))


def _too_large(label: str) -> str:
    return f"{label} was too large to attach, so the post went without it."


def with_cut(outcome: DeliveryOutcome, files: PostFiles) -> DeliveryOutcome:
    """`outcome` carrying a warning for each file cut for size, once the post went; `_settle`
    writes them to the run's ledger."""
    if outcome.status != "delivered" or not files.cut:
        return outcome
    return replace(outcome, warnings=files.cut)


def _elsewhere(post: WorkflowPost) -> str:
    """Where a person finds a file the post could not carry."""
    return "It is on the run's page." if post.link else "Ask the workflow's owner for it."


def unsent_line(post: WorkflowPost, ref: RoutineFile | DeliverableFile) -> str:
    """The line for a file that could not be sent: its bytes unreadable, or the upload refused."""
    return f"`{sanitize_title(ref.filename)}` could not be sent. {_elsewhere(post)}"


async def files_after_post(send: Callable[[], Awaitable[None]]) -> str | None:
    """Send a post's later files once its message is out. The note `FILES_FAILED` when that
    raised anything: the message stands, so the post is still delivered (and keeps where it
    landed), never settled as not sent."""
    try:
        await send()
    except Exception as err:  # Named boundary: the message is out; no file error can undo it.
        log.warning("workflow_post.files_failed", error_type=type(err).__name__)
        return FILES_FAILED
    return None


async def load_files(
    post: WorkflowPost,
    refs: Sequence[RoutineFile],
    *,
    client: AsyncAnthropic | None,
    sessions: async_sessionmaker[AsyncSession],
) -> tuple[list[DeliverableFile], list[str]]:
    """The bytes of the files that go on the message, and the line for each that cannot be
    read (gone, unreadable here, or no longer its size). Such a file never blocks the post."""
    loaded: list[DeliverableFile] = []
    lines: list[str] = []
    for ref in refs:
        try:
            loaded.append(await deliverable(client, ref, sessions, post.row.tenant_id))
        except UNREADABLE:
            lines.append(unsent_line(post, ref))
    return loaded, lines


async def post_text(
    sm: async_sessionmaker[AsyncSession],
    row: DeliveryRow,
    platform: Platform,
    *,
    link: str | None = None,
    lines: Sequence[str] = (),
    server: str | None = None,
) -> RenderedPost:
    """The post's words with its mentions first, then `lines` (`PostFiles.lines`), every
    mention rule, the run `link` and the line naming the workflow. A Discord DM also names its
    `server`, under a question's title and in a notice's facts: one bot's DMs serve them all.
    A notice names its workflow in its title, and the adapter makes its link a button."""
    server = server if platform == "discord" and is_direct(row) else None
    name = str(row.payload.get("workflow") or "")
    words = display_reply_links(str(row.payload.get("text") or ""))
    if row.kind == "notice":
        words = "\n".join(p for p in (fact_lines(("Server", server)), words) if p)
    words = "\n\n".join(p for p in (words, *lines) if p)
    if tags := await _mention_tags(sm, row, platform):
        # An ask's words open with its `## title`, which must start a line.
        gap = "\n" if row.kind == "ask" else " "
        words = f"{tags}{gap}{words}"
    text = await untag_opted_out(sm, tenant_id=row.tenant_id, platform=platform, text=words)
    if row.kind == "notice":
        return render_post(text, platform)
    if link is not None:
        text = f"{text}\n\n{link}"
    if server is None:
        return render_post(
            text, platform, attribution=attribution_line(platform, workflow_name=name)
        )
    source = source_line(name, server)
    title, _, rest = text.partition("\n")
    if row.kind in ("ask", "ask_update") and title.startswith("## "):
        return render_post(f"{title}\n{source}\n{rest}", platform)
    return render_post(text, platform, attribution=source)


#: Opens a thread with this title under the post's channel; returns the platform's thread id.
ThreadMaker = Callable[[str], Awaitable[str]]
#: Finds an existing thread with exactly this title on the platform (Discord), or None.
ThreadFinder = Callable[[str], Awaitable[str | None]]
#: Whether a recorded thread still exists on the platform; False once it was deleted.
ThreadAlive = Callable[[str], Awaitable[bool]]


async def titled_thread(
    sm: async_sessionmaker[AsyncSession],
    post: WorkflowPost,
    *,
    platform: str,
    create: ThreadMaker,
    find: ThreadFinder | None = None,
    alive: ThreadAlive | None = None,
) -> str:
    """The thread titled `post.title` under the post's channel: the one this workflow's posts
    used before (unless `alive` says it was deleted, then its record is dropped), else one the
    platform finds by that name, else a new one. When two posts race, the first recorded
    thread is the one both use."""
    assert post.title is not None, "only a titled post finds its thread"
    row = post.row
    async with sm() as session:
        known = await workflow_threads.find_thread(
            session,
            workflow_id=row.workflow_id,
            platform=platform,
            channel_id=post.channel_id,
            title=post.title,
        )
    if known is not None and (alive is None or await alive(known)):
        return known
    if known is not None:
        log.info("workflow_thread.forgotten", workflow_id=str(row.workflow_id), platform=platform)
        async with sm.begin() as session:
            await workflow_threads.forget_thread(
                session,
                workflow_id=row.workflow_id,
                platform=platform,
                channel_id=post.channel_id,
                title=post.title,
            )
    made = (None if find is None else await find(post.title)) or await create(post.title)
    async with sm.begin() as session:
        return await workflow_threads.record_thread(
            session,
            tenant_id=row.tenant_id,
            workflow_id=row.workflow_id,
            platform=platform,
            channel_id=post.channel_id,
            title=post.title,
            thread_id=made,
        )
