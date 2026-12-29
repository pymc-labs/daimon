"""Where a routine's result goes: optional destination, fallback post.

A routine may name a destination — a channel, or a thread — on its row. Three
things follow from it, and nothing changes for a routine without one:

1. The fire's first message opens with host-supplied `<turn_controls>`
   (`render_routine_controls`): the routine's schedule and where its result
   goes, so the agent writes for someone reading later without context.
2. After a successful fire the scheduler checks the turn for a post the agent
   made to that destination itself, or to a thread under a channel destination
   (`agent_delivered_itself`). If it did, nothing more is posted; if not, the
   row's outbox goes `pending` and the result tail is posted for it. The first
   failed fire in a row queues a short failure notice the same way
   (`record_failure`).
3. The post happens in the chat adapter for the tenant's platform — the
   scheduler has no platform client. Each adapter runs
   `run_delivery_poller` with its own `RoutinePoster`, which posts each row
   as a `DeliveryJob` (`daimon.core.fire.delivery`); an adapter that runs
   none leaves rows `pending`, which is the safe default for a platform that
   cannot post yet. Before posting, `delivery_refusal` applies the tenant's
   access policy: a write-protected destination, or a creator no longer
   allowed to invoke the agent, settles the row `skipped` instead.

Delivery is at most once: claim (with a lease) → post → settle; a claim whose
lease ran out is settled `skipped/interrupted`, never replayed by another poll.
Platform SDKs may retry a single send after a server error or connection reset.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Final, Literal, cast

import structlog
from anthropic import AsyncAnthropic
from daimon.core.access_policy import TenantAccessPolicy, agent_invoker_roles
from daimon.core.agent_identity import (
    AgentIdentity,
    agent_display_name,
    identity_enabled_for,
    is_builtin_agent,
    resolve_agent_identity,
)
from daimon.core.authz import (
    Action,
    AgentRef,
    Place,
    Subject,
    Surface,
    authorize,
    build_subject,
    holds_agent_roles,
)
from daimon.core.channel_audience import requester_standing
from daimon.core.config import Settings
from daimon.core.cron_words import routine_phrase
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.delivery import (
    DELIVERY_LEASE,
    DELIVERY_POLL_INTERVAL_S,
    DeliveryOutcome,
    JobPoster,
    RoutinePoster,
    WorkflowPoster,
    poll_once,
    run_poller,
)
from daimon.core.features.snapshot import place_feature_or_none, resolve_features
from daimon.core.features.tool_gate import CONNECTION_KEYS, connections_told
from daimon.core.fire.subject import RoutineFacts
from daimon.core.membership import MembershipResolver
from daimon.core.membership_subject import resolve_subject
from daimon.core.notice_facts import thing_in
from daimon.core.outbound.mentions import attribution_line, render_post
from daimon.core.outbound.opt_out import opt_out_names
from daimon.core.permissions import any_writers_none, limiting_ids_at
from daimon.core.platform_words import turn_words
from daimon.core.routine_files import decode_payload, payload_for
from daimon.core.routine_owner_notice import REPORT_PROBLEM_TOOL, ROUTINE_PROBLEMS, RoutineProblem
from daimon.core.self_knowledge import connections_hint, controls_hint
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.accounts import get_account
from daimon.core.stores.agent_posts import parents_of
from daimon.core.stores.direct_messages import dm_enabled
from daimon.core.stores.domain import CHAT_PLATFORMS, Role, RoutineRow
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.routines import (
    FAILURE_NOTICE,
    queue_failure_notice,
    record_result,
    routine_platform,
)
from daimon.core.stores.routines import (
    OWNER_LACKS_ROLE_ERROR as OWNER_LACKS_ROLE_ERROR,
)
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn.notices import RefusalNouns, model_blocked_copy, render_termination_notice
from daimon.core.turn.reply_links import display_reply_links
from daimon.core.turn.state import ToolUseBlock, TurnState, daimon_tool_arguments
from daimon.core.turn.termination import TerminationReason
from daimon.core.turn_hold import RequesterOrg
from daimon.core.turn_origin import ROUTINE_WEB_SENTENCE, words_sentence
from daimon.core.web_links import TenantLinks, links_at, panel_links
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = [
    "ROUTINE_CREATOR_ACCESS_UNAVAILABLE",
    "DELIVERY_LEASE",
    "DELIVERY_POLL_INTERVAL_S",
    "DeliveryOutcome",
    "DeliveryTarget",
    "RoutinePoster",
    "agent_delivered_itself",
    "agent_posted_to",
    "destination_shape_error",
    "failure_notice_text",
    "record_failure",
    "record_routine_failure",
    "render_fallback_dm",
    "routine_label",
    "DirectPost",
    "clear_creator",
    "discord_creator_may_post",
    "slack_creator_may_post",
    "teams_thread_id",
    "tenant_dm_still_open",
    "creator_refusal_for",
    "placement_unknown_is_unsafe",
    "delivery_refusal",
    "delivery_target",
    "poll_deliveries_once",
    "render_fallback_post",
    "render_routine_controls",
    "routine_agent_name",
    "routine_connects",
    "routine_knows",
    "run_delivery_poller",
]

if TYPE_CHECKING:
    from daimon.core.fire.delivery import DeliveryFacts
    from daimon.core.owner_notices import OwnerDm

log = structlog.get_logger(__name__)

ROUTINE_CREATOR_ACCESS_UNAVAILABLE: Final = "creator_membership_unverified"

#: daimon's own posting tools: a call to one that lands in the destination is
#: the agent delivering the result itself.
_POST_TOOL: Final[str] = "send_message"
_THREAD_TOOL: Final[str] = "create_thread"
_DM_TOOL: Final[str] = "send_direct_message"
#: The reshaped posting tool. It takes a place by name, so where it landed comes from
#: its answer (`place`, as `send_message` takes it; `parent` for a new thread).
_NEW_POST_TOOL: Final[str] = "post"

_SLACK_CHANNEL: Final[re.Pattern[str]] = re.compile(r"[CG][A-Z0-9]{2,}")
_SLACK_THREAD: Final[re.Pattern[str]] = re.compile(r"[CG][A-Z0-9]{2,}:[0-9]+\.[0-9]+")
_TEAMS_CHANNEL: Final[str] = r"19:[\w-]+@thread\.(?:tacv2|skype)"
_TEAMS_THREAD: Final[re.Pattern[str]] = re.compile(rf"({_TEAMS_CHANNEL});messageid=([0-9]+)")

_TEAMS_DESTINATION: Final[re.Pattern[str]] = re.compile(
    rf"({_TEAMS_CHANNEL})(?:;messageid=[0-9]+)?"
)

#: A Slack thread destination is `<channel id>:<thread ts>`.
_THREAD_SEPARATOR: Final[str] = ":"

SkipReason = Literal[
    "protected_channel",
    "creator_cannot_post",
    "creator_membership_unverified",
    "invoker_not_allowed",
    "access_policy_unreadable",
    "destination_unavailable",
    "post_failed",
    "no_result",
    "own_agents_only",
    "routine_dms_disabled",
    "restricted_source",
    "agent_not_allowed",
    "owner_outside_team",
]


@dataclass(frozen=True)
class DeliveryTarget:
    """A destination resolved to what a poster needs.

    `channel_id` is where the message is posted: the channel, or on Discord
    the thread itself (a thread is a channel there). `thread_ts` is set only
    for a thread on Slack (its ts) or Teams (its root message id), whose
    channel is `channel_id`.
    """

    channel_id: str
    thread_ts: str | None = None


def delivery_target(row: RoutineFacts, *, platform: str) -> DeliveryTarget | None:
    """The row's destination for `platform`, or `None` when it has none or it
    is malformed (a Slack thread without `channel:ts`)."""
    if row.destination_kind in (None, "dm") or row.destination_id is None:
        return None
    if platform == "teams" and row.destination_kind == "thread":
        thread = _TEAMS_THREAD.fullmatch(row.destination_id)
        return DeliveryTarget(*thread.groups()) if thread else None
    if platform == "slack" and row.destination_kind == "thread":
        channel_id, sep, thread_ts = row.destination_id.partition(_THREAD_SEPARATOR)
        if not sep or not channel_id or not thread_ts:
            return None
        return DeliveryTarget(channel_id=channel_id, thread_ts=thread_ts)
    return DeliveryTarget(channel_id=row.destination_id)


def teams_channel_of(destination_id: str) -> str | None:
    """The Teams channel a destination id names (the channel, or a thread in it);
    None for any other platform's id. Teams ids contain ":", so never split one there."""
    match = _TEAMS_DESTINATION.fullmatch(destination_id)
    return match.group(1) if match else None


def teams_thread_id(target: DeliveryTarget) -> str:
    """The conversation a Teams target is posted to: the channel, or the thread in it."""
    if target.thread_ts is None:
        return target.channel_id
    return f"{target.channel_id};messageid={target.thread_ts}"


DirectPost = Literal["allowed", "protected", "unverified"]


async def routine_links(
    sessions: async_sessionmaker[AsyncSession], settings: Settings, row: RoutineFacts, platform: str
) -> TenantLinks | None:
    """A routine fire's web links, with a member's access, where `web_awareness` is On where
    it fires (`routine_feature_place`)."""
    from daimon.core.rule_views import routine_feature_place  # imports this module

    place = routine_feature_place(row, platform=platform)
    return await links_at(
        sessions, settings, place, panel_links(settings.web, row.tenant_id, admin=False)
    )


async def routine_knows(
    sessions: async_sessionmaker[AsyncSession], settings: Settings, row: RoutineFacts, platform: str
) -> bool:
    """Whether `self_knowledge` is On where a routine fires (`routine_feature_place`)."""
    from daimon.core.rule_views import routine_feature_place  # imports this module

    place = routine_feature_place(row, platform=platform)
    found = await place_feature_or_none(sessions, settings, place, "self_knowledge")
    return found is not None and found.on


async def routine_connects(
    sessions: async_sessionmaker[AsyncSession], settings: Settings, row: RoutineFacts, platform: str
) -> Literal["on", "off"] | None:
    """What a routine's agent is told of connections; a failed read says nothing of them."""
    from daimon.core.rule_views import routine_feature_place  # imports this module

    place = routine_feature_place(row, platform=platform)
    try:
        found = await resolve_features(sessions, settings, place, keys=CONNECTION_KEYS)
    except Exception:  # named boundary: the fire goes on without the hint
        log.warning("routine.connections_read_failed", exc_info=True)
        return None
    return connections_told(found.features)


#: How a run with nothing to deliver ends, on every destination kind and platform.
#: A model keeps to a marker far more reliably than to writing nothing at all.
NO_POST_MARKER: Final[str] = "NO_POST"
_NO_POST_LINE: Final = re.compile(rf"^[\W_]*{NO_POST_MARKER}[*`_]*\s*(?::(?P<reason>.*)|$)")
QUIET_RUN_SENTENCE = (
    " daimon may deliver any final text you write, even a note that nothing was posted. "
    "Whatever your instructions ask you to report, answer or summarize is your final reply, "
    "even when it is short or the task only reads: write it out. Only when they say to stay "
    "silent or post nothing for what you found, or you have already posted everything they "
    f"ask for, your whole final reply must be one line: {NO_POST_MARKER}: and a short reason. "
    "daimon keeps that line in the run's record and posts no reply; only files you made still "
    "go out. Do this even if other guidance asks for a closing line. If unsure, write the reply."
)


@dataclass(frozen=True)
class RunText:
    """A run's final reply, split into what may be posted and what its record keeps."""

    post: str
    record: str


def split_run_text(text: str) -> RunText:
    """`text` as it may be posted: none of it when its first or last line is a `NO_POST`.

    The record keeps the reason without the marker, which only the agent is told about.
    """
    lines = [line for line in text.splitlines() if line.strip()]
    for line in (lines[:1] + lines[-1:]) if lines else ():
        if match := _NO_POST_LINE.match(line):
            return RunText(
                post="", record=(match["reason"] or "").strip(" *`_") or "Nothing to post."
            )
    return RunText(post=text, record=text)


def render_routine_controls(
    row: RoutineFacts,
    *,
    platform: str,
    direct_post: DirectPost = "allowed",
    web: TenantLinks | None = None,
    knows: bool = False,
    connects: Literal["on", "off"] | None = None,
    held: bool = False,
    daimon_tools: bool = True,
) -> str:
    """Host-supplied facts that open a routine fire with a destination.

    Same shape as the chat path's `<turn_controls>` (JSON inside the element)
    so models read it as host configuration, not chat text. Only rendered for
    a routine with a destination: a routine without one sends its trigger
    message exactly as before. `words` names the destination platform's own
    nouns and commands, as in a chat turn; a destination is always a channel
    or a thread, so the place is a channel. `web` (`routine_links`) adds the routine's own
    workspace on the web, as a chat turn's controls do; a `held` fire, into a channel shared
    with another organisation, gets none. `knows` (`routine_knows`) adds the Knows Daimon hint,
    left out of a held fire and of an agent without Daimon's tools (`daimon_tools`) as well
    (`controls_hint`). `connects` (`routine_connects`) adds the one about connections in every
    fire.
    """
    target = delivery_target(row, platform=platform)
    controls: dict[str, object] = {
        "routine": {
            "id": str(row.id),
            "agent": row.agent_name,
            "schedule": row.cron_expr,
            "timezone": row.timezone,
            "destination": {
                "platform": platform,
                "kind": row.destination_kind,
                **(
                    {"user_id": row.destination_id}
                    if row.destination_kind == "dm"
                    else {"channel_id": target.channel_id if target else row.destination_id}
                ),
                **({"thread_ts": target.thread_ts} if target and target.thread_ts else {}),
                # A Teams thread is posted to by its own id.
                **(
                    {"thread_id": row.destination_id}
                    if platform == "teams" and target and target.thread_ts
                    else {}
                ),
            },
        }
    }
    if platform in CHAT_PLATFORMS:
        controls["words"] = turn_words(platform, place="channel")
    links = None if held else web
    if links is not None:
        controls["web"] = {"url": links.root()}
    if hint := controls_hint(on=knows, held=held, daimon_tools=daimon_tools, private=row.private):
        controls["self_knowledge"] = hint
    if hint := connections_hint(
        connects, held=held, daimon_tools=daimon_tools, asked=False, private=row.private
    ):
        controls["connections"] = hint
    if row.destination_kind == "dm":
        delivery = "Daimon delivers your final reply privately to the routine owner."
        if not row.private:
            delivery += " Do not call messaging tools to deliver this result yourself."
    elif direct_post == "allowed" and row.destination_kind == "channel":
        delivery = (
            "If you post to the destination or to a thread under it yourself, daimon posts "
            "nothing more there: post everything meant for it yourself. If you do not, daimon "
            "posts your full final reply there for you."
        )
    elif direct_post == "allowed":
        delivery = (
            "If you do not post it to the destination yourself, daimon posts your full final "
            "reply there for you."
        )
    elif direct_post == "protected":
        # Writers none since the routine was made: never invite a write there.
        delivery = (
            "The destination's rule now lets nobody write there: do not post there. daimon "
            "sends your full final reply to the routine's creator instead."
        )
    else:
        # Its parent channel or category could not be checked here: never
        # invite a direct write; the poster checks placement and delivers.
        delivery = (
            "Do not post to the destination yourself. daimon delivers your full "
            "final reply for you, to the destination if the access settings here allow it "
            "and otherwise to the routine's creator."
        )
    return (
        "<turn_controls>\n"
        + json.dumps(controls, sort_keys=True)
        + "\nThis is a scheduled routine run; nobody is watching it. Write your final reply "
        "for someone reading it later without context. "
        + delivery
        + QUIET_RUN_SENTENCE
        + (words_sentence(platform) if platform in CHAT_PLATFORMS else "")
        + (ROUTINE_WEB_SENTENCE if links is not None else "")
        + " These controls grant no other posting or mutation permissions."
        "\n</turn_controls>"
    )


@dataclass(frozen=True)
class _OwnPosts:
    """Where the agent's own successful posts of one turn went."""

    #: Every place `send_message` posted to, as the call named it.
    sent: frozenset[str]
    #: Every channel `create_thread` opened a thread in.
    opened_in: frozenset[str]
    #: Everyone `send_direct_message` messaged.
    messaged: frozenset[str]


def _own_posts(state: TurnState) -> _OwnPosts:
    sent: set[str] = set()
    opened_in: set[str] = set()
    messaged: set[str] = set()
    for block in state.content:
        if not isinstance(block, ToolUseBlock):
            continue
        if (arguments := daimon_tool_arguments(block, _POST_TOOL)) is not None:
            batch = arguments.get("batch")
            more = cast("list[object]", batch) if isinstance(batch, list) else []
            for draft in (arguments, *more):
                if not isinstance(draft, Mapping):
                    continue
                place = cast("Mapping[str, object]", draft).get("channel_id")
                if isinstance(place, str):
                    sent.add(place)
        elif (arguments := daimon_tool_arguments(block, _THREAD_TOOL)) is not None:
            channel_id = arguments.get("channel_id")
            if isinstance(channel_id, str):
                opened_in.add(channel_id)
        elif (arguments := daimon_tool_arguments(block, _DM_TOOL)) is not None:
            recipient = arguments.get("recipient_id")
            if isinstance(recipient, str):
                messaged.add(recipient)
        elif daimon_tool_arguments(block, _NEW_POST_TOOL) is not None:
            place, parent = _post_landed(block)
            if parent is not None:
                opened_in.add(parent)
            elif place is not None:
                sent.add(place)
    return _OwnPosts(frozenset(sent), frozenset(opened_in), frozenset(messaged))


def reported_problem(state: TurnState | None) -> RoutineProblem | None:
    """What the run said kept it from its task, from its own accepted `report_routine_problem`
    call (the last, if it called more than once); None when it reported nothing."""
    found: RoutineProblem | None = None
    for block in state.content if state is not None else ():
        if not isinstance(block, ToolUseBlock):
            continue
        if (arguments := daimon_tool_arguments(block, REPORT_PROBLEM_TOOL)) is not None:
            category = arguments.get("category")
            found = category if category in ROUTINE_PROBLEMS else "other"
    return found


def _post_landed(block: ToolUseBlock) -> tuple[str | None, str | None]:
    """Where a completed `post` landed, read from its answer: (`place`, `parent`)."""
    for content in block.result_content or ():
        text = getattr(content, "text", None)
        if not isinstance(text, str):
            continue
        try:
            answer: object = json.loads(text)
        except ValueError:
            continue
        if isinstance(answer, Mapping):
            fields = cast("Mapping[str, object]", answer)
            place, parent = fields.get("place"), fields.get("parent")
            return (
                place if isinstance(place, str) else None,
                parent if isinstance(parent, str) else None,
            )
    return None, None


def _composite_parent(place: str) -> str | None:
    """The channel a composite thread id names: Slack `<channel>:<ts>`, Teams
    `<channel>;messageid=<root>`. A Discord thread has an id of its own."""
    for separator in (";messageid=", ":"):
        channel, found, rest = place.partition(separator)
        if found and channel and rest and not (separator == ":" and channel.isdigit()):
            return channel
    return None


async def posted_places(
    sessions: async_sessionmaker[AsyncSession],
    state: TurnState,
    *,
    tenant_id: uuid.UUID,
    home: str | None = None,
    run_as: str | None = None,
) -> frozenset[str]:
    """Where the agent posted by itself during the turn, in a Post's `to` grammar.

    Each place `send_message` named; a thread adds its parent: one opened with
    `create_thread`, one named by a composite id, or a Discord thread the record of the
    agent's own posts sits under. `home` adds `home` when it was posted to, and a DM to
    `run_as` adds `run_as`. The one rule for "posts for itself or Daimon posts, never both".
    """
    posts = _own_posts(state)
    places = set(posts.sent | posts.opened_in)
    places.update(p for p in map(_composite_parent, posts.sent) if p is not None)
    if posts.sent:
        async with sessions() as session:
            places |= await parents_of(session, tenant_id=tenant_id, channel_ids=posts.sent)
    if home is not None and home in places:
        places.add("home")
    if run_as is not None and run_as in posts.messaged:
        places.add("run_as")
    return frozenset(places)


def agent_posted_to(state: TurnState, row: RoutineFacts) -> bool:
    """Whether the turn's own tool calls show the agent posted to the destination.

    A `send_message` counts on the full destination as it names it. A post to the bare
    channel of a thread destination is not the thread. Under a channel destination a
    thread counts too: one opened there, or one addressed by its composite id. A Discord
    thread that was already there has only its own id: `agent_delivered_itself` looks
    its parent up.
    """
    if row.destination_kind == "dm" or row.destination_id is None:
        return False
    posts = _own_posts(state)
    if row.destination_id in posts.sent:
        return True
    if row.destination_kind != "channel":
        return False
    return row.destination_id in posts.opened_in or row.destination_id in {
        _composite_parent(p) for p in posts.sent
    }


async def agent_delivered_itself(
    sessions: async_sessionmaker[AsyncSession], state: TurnState, row: RoutineFacts
) -> bool:
    """Whether the agent posted to the destination, or to a thread under it, during the turn
    (`posted_places`); a thread destination counts only itself."""
    if row.destination_kind in (None, "dm") or row.destination_id is None:
        return False
    if row.destination_kind != "channel":
        return agent_posted_to(state, row)
    return row.destination_id in await posted_places(sessions, state, tenant_id=row.tenant_id)


def destination_shape_error(platform: str, kind: str, destination_id: str) -> str | None:
    """Why `destination_id` cannot name a `kind` on `platform`, or None.

    Discord channels and threads are numeric ids. Slack channels are
    `C…`/`G…` ids and a Slack thread is `<channel id>:<thread ts>`. A Teams
    channel is `19:…@thread.tacv2` and a thread `<channel>;messageid=<root id>`.
    """
    if kind == "dm" and platform != "discord":
        return "DM routines are supported only on Discord"
    if platform == "discord":
        return None if destination_id.isdigit() else "a Discord channel or thread id is a number"
    if platform == "slack":
        if kind == "thread":
            if _SLACK_THREAD.fullmatch(destination_id) is None:
                return "a Slack thread is <channel id>:<thread ts>, e.g. C0123ABC:1717171717.123456"
            return None
        if _SLACK_CHANNEL.fullmatch(destination_id) is None:
            return "a Slack channel id looks like C0123ABC"
        return None
    if platform == "teams":
        if kind == "thread":
            if _TEAMS_THREAD.fullmatch(destination_id) is None:
                return "a Teams thread is <channel id>;messageid=<root message id>"
            return None
        if re.fullmatch(_TEAMS_CHANNEL, destination_id) is None:
            return "a Teams channel id looks like 19:abc123@thread.tacv2"
        return None
    return f"routine destinations are not supported on {platform}"


_NEXT_RUN = "It will try again at its next scheduled time."

#: What a failed run says, by why it ended: what went wrong, then what
#: happens next. A credit or channel budget refusal says it in the turn
#: notice's words instead (`render_termination_notice`), then `_NEXT_RUN`.
_ROUTINE_FAILURES: Final[dict[TerminationReason, tuple[str, str]]] = {
    TerminationReason.CEILING: ("It took too long, so Daimon stopped it.", _NEXT_RUN),
    TerminationReason.UPSTREAM: ("The request to the AI model failed.", _NEXT_RUN),
    TerminationReason.REFUSED: (
        "The AI model declined this request.",
        "Rewording the routine's prompt may help. It will try again at its next scheduled time.",
    ),
    TerminationReason.ADMISSION_CAP_EXCEEDED: (
        "The person who made it has used their monthly limit.",
        "It will run again at its next scheduled time once the limit resets or is raised.",
    ),
}
_OTHER_FAILURE = ("Something went wrong while it was running.", _NEXT_RUN)
_TURN_NOTICE_FAILURES = (
    TerminationReason.ADMISSION_BALANCE_DEPLETED,
    TerminationReason.ADMISSION_CHANNEL_BUDGET_EXCEEDED,
)


def lapsed_role(
    policy: TenantAccessPolicy, agent_names: tuple[str | None, ...], owner: Subject
) -> bool:
    """The owner is a freshly verified member missing a role the agent needs.

    Such a routine is paused at fire time and listed by `daimon routines
    check-roles`. An owner who left, or whose membership could not be read, is
    not lapsed: their fire is refused and retried.
    """
    return (
        bool(agent_invoker_roles(policy, agent_names))
        and owner.membership_fresh
        and not holds_agent_roles(policy, agent_names, owner)
    )


def lapsed_role_card(
    row: RoutineRow, agent_name: str | None = None, server: str | None = None
) -> tuple[str, str]:
    """The error card DMed to a routine's owner when it was paused for a lapsed role.

    `agent_name` is the agent as people see it (`routine_agent_name`); `server` is the Discord
    server it belongs to, when known.
    """
    label = row.name or routine_phrase(row.cron_expr, row.timezone)
    routine = thing_in(f'Your routine "{label}"', server)
    return (
        f"{routine} ({agent_name or row.agent_name}) is paused: "
        "you no longer have a role its agent needs.",
        "Ask an admin for the role, then resume it from /routines.",
    )


def failure_notice_text(
    reason: TerminationReason, *, platform: str, error: str | None = None
) -> str:
    """The notice a failed run posts to its destination.

    Plain words by why the run ended: the raw error never reaches the
    channel, since it can quote a provider message or a file name the readers
    there should not see. `platform` names its setup and billing commands; `error`
    only picks the words for a model Daimon's account can't use.
    """
    if (blocked := model_blocked_copy(error)) is not None:
        return "\n\n".join((*blocked, _NEXT_RUN))
    nouns = RefusalNouns.for_caller(platform)
    if reason in _TURN_NOTICE_FAILURES and (
        notice := render_termination_notice(
            reason,
            setup_command=nouns.setup,
            billing_command=nouns.billing,
            setup_verb=nouns.verb,
        )
    ):
        return f"{notice.plain_text()}\n\n{_NEXT_RUN}"
    return "\n\n".join(_ROUTINE_FAILURES.get(reason, _OTHER_FAILURE))


#: Failures the room is not told of, each with why. Its owner still is, and admins see it on
#: Issues; it starts no failing streak, so the next failure is still the room's first.
NO_ROOM_NOTICE: Final[Mapping[TerminationReason, str]] = {
    TerminationReason.INTERRUPTED: "an update cut it short; nobody in the room can act on that",
}


async def record_failure(
    session: AsyncSession,
    routine_id: uuid.UUID,
    *,
    error: str,
    reason: TerminationReason | None,
    expected_row: RoutineRow | None = None,
) -> bool:
    """Record a failed run and, for the first failure in a row, queue a notice.

    `reason` is why the run ended, classified where it was caught; `None`
    (a fire that did not run on purpose) and a reason in `NO_ROOM_NOTICE` say
    nothing to the destination. The
    notice goes through the same outbox as a result, so the chat adapter
    posts it with every check a result gets. One per failing streak: a routine
    that keeps failing stays quiet until a run succeeds (`queue_failure_notice`).
    Returns whether a notice was queued.
    """
    queued = False
    if reason is not None and reason not in NO_ROOM_NOTICE:
        notice = failure_notice_text(
            reason, platform=await routine_platform(session, routine_id) or "", error=error
        )
        queued = await queue_failure_notice(
            session, routine_id, notice=notice, expected_row=expected_row
        )
        if queued:
            log.info("routine.failure_notice_queued", routine_id=str(routine_id))
    await record_result(session, routine_id, tail=None, error=error, expected_row=expected_row)
    return queued


async def record_routine_failure(
    session: AsyncSession,
    row: RoutineRow,
    *,
    error: str,
    reason: TerminationReason | None,
) -> bool:
    """Record a fire that failed or was refused, fenced on the row it was claimed as.

    An owner-DM routine records only the error, and only while its private
    revision and destination are unchanged: its owner is told by `tell_owner`. Any
    other routine goes through `record_failure`. Returns whether its channel is told.
    """
    if row.destination_kind == "dm":
        await record_result(
            session,
            row.id,
            tail=None,
            error=error,
            expected_destination=(row.destination_kind, row.destination_id),
            expected_private=row,
        )
        return False
    return await record_failure(session, row.id, error=error, reason=reason, expected_row=row)


def _fallback_text(row: DeliveryFacts) -> str:
    return display_reply_links(decode_payload(payload_for(row)).text).strip()


def render_fallback_post(
    row: DeliveryFacts,
    *,
    as_agent: bool = False,
    platform: str | None = None,
    requester_name: str | None = None,
    agent_name: str | None = None,
    header: bool = True,
) -> str:
    """The message posted for a routine whose agent did not post itself.

    `agent_name` is the agent as people see it (`routine_agent_name`). `header` False
    (`routine_header_shown`) posts a result without its "Result from" line.

    `as_agent` is for a post that carries the agent's own name and face, which
    already say who it is from; the schedule is kept either way, in words
    only where `routine_phrase` can say it exactly. A queued failure notice
    says the run failed instead of introducing a result.
    """
    payload = _fallback_text(row)
    phrase = routine_phrase(row.cron_expr, row.timezone)
    name = agent_name or row.agent_name
    thing = f'routine "{row.name}"' if row.name else phrase
    if row.delivery_note == FAILURE_NOTICE:
        owner = "The" if as_agent else f"{name}'s"
        return f"{owner} {thing} failed, so there's no result this time.\n\n{payload}"
    owner = "the" if as_agent else f"{name}'s"
    text = f"Result from {owner} {thing}:\n\n{payload}" if header else payload
    return _attributed(text, row, platform, requester_name, name)


async def routine_requester_name(
    sessionmaker: async_sessionmaker[AsyncSession] | None, row: RoutineFacts, platform: str
) -> str | None:
    """The routine creator's stored display name, which names them in its posts' last line."""
    if sessionmaker is None or row.created_by_user_id is None:
        return None
    names = await opt_out_names(
        sessionmaker, tenant_id=row.tenant_id, platform=platform, user_ids={row.created_by_user_id}
    )
    return names.get(row.created_by_user_id)


def _attributed(
    text: str,
    row: RoutineFacts,
    platform: str | None,
    requester_name: str | None = None,
    agent_name: str | None = None,
) -> str:
    """A routine's post says who asked for it, like every post Daimon makes unasked."""
    if platform not in ("discord", "slack", "teams"):
        return text
    line = attribution_line(
        platform,
        # On Discord a creator with no stored name is tagged, which pings nobody.
        requester_id=row.created_by_user_id if platform == "discord" else None,
        requester_name=requester_name,
        routine_name=row.name or agent_name or row.agent_name,
    )
    return render_post(text, platform, do_not_tag=frozenset(), attribution=line).text


async def routine_agent_name(
    sessionmaker: async_sessionmaker[AsyncSession] | None, row: RoutineFacts
) -> str:
    """The routine's agent as people see it: its display name, else its name."""
    if sessionmaker is None:
        return row.agent_name
    return await agent_display_name(
        sessionmaker, tenant_id=row.tenant_id, agent_id=row.agent_id, fallback=row.agent_name
    )


async def resolve_routine_identity(
    sessionmaker: async_sessionmaker[AsyncSession],
    client: AsyncAnthropic,
    settings: Settings,
    *,
    row: RoutineFacts,
    platform: Literal["discord", "slack"],
    workspace_id: str,
    default_agent_name: str | None,
) -> AgentIdentity:
    """The identity a routine's result is posted under (`resolve_post_identity`)."""
    return await resolve_post_identity(
        sessionmaker,
        client,
        settings,
        tenant_id=row.tenant_id,
        agent_name=row.agent_name,
        agent_id=row.agent_id,
        platform=platform,
        workspace_id=workspace_id,
        default_agent_name=default_agent_name,
    )


async def resolve_post_identity(
    sessionmaker: async_sessionmaker[AsyncSession],
    client: AsyncAnthropic,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    agent_name: str,
    agent_id: str | None,
    platform: Literal["discord", "slack", "teams"],
    workspace_id: str,
    default_agent_name: str | None,
) -> AgentIdentity:
    """The identity an unattended post (a routine's result, a workflow Post) goes out under.

    Teams has no per-message face: its identity is the agent's name over the message.

    The built-in agent, identity switched off, or a failed lookup all come back
    built-in, so the post reads exactly as it did before agent identity. Any
    error is caught here: a lookup that fails must not cost the post.
    The poller is off any interaction deadline, so a new agent's face is waited for.
    """
    plain = AgentIdentity(name=agent_name, avatar_url=None, builtin=True)
    if not identity_enabled_for(settings, platform, workspace_id):
        return plain
    try:
        agent = await find_agent_by_daimon_tag(
            client, tenant_id=tenant_id, name=agent_name, records=sessionmaker
        )
        shown_id = agent_id or (agent.id if agent is not None else None)
        display = (
            await agent_display_name(
                sessionmaker, tenant_id=tenant_id, agent_id=shown_id, fallback=agent_name
            )
            if shown_id
            else agent_name
        )
        builtin = is_builtin_agent(
            name=agent_name,
            metadata=agent.metadata if agent is not None else None,
            default_agent_name=default_agent_name,
        )
        if platform == "teams":
            return AgentIdentity(name=display, avatar_url=None, builtin=builtin)
        async with sessionmaker.begin() as session:
            return await resolve_agent_identity(
                session,
                tenant_id=tenant_id,
                agent_name=agent_name,
                display_name=display,
                is_builtin=builtin,
                public_base_url=settings.mcp.app_root_url,
                enabled=True,
                background_sessionmaker=sessionmaker,
                wait_for_face=True,
            )
    except Exception as exc:  # identity is cosmetic: never lose the post over it
        log.warning(
            "routine.identity_lookup_failed",
            agent_name=agent_name,
            error_type=type(exc).__name__,
        )
        return plain


#: Why the result came by direct message, by skip reason. A destination that
#: could not be reached (missing, moved, or outside this workspace) is the
#: fallback for any reason not named here too.
_DM_REASONS: Final[dict[str, tuple[str, ...]]] = {
    "protected_channel": (
        "Your routine couldn't post: posting is blocked there. Here's the result.",
    ),
    "creator_cannot_post": (
        "Your routine couldn't post: you no longer have permission there. Here's the result.",
    ),
    "destination_unavailable": (
        "Your routine couldn't post to its channel. Here's the result.",
        "Ask the agent to change where it posts.",
    ),
}


def routine_label(row: RoutineFacts) -> str:
    """The routine as people know it: its name, else its schedule in words."""
    phrase = routine_phrase(row.cron_expr, row.timezone)
    return row.name or phrase[:1].upper() + phrase[1:]


def render_fallback_dm(row: DeliveryFacts, reason: str, server: str | None = None) -> str:
    """The direct message sent to the creator when the destination is unusable.

    The routine and its server (a Discord fact, left out elsewhere) first, then why the
    result is here, then the result.
    """
    payload = _fallback_text(row)
    if row.delivery_note == FAILURE_NOTICE:
        why: tuple[str, ...] = ("Your routine failed, so there's no result this time.",)
    else:
        why = _DM_REASONS.get(reason, _DM_REASONS["destination_unavailable"])
    return "\n\n".join((thing_in(routine_label(row), server), *why, payload))


def delivery_refusal(
    policy: TenantAccessPolicy,
    *,
    target: DeliveryTarget,
    creator_platform_user_id: str | None,
    creator_is_admin: bool,
    creator_role_ids: tuple[str, ...] = (),
    creator_verified_membership: bool | None = None,
    parent_channel_id: str | None = None,
    category_id: str | None = None,
) -> SkipReason | None:
    """Why this post must not happen, or `None` to post.

    Pure. Creator first: a routine only speaks for a creator who may still
    invoke the agent, and a refusal here means nothing is sent anywhere — not
    to the destination and not by direct message. Only then the destination:
    the agent never writes into a protected channel (or a thread or category
    under one), which a caller may answer with the direct-message fallback.
    """
    creator_refusal = creator_refusal_for(
        policy,
        creator_platform_user_id=creator_platform_user_id,
        creator_is_admin=creator_is_admin,
        creator_role_ids=creator_role_ids,
        creator_verified_membership=creator_verified_membership,
    )
    if creator_refusal is not None:
        return creator_refusal
    if not authorize(
        policy,
        subject=Subject(),
        action=Action.POST,
        surface=Surface.ROUTINE,
        place=Place(
            channel_id=target.channel_id,
            parent_channel_id=parent_channel_id,
            category_id=category_id,
        ),
    ):
        return "protected_channel"
    return None


def creator_refusal_for(
    policy: TenantAccessPolicy,
    *,
    creator_platform_user_id: str | None,
    creator_is_admin: bool,
    creator_role_ids: tuple[str, ...] = (),
    creator_verified_membership: bool | None = None,
) -> SkipReason | None:
    """`invoker_not_allowed` unless the routine's creator may still invoke."""
    if not authorize(
        policy,
        subject=build_subject(
            is_admin=creator_is_admin,
            platform_user_id=creator_platform_user_id,
            role_ids=creator_role_ids,
            verified_membership=creator_verified_membership,
        ),
        action=Action.ACT_FOR_CREATOR,
        surface=Surface.ROUTINE,
    ):
        return "invoker_not_allowed"
    return None


async def clear_creator(
    sessionmaker: async_sessionmaker[AsyncSession],
    row: RoutineFacts,
    *,
    platform: str,
    membership_resolver: MembershipResolver | None = None,
) -> TenantAccessPolicy | SkipReason:
    """The tenant's policy if the routine may send anything at all, else why not.

    The gate every poster passes BEFORE resolving the destination or sending
    anything (destination post or direct-message fallback): the policy must be
    readable (fails closed, like admission) and the creator must still be
    allowed to invoke the agent. Protection and availability are decided only
    after this, and only choose where a cleared result goes.
    """
    async with sessionmaker() as session:
        if row.destination_kind == "dm":
            tenant = await get_tenant(session, row.tenant_id)
            if tenant is None or tenant.archived_at is not None or platform != "discord":
                return "destination_unavailable"
            if not await dm_enabled(session, tenant_id=row.tenant_id):
                return "routine_dms_disabled"
        try:
            policy = await load_access_policy(session, tenant_id=row.tenant_id)
        except AccessPolicyUnreadable:
            return "access_policy_unreadable"
        if row.destination_kind == "dm":
            if not row.source_provenance_known:
                return "restricted_source"
            if row.source_channel_id is not None and limiting_ids_at(
                policy,
                channel_id=row.source_channel_id,
                thread_id=row.source_thread_id,
            ):
                return "restricted_source"
        is_admin = False
        if platform != "discord" and row.created_by_user_id is not None:
            principal = await find_platform_principal(
                session,
                tenant_id=row.tenant_id,
                platform=platform,
                external_id=row.created_by_user_id,
            )
            if principal is not None:
                account = await get_account(session, principal.account_id)
                is_admin = account is not None and account.role is Role.ADMIN
    if platform == "discord" and row.created_by_user_id is not None:
        subject = await resolve_subject(
            sessionmaker,
            membership_resolver,
            tenant_id=row.tenant_id,
            user_id=row.created_by_user_id,
            require_fresh=True,
        )
        if subject.verified_membership is None:
            return ROUTINE_CREATOR_ACCESS_UNAVAILABLE
        if not subject.verified_membership or not authorize(
            policy, subject=subject, action=Action.ACT_FOR_CREATOR, surface=Surface.ROUTINE
        ):
            return "invoker_not_allowed"
        # The owner's freshly resolved subject, so a role-gated agent still sends
        # for an owner who holds its roles, and for nobody else.
        if row.destination_kind == "dm" and not authorize(
            policy,
            subject=subject,
            action=Action.RUN_AGENT,
            surface=Surface.ROUTINE,
            agent=AgentRef.of(row.agent_name),
            place=Place(),
        ):
            return "agent_not_allowed"
        if row.destination_kind == "dm" and await _owner_is_outsider(
            sessionmaker, row, subject=subject
        ):
            return "owner_outside_team"
        return policy
    refusal = creator_refusal_for(
        policy,
        creator_platform_user_id=row.created_by_user_id,
        creator_is_admin=is_admin and platform != "discord",
    )
    return refusal if refusal is not None else policy


async def _owner_is_outsider(
    sessionmaker: async_sessionmaker[AsyncSession], row: RoutineFacts, *, subject: Subject
) -> bool:
    """Whether `audience_hold` is `on` and the owner of a private result holds no internal role.

    The roles are the ones just resolved for the delivery check. A private result is team
    work, so it does not go to someone outside the team. Mode `shadow` logs and allows.
    """
    async with sessionmaker() as session:
        standing = await requester_standing(
            session,
            tenant_id=row.tenant_id,
            user_id=row.created_by_user_id or "",
            is_dm=True,
            event_role_ids=subject.role_ids,
        )
    if standing is not RequesterOrg.OUTSIDER:
        return False
    log.info(
        "audience.private_delivery_refused", tenant_id=str(row.tenant_id), routine_id=str(row.id)
    )
    return True


async def private_delivery_refusal(
    sessionmaker: async_sessionmaker[AsyncSession],
    row: RoutineFacts,
    *,
    membership_resolver: MembershipResolver | None = None,
) -> SkipReason | None:
    """`owner_outside_team` when a direct message to the owner would go to an outsider in `on`.

    For a send point that reaches the owner's DM although the destination is not a DM (a
    channel routine's fallback and its attachments). The owner's roles are read fresh; a
    failed lookup is an unknown standing, which `on` refuses.
    """
    if row.created_by_user_id is None:
        return None
    subject = await resolve_subject(
        sessionmaker,
        membership_resolver,
        tenant_id=row.tenant_id,
        user_id=row.created_by_user_id,
        require_fresh=True,
    )
    if await _owner_is_outsider(sessionmaker, row, subject=subject):
        return "owner_outside_team"
    return None


def discord_creator_may_post(
    *,
    administrator: bool,
    view_channel: bool,
    send_messages: bool,
    is_thread: bool,
    send_messages_in_threads: bool,
    is_private_thread: bool,
    manage_threads: bool,
    is_thread_member: bool,
) -> bool:
    """Whether a routine's creator may post where the routine delivers.

    A routine posts on its creator's behalf, so it may only post where the
    creator could: the rule the `send_message` tool applies to a caller
    (view + send; in a thread, view + send in threads), plus a private thread
    needs membership or manage_threads, as reading one does. Administrators may
    always post. Pure: the adapter supplies the facts it resolved.
    """
    if administrator:
        return True
    if not view_channel:
        return False
    if not is_thread:
        return send_messages
    # In a thread Discord checks send_messages_in_threads, not send_messages.
    if not send_messages_in_threads:
        return False
    return not is_private_thread or manage_threads or is_thread_member


def slack_creator_may_post(
    *, is_im_or_mpim: bool, is_private: bool, is_guest: bool, is_member: bool
) -> bool:
    """Slack's channel-access rule for the routine's creator, as the channel
    tools apply it to a caller: never a DM; a private channel, or any channel
    for a guest, needs membership; a public channel is open to full members."""
    if is_im_or_mpim:
        return False
    if is_private or is_guest:
        return is_member
    return True


def placement_unknown_is_unsafe(
    policy: TenantAccessPolicy, *, platform: str, kind: str | None
) -> bool:
    """Whether a destination whose parent/category is unknown must be treated
    as protected.

    Used where the placement cannot be resolved (the scheduler has no platform
    client): a Discord thread may sit under a protected channel or category,
    and a Discord channel may sit in a protected category. Slack has no
    categories, and a Slack thread's channel is its destination id, so a
    Slack destination is always fully known.
    """
    if platform != "discord":
        return False
    if kind == "thread":
        return any_writers_none(policy)
    return any_writers_none(policy, categories_only=True)


async def tenant_dm_still_open(
    sessionmaker: async_sessionmaker[AsyncSession], row: RoutineFacts, external_id: str
) -> bool:
    """Whether `row`'s tenant is still the live workspace `external_id` with routine DMs on."""
    async with sessionmaker() as session:
        tenant = await get_tenant(session, row.tenant_id)
        return (
            tenant is not None
            and tenant.archived_at is None
            and tenant.external_id == external_id
            and await dm_enabled(session, tenant_id=row.tenant_id)
        )


async def poll_deliveries_once(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: str,
    post: RoutinePoster,
    now: datetime,
    owner: str | None = None,
    clock: Callable[[], datetime] | None = None,
) -> int:
    """Claim due routine posts for `platform`, post each, settle. Returns how many."""
    return await poll_once(
        sessionmaker, platform=platform, post=JobPoster(post), now=now, owner=owner, clock=clock
    )


async def run_delivery_poller(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: str,
    post: RoutinePoster,
    should_stop: Callable[[], bool],
    interval_s: float = DELIVERY_POLL_INTERVAL_S,
    workflow: WorkflowPoster | None = None,
    run_cards: Callable[[], Awaitable[int]] | None = None,
    owner_dm: OwnerDm | None = None,
) -> None:
    """Poll routine posts, workflow posts with `workflow` and run cards with `run_cards`,
    until `should_stop`; with `owner_dm`, also send the failure notices waiting for this
    platform's routine owners."""
    await run_poller(
        sessionmaker,
        platform=platform,
        post=JobPoster(post, workflow, run_cards),
        should_stop=should_stop,
        interval_s=interval_s,
        owner_dm=owner_dm,
    )
