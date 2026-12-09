"""Gated tool calls on a turn with no confirmation card of its own (OpenAI, Gemini).

The MCP gate records the call (`stores.host_call_cards`) and Daimon posts an Approve
card only its requester can press. A press never runs the call: an approve queues a
`confirmed_call` wake, and that wake turn runs every approved call for its thread and
agent before its first message, inside its own lease and with its own credential, so
the call runs under the current hold, seal and sharing, never the asking turn's.
Delivery is by wake only: no polling, no LISTEN/NOTIFY, no sleeping in here.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Literal, cast

import structlog
from daimon.core.described.presentation import PRESENTATIONS, Presentation, presentation_for
from daimon.core.described.shape import Described
from daimon.core.described.table import TABLE
from daimon.core.features.snapshot import deployment_on
from daimon.core.untrusted import render_untrusted
from mux.profiles import MANAGED_AGENTS
from mux.profiles.selfhosted import LOOP
from pydantic import BaseModel, ConfigDict

if TYPE_CHECKING:
    from daimon.core.config import McpSettings, Settings
    from daimon.core.continuity.wakes import WakeBell
    from daimon.core.ids import Platform
    from daimon.core.posted_controls import PostedCard
    from daimon.core.stores.domain import TurnOriginRow
    from daimon.core.stores.host_call_cards import HostCallCardRow
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

#: Daimon's own tools; connector routes arrive with the relay (G2).
ROUTE_DAIMON: Final[str] = "daimon"
ROUTE_CONNECTOR: Final[str] = "connector"

#: A call card's buttons: ``hcc:<card id>:approve`` or ``…:deny``.
CUSTOM_ID_PATTERN: Final[str] = r"hcc:(?P<card>[0-9a-f-]{36}):(?P<action>approve|deny)"
_CUSTOM_ID = re.compile(CUSTOM_ID_PATTERN)

CallAction = Literal["approve", "deny"]

#: How a profile's gated calls are confirmed. `native`: the provider's own card;
#: `in_process`: Daimon's in-process loop asks; `press_applies`: this module.
GatePath = Literal["native", "in_process", "press_applies"]
_OWN_GATES: Final[dict[str, GatePath]] = {
    MANAGED_AGENTS.provider: "native",
    LOOP.provider: "in_process",
}

#: Rewritten to the running turn at execution, so the asking turn's id (gone by the
#: press) is not part of what was approved.
_UNDIGESTED: Final[frozenset[str]] = frozenset({"origin_context_id"})

#: The confirmed-call credential lives only as long as one call (review H1).
CONFIRMED_CALL_TTL_S: Final[int] = 120

WAITING_TEXT: Final[str] = (
    "Waiting for {person} to confirm on the card. Don't call it again; carry on or end your reply."
)
REFUSED_TEXT: Final[str] = (
    "This tool needs a confirmation card, which this conversation can't show."
)
TOO_MANY_TEXT: Final[str] = (
    "Too many cards are waiting here. Wait for {person} to answer them before asking again."
)
APPROVED_TEXT: Final[str] = "Approved. It runs in a moment."
DENIED_TEXT: Final[str] = "Denied. Nothing ran."
EXPIRED_TEXT: Final[str] = "This request ended before anyone clicked. Ask again to redo it."
ANSWERED_TEXT: Final[str] = "This card was already answered."
OFF_TEXT: Final[str] = "This card can't be used right now. Ask again later."
ADMIN_TEXT: Final[str] = "Only an admin or an owner can approve this. Ask an admin or an owner."
CRASHED_TEXT: Final[str] = "This may have run. Check before asking again."
NOT_RUN_TEXT: Final[str] = "This didn't run. Ask again to retry."
TURNED_OFF_TEXT: Final[str] = (
    "This action is turned off. Nothing ran. Ask whoever runs Daimon for help."
)
FOOTER: Final[str] = "Only {requester} can approve. Expires {expires}."
WAKE_SEED: Final[str] = (
    "Approved on the card. Tell the person what happened, from the result above."
)
#: To the agent, in place of a card's own words, when its wake finds its call already ran.
ALREADY_RAN_TEXT: Final[str] = (
    "The call the person approved already ran, in an earlier message here. Nothing new ran "
    "now. Don't run it again or publish it again."
)
CHANGED_TEXT: Final[str] = (
    "What this does changed after you were asked, so nothing ran. Ask again to see it as it is now."
)
#: To the agent, as the tool's error.
UNRESOLVED_TEXT: Final[str] = (
    "More than one conversation is running for this person, so I can't tell which one asked. "
    "Nothing ran and no card was posted. Call it again with this reply's origin_context_id, "
    "or ask the person to send the request again."
)


def gate_path(profile: str) -> GatePath:
    """The confirmation path for a mux profile; anything not allow-listed is press_applies."""
    return _OWN_GATES.get(profile, "press_applies")


def waiting_text(person: str) -> str:
    return WAITING_TEXT.format(person=person)


def canonical_args(args: Mapping[str, object]) -> dict[str, object]:
    return {key: args[key] for key in sorted(args) if key not in _UNDIGESTED}


def canonical_call_digest(
    *,
    route: str,
    server: str,
    tool: str,
    args: Mapping[str, object],
    executing_agent_id: uuid.UUID,
) -> str:
    """What one press approves: which server, which tool, which arguments, for which agent."""
    return _sha256_of([route, server, tool, canonical_args(args), str(executing_agent_id)])


@dataclass(frozen=True, slots=True)
class Binding:
    """What a version-2 card is bound to, read when it was asked: the part of the tool the
    call resolved to (`described.table.part_of`) and the revision of its description."""

    part: str | None
    revision: int


class _BindingFields(BaseModel):
    """A version-2 card's binding as its `reference` stores it."""

    model_config = ConfigDict(frozen=True, strict=True, extra="ignore")

    digest: Literal[2]
    part: str | None
    revision: int


def binding_of(reference: Mapping[str, object]) -> Binding | None:
    """The binding a card's `reference` records; None for a version-1 card, which has no
    `digest`. A `digest` with no valid binding raises, so it never reads as version 1."""
    if "digest" not in reference:
        return None
    fields = _BindingFields.model_validate(dict(reference))
    return Binding(part=fields.part, revision=fields.revision)


def bound_call_digest(
    *,
    route: str,
    server: str,
    tool: str,
    args: Mapping[str, object],
    executing_agent_id: uuid.UUID,
    binding: Binding,
) -> str:
    """What one press approves on a version-2 card: the version-1 facts, and the part and
    revision the call was bound to when it was asked."""
    return _sha256_of(
        [
            2,
            route,
            server,
            tool,
            canonical_args(args),
            str(executing_agent_id),
            binding.part,
            binding.revision,
        ]
    )


def still_bound(
    tool: str,
    args: Mapping[str, object],
    binding: Binding,
    *,
    table: Mapping[str, Described] = TABLE,
) -> bool:
    """Whether the call is still what was asked: the same part, at the same revision.

    `table` is where the tool is described; only a test passes its own, beside a made-up
    tool. A tool the table no longer holds is not bound to anything."""
    described = table.get(tool)
    if described is None:
        return False
    part = described.picked(args)
    name = None if part is None else part.name
    return name == binding.part and described.revision == binding.revision


def _sha256_of(payload: list[object]) -> str:
    text = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str
    )
    return hashlib.sha256(text.encode()).hexdigest()


def card_custom_id(card_id: uuid.UUID, action: CallAction) -> str:
    return f"hcc:{card_id}:{action}"


def parse_custom_id(custom_id: str) -> tuple[uuid.UUID, CallAction] | None:
    match = _CUSTOM_ID.fullmatch(custom_id)
    if match is None:
        return None
    try:
        return uuid.UUID(match["card"]), match["action"]  # pyright: ignore[reportReturnType]
    except ValueError:
        return None


def json_block(text: str) -> str:
    """A code block no backtick run inside `text` can close early."""
    longest = max((len(run) for run in re.findall(r"`+", text)), default=0)
    fence = "`" * max(3, longest + 1)
    return f"{fence}json\n{text}\n{fence}"


def requested_call_card(
    row: HostCallCardRow, presentation: Presentation | None = None
) -> PostedCard:
    """The card as posted, with Approve / Deny for its requester.

    A version-2 card reads as its `presentation` words it: what is about to happen, then
    the consequence and the facts, one line each. Any other card shows the exact call it
    approves, its arguments as a JSON block, as it always has.
    """
    from daimon.core.posted_controls import CardButton, PostedCard

    raw_args: Mapping[str, object] = row.reference.get("args", {})
    if presentation is not None and binding_of(row.reference) is not None:
        headline = presentation.title(raw_args)
        facts = presentation.lines(raw_args)
    else:
        args = json.dumps(canonical_args(raw_args), indent=2, ensure_ascii=False)
        headline = row.reference.get("title") or f"🔧 {row.agent_name} wants to run {row.tool_name}"
        facts = (json_block(args),)
    return PostedCard(
        kind="call",
        state="requested",
        headline=headline,
        facts=facts,
        buttons=(
            CardButton(
                label="Approve", style="primary", custom_id=card_custom_id(row.id, "approve")
            ),
            CardButton(label="Deny", style="secondary", custom_id=card_custom_id(row.id, "deny")),
        ),
        footer=FOOTER,
        requester_platform_user_id=row.requester_platform_user_id,
        expires_at_unix=int(row.expires_at.timestamp()),
    )


def answered_call_card(text: str, *, approved: bool) -> PostedCard:
    """The card after a press closed it: what happened, and no buttons."""
    from daimon.core.posted_controls import PostedCard

    if approved:
        return PostedCard(kind="call", state="applied", headline=f"✅ {text}")
    if text == EXPIRED_TEXT:
        return PostedCard(kind="call", state="expired", headline=f"⌛ {text}")
    return PostedCard(kind="call", state="refused", headline=f"🛡️ {text}")


async def post_call_card(
    sessionmaker: async_sessionmaker[AsyncSession],
    row: HostCallCardRow,
    *,
    post: Callable[[PostedCard], Awaitable[str]],
    presentation: Presentation | None = None,
) -> bool:
    """Post the card, worded by `presentation` for a version-2 card, and record its
    message; a failed post cancels the record."""
    from daimon.core.stores import host_call_cards as cards

    try:
        message_id = await post(requested_call_card(row, presentation))
    except Exception:
        # Any post failure (permissions, size, network) leaves no pressable card,
        # so the record must not wait on one.
        log.exception("host_call.post_failed", card_id=str(row.id))
        async with sessionmaker.begin() as session:
            await cards.cancel(
                session, tenant_id=row.tenant_id, card_id=row.id, outcome=NOT_RUN_TEXT
            )
        return False
    async with sessionmaker.begin() as session:
        await cards.mark_posted(session, card_id=row.id, message_id=message_id)
    return True


@dataclass(frozen=True)
class CallPress:
    """What a press did. An open (not closed) press only answers the presser."""

    text: str
    closed: bool
    approved: bool = False
    #: The wake's first words to the agent, once an approved call ran.
    seed: str = WAKE_SEED


def wake_key(card_id: uuid.UUID) -> uuid.UUID:
    """One wake per record; a later wake finds its calls already run and stays quiet."""
    return uuid.uuid5(uuid.NAMESPACE_URL, f"confirmed_call:{card_id}")


async def press_host_call(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    platform: Platform,
    tenant_id: uuid.UUID,
    card_id: uuid.UUID,
    action: CallAction,
    clicker: str,
    message_id: str,
    current_admin: Callable[[str], Awaitable[bool]],
    now: dt.datetime,
    queue_wake: bool = True,
    bell: WakeBell | None = None,
    table: Mapping[str, Described] = TABLE,
    presentations: Mapping[tuple[str, str | None], Presentation] = PRESENTATIONS,
) -> CallPress | None:
    """Answer one press. None: not the requester's card (it stays as it is).

    The requester and message are checked before the claim, so nobody else's press can
    use the card up; a changed version-2 card closes (`_changed`). An approve claims and
    queues its wake in one transaction, then rings `bell`; with `queue_wake` off the
    caller runs the wake turn (the web press's reply). Only tests pass `table` or
    `presentations`."""
    from daimon.core.continuity.continuation import ContinuationRequest
    from daimon.core.continuity.wakes import enqueue_wake
    from daimon.core.stores import host_call_cards as cards

    async with sessionmaker() as session:
        card = await cards.get_card(session, tenant_id=tenant_id, card_id=card_id)
    if card is None or card.requester_platform_user_id != clicker or card.message_id != message_id:
        return None
    if _switched_off(card, settings, platform):
        return CallPress(OFF_TEXT, closed=False)
    if card.status != "pending":
        return CallPress(card.outcome or ANSWERED_TEXT, closed=True)
    if (changed := await _changed(sessionmaker, card, table)) is not None:
        return changed
    admin_card = action == "approve" and card.reference.get("admin") is True
    if admin_card and not await current_admin(clicker):
        return CallPress(ADMIN_TEXT, closed=False)
    to: Literal["approved", "denied"] = "approved" if action == "approve" else "denied"
    seed = _wake_seed(card, presentations)
    async with sessionmaker.begin() as session:
        claimed = await cards.claim(
            session,
            tenant_id=tenant_id,
            card_id=card_id,
            to=to,
            now=now,
            outcome=APPROVED_TEXT if to == "approved" else DENIED_TEXT,
        )
        if claimed is not None and to == "approved" and queue_wake:
            await enqueue_wake(
                session,
                ContinuationRequest(
                    tenant_id=claimed.tenant_id,
                    platform=claimed.platform,  # pyright: ignore[reportArgumentType]
                    parent_channel_id=claimed.channel_id,
                    thread_id=claimed.thread_id,
                    requester_account_id=claimed.requester_account_id,
                    requester_external_user_id=claimed.requester_platform_user_id,
                    target_ma_agent_id=claimed.executing_ma_agent_id,
                    target_name=claimed.agent_name,
                    requested_work=seed,
                    reason="confirmed_call",
                    # The presser is here: the wake turn is theirs, as attended as a mention.
                    attended=True,
                    idempotency_key=wake_key(claimed.id),
                ),
                available_at=now,
            )
    if claimed is None:
        return CallPress(EXPIRED_TEXT if card.expires_at <= now else ANSWERED_TEXT, closed=True)
    if to == "approved" and queue_wake and bell is not None:
        bell.ring()
    log.info("host_call.pressed", card_id=str(card_id), action=action)
    return CallPress(
        claimed.outcome or ANSWERED_TEXT, closed=True, approved=to == "approved", seed=seed
    )


async def _changed(
    sessionmaker: async_sessionmaker[AsyncSession],
    card: HostCallCardRow,
    table: Mapping[str, Described],
) -> CallPress | None:
    """A version-2 card whose tool changed since it was asked (another part, another
    revision): cancelled with `CHANGED_TEXT`, closed, and nothing woken. None otherwise."""
    from daimon.core.stores import host_call_cards as cards

    binding = binding_of(card.reference)
    if binding is None or still_bound(
        card.tool_name, card.reference.get("args", {}), binding, table=table
    ):
        return None
    async with sessionmaker.begin() as session:
        cancelled = await cards.cancel(
            session, tenant_id=card.tenant_id, card_id=card.id, outcome=CHANGED_TEXT
        )
    log.info("host_call.changed_before_press", card_id=str(card.id))
    return CallPress(CHANGED_TEXT if cancelled else ANSWERED_TEXT, closed=True)


def _wake_seed(
    card: HostCallCardRow, presentations: Mapping[tuple[str, str | None], Presentation]
) -> str:
    """What the wake first tells the agent: a version-2 card's presentation's `after`,
    else the words every approved card wakes with."""
    return _own_after(card, presentations) or WAKE_SEED


def _own_after(
    card: HostCallCardRow, presentations: Mapping[tuple[str, str | None], Presentation]
) -> str | None:
    """A version-2 card's own words for after its call ran; None for any other card."""
    binding = binding_of(card.reference)
    found = (
        None
        if binding is None
        else presentation_for(card.tool_name, binding.part, presentations=presentations)
    )
    return None if found is None else found.after


def _switched_off(card: HostCallCardRow, settings: Settings, platform: Platform) -> bool:
    """Whether the card's off switch is off on `platform`. Off is a rollback: presses on
    cards already posted are refused too. A card whose switch is None has none."""
    off_switch: object = card.reference.get("off_switch", "host_call_gate")
    return off_switch is not None and not deployment_on(settings, str(off_switch), platform)


#: Calls one Daimon tool over MCP with `token`; raises on transport or tool failure.
CallTool = Callable[[str, str, Mapping[str, object]], Awaitable[object]]


@dataclass(frozen=True)
class ConfirmedCallRunner:
    """What a wake turn needs to run its approved calls before its first message."""

    sessionmaker: async_sessionmaker[AsyncSession]
    secret: bytes
    tenant_id: uuid.UUID
    platform: str
    thread_id: str
    executing_agent_id: uuid.UUID
    call_tool: CallTool
    clock: Callable[[], dt.datetime]
    #: The relay's `CallTool` for one connector key (`daimon.core.connector_relay`).
    call_connector: Callable[[str], CallTool] | None = None
    #: The words each card's call is followed by; only tests pass others.
    presentations: Mapping[tuple[str, str | None], Presentation] = field(
        default_factory=lambda: PRESENTATIONS
    )


#: Given a turn's first text, the text its initial send carries
#: (`mutation_gate.initial_send_prefix`).
SendOpening = Callable[[str], Awaitable[str]]


def wake_opening(ran: str, text: str) -> str:
    """A wake turn's first message: what its approved calls did (`run_confirmed_calls`),
    each result with its own card's words, then the turn's text, unchanged."""
    return "\n\n".join(part for part in (ran, text) if part)


def wake_message(seed: str, opening: SendOpening | None) -> str:
    """A `confirmed_call` wake's own message, before any framing or history joins it.

    The wake was queued with the words of the card that was pressed (`_wake_seed`), and
    its opening (`confirmed_call_prefix`) was given the same seed, so the choice is made
    from the seed alone and no text is ever searched for it. The words every card wakes
    with (`WAKE_SEED`) stay in their place, as they always have. A card's own words are
    left out where the calls run: each result already comes with them."""
    return "" if opening is not None and seed != WAKE_SEED else seed


def confirmed_call_prefix(runner: ConfirmedCallRunner, seed: str) -> SendOpening:
    """The once-only opening hook (`mutation_gate.initial_send_prefix`) of a wake queued
    with `seed`: runs the approved calls and puts them before the turn's text
    (`wake_opening`), whose own message is `wake_message(seed, ...)`.

    Where nothing ran (an earlier wake ran them), a wake with `WAKE_SEED` sends its text
    as it is, and a wake with a card's own words, which the text left out, opens with
    `ALREADY_RAN_TEXT`. Cached, because a recovered send resends: the calls must never run
    twice.
    """
    done: list[str] = []
    carried = seed == WAKE_SEED

    async def opening(text: str) -> str:
        if not done:
            done.append(await run_confirmed_calls(runner, wake_seed_follows=carried))
        return wake_opening(done[0] or ("" if carried else ALREADY_RAN_TEXT), text)

    return opening


#: How long a closed card stays for the record before the sweep deletes it.
CARD_RETENTION: Final = dt.timedelta(days=30)


async def sweep_stale_calls(
    sessionmaker: async_sessionmaker[AsyncSession], *, now: dt.datetime
) -> int:
    """Close what no wake will: unanswered cards, approved calls that never ran, crashed runs.

    A call a crashed worker left executing may have run, so it says check first; an
    approved call that outlived its card never started, so it says it didn't run.
    """
    from daimon.core.stores import host_call_cards as cards

    async with sessionmaker.begin() as session:
        return await cards.sweep(
            session,
            now=now,
            executing_before=now - dt.timedelta(seconds=CONFIRMED_CALL_TTL_S),
            crashed_outcome=CRASHED_TEXT,
            unrun_outcome=NOT_RUN_TEXT,
            retain_before=now - CARD_RETENTION,
        )


async def has_approved_calls(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    executing_agent_id: uuid.UUID,
    requester_account_id: uuid.UUID,
    now: dt.datetime,
) -> bool:
    """Whether a `confirmed_call` wake has anything to run; stale calls are closed first.

    An earlier wake runs every approved call of its person for the thread, so a later
    one for the same person finds none and must not spend a turn.
    """
    from daimon.core.stores import host_call_cards as cards

    await sweep_stale_calls(sessionmaker, now=now)
    async with sessionmaker() as session:
        rows = await cards.list_approved(
            session,
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
            executing_agent_id=executing_agent_id,
            requester_account_id=requester_account_id,
        )
    return bool(rows)


async def run_confirmed_calls(
    runner: ConfirmedCallRunner, *, wake_seed_follows: bool = False
) -> str:
    """Run this person's approved calls for the thread and agent, framed as untrusted.
    Each result is followed by its own card's words for after it ran (a version-2 card's
    presentation's `after`); the words every card wakes with (`WAKE_SEED`) come once, last,
    where some card has none of its own, unless the wake's own message already ends the
    turn's text with them (`wake_seed_follows`).

    Only the wake turn's own person's cards are touched: another person's approved card
    stays approved for their own wake.
    """
    from daimon.core.stores import host_call_cards as cards
    from daimon.core.turn_origin import current_execution_origin_id

    await sweep_stale_calls(runner.sessionmaker, now=runner.clock())
    origin_id = current_execution_origin_id.get()
    # Outside a lease-held turn there is no person or credential: run nothing, and leave
    # the cards for the sweep rather than guess whose they are.
    origin = None if origin_id is None else await _session_origin(runner, origin_id)
    if origin is None:
        return ""
    async with runner.sessionmaker() as session:
        rows = await cards.list_approved(
            session,
            tenant_id=runner.tenant_id,
            platform=runner.platform,
            thread_id=runner.thread_id,
            executing_agent_id=runner.executing_agent_id,
            requester_account_id=origin[0].account_id,
        )
    if not rows:
        return ""
    parts = ["Calls the person approved on a card ran before this message:"]
    generic = False
    for row in rows:
        parts.append(await _run_one(runner, row, origin))
        if (after := _own_after(row, runner.presentations)) is None:
            generic = True
        else:
            parts.append(after)
    return "\n\n".join((*parts, WAKE_SEED) if generic and not wake_seed_follows else parts)


async def _session_origin(
    runner: ConfirmedCallRunner, origin_id: uuid.UUID
) -> tuple[TurnOriginRow, str] | None:
    """This turn's origin and its session grant, binding the grant if none is bound yet."""
    from daimon.core.stores.turn_origins import bind_origin_session, get_live_origin

    async with runner.sessionmaker.begin() as session:
        origin = await get_live_origin(
            session,
            origin_id=origin_id,
            tenant_id=runner.tenant_id,
            platform=runner.platform,
            now=runner.clock(),
        )
        if origin is None or origin.thread_id != runner.thread_id:
            return None
        grant = origin.chat_session_id
        if grant is None:
            # Same grant the send-time runtime derives (`mcp_auth`); one bound later
            # replaces it, after these calls have spent their credentials.
            grant = str(origin_id)
            await bind_origin_session(session, origin_id=origin_id, chat_session_id=grant)
    return origin, grant


async def _run_one(
    runner: ConfirmedCallRunner, row: HostCallCardRow, origin: tuple[TurnOriginRow, str]
) -> str:
    import jwt as pyjwt
    from daimon.core.mcp_auth import internal_token_label, mint_agent_mcp_token
    from daimon.core.stores import host_call_cards as cards
    from daimon.core.stores.mcp_tokens import revoke_mcp_token
    from daimon.core.turn_origin import ExecutionFlags, current_execution_flags

    turn, grant = origin
    # The confirmed call is as held, sealed and Slack-bound as the turn that runs it.
    flags = current_execution_flags.get() or ExecutionFlags()
    jti = uuid.uuid4()
    async with runner.sessionmaker.begin() as session:
        minted = await mint_agent_mcp_token(
            session,
            account_id=turn.account_id,
            tenant_id=runner.tenant_id,
            agent_id=runner.executing_agent_id,
            label=internal_token_label(jti),
            secret=runner.secret,
            now=runner.clock(),
            ttl_days=CONFIRMED_CALL_TTL_S / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface="provider_turn",
            jti=jti,
            hold=flags.hold,
            slack_turn_context_id=flags.slack_turn_context_id,
            seal_ids=flags.seal_ids,
        )
    claims = pyjwt.decode(
        minted, runner.secret, algorithms=["HS256"], options={"verify_exp": False}
    )
    token = pyjwt.encode(
        {**claims, "chat_session_id": grant, "confirmed_call": str(row.id)},
        runner.secret,
        algorithm="HS256",
    )
    args = dict(row.reference.get("args", {}))
    if "origin_context_id" in args:
        args["origin_context_id"] = str(turn.id)
    call = runner.call_tool
    if row.reference.get("route") == ROUTE_CONNECTOR:
        key = row.reference.get("server_key")
        # A connector card runs through its relay, never Daimon's own server.
        call = (
            runner.call_connector(key)
            if runner.call_connector is not None and isinstance(key, str)
            else _not_relayed
        )
    try:
        await call(token, row.tool_name, args)
    except Exception:
        # The middleware records the tool's own outcome; this only covers a call that
        # never reached it (transport, refused credential).
        log.warning("host_call.call_failed", card_id=str(row.id), exc_info=True)
    finally:
        async with runner.sessionmaker.begin() as session:
            await revoke_mcp_token(session, jti=jti, now=runner.clock())
    async with runner.sessionmaker.begin() as session:
        await cards.fail_approved(session, card_id=row.id, outcome=NOT_RUN_TEXT)
        final = await cards.get_card(session, tenant_id=runner.tenant_id, card_id=row.id)
    status = final.status if final is not None else "failed"
    outcome = (final.outcome if final is not None else None) or NOT_RUN_TEXT
    log.info("host_call.executed", card_id=str(row.id), status=status)
    return _framed(row, status, outcome)


async def _not_relayed(_token: str, _name: str, _args: Mapping[str, object]) -> object:
    raise RuntimeError("connector relay unavailable")


def _framed(row: HostCallCardRow, status: str, outcome: str) -> str:
    return render_untrusted(
        outcome, source=f"tool:{row.tool_name}", tag="confirmed_call", attrs={"status": status}
    )


def mcp_call_tool(url: str) -> CallTool:
    """Call a tool on Daimon's own MCP server at `url` with a confirmed_call token."""
    from daimon.core.mcp_tool_call import mcp_tool_session
    from pydantic import JsonValue

    async def call(token: str, name: str, args: Mapping[str, object]) -> object:
        async with mcp_tool_session(url, token) as session:
            return await session.call_tool(name, cast("Mapping[str, JsonValue]", args))

    return call


@dataclass(frozen=True)
class CallWake:
    """A `confirmed_call` wake: the thread and agent it runs in, and the words it was
    queued with (`_wake_seed`)."""

    tenant_id: uuid.UUID
    platform: str
    thread_id: str
    target_ma_agent_id: str
    seed: str


def wake_prefix(
    sessionmaker: async_sessionmaker[AsyncSession], mcp: McpSettings, wake: CallWake
) -> SendOpening | None:
    """The opening hook of `wake`: its thread's approved calls, in its own lease. Its own
    message is `wake_message(wake.seed, hook)`."""
    runner = wake_runner(
        sessionmaker,
        mcp,
        tenant_id=wake.tenant_id,
        platform=wake.platform,
        thread_id=wake.thread_id,
        target_ma_agent_id=wake.target_ma_agent_id,
    )
    return None if runner is None else confirmed_call_prefix(runner, wake.seed)


def wake_runner(
    sessionmaker: async_sessionmaker[AsyncSession],
    mcp: McpSettings,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    target_ma_agent_id: str,
) -> ConfirmedCallRunner | None:
    """The runner `wake_prefix` runs a wake's approved calls with, over Daimon's own server."""
    from daimon.core.connector_relay import relay_url
    from daimon.core.ma_identity import derive_agent_uuid

    if mcp.public_url is None or mcp.jwt_secret is None:
        # The gate never posts a card without its server, so nothing can be approved.
        return None
    return ConfirmedCallRunner(
        sessionmaker=sessionmaker,
        secret=mcp.jwt_secret.get_secret_value().encode(),
        tenant_id=tenant_id,
        platform=platform,
        thread_id=thread_id,
        executing_agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=target_ma_agent_id),
        call_tool=mcp_call_tool(str(mcp.public_url)),
        clock=lambda: dt.datetime.now(dt.UTC),
        call_connector=lambda key: mcp_call_tool(relay_url(str(mcp.public_url), key)),
    )
