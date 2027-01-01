"""What runs later: make it (`schedule`), and see and manage it (`schedules`).

Both tools are fronts on the older tools' internals, so every check those make still
holds: a routine goes through `routine_service` as `create_routine`, `update_routine`,
`run_routine` and `delete_routine` take it, a reminder is a timer as `create_timer`,
`list_timers` and `cancel_timer` make, list and cancel it, and a watch is listed, shown
and paused as `list_watches`, `show_watch` and `pause_watch` do. Each call is checked as
the older tool it resolves to (`candidate_old_names`): its capability, and in a workflow
step whether it changes automation. Nothing here waits for a card: making, changing,
resuming and removing a watch stay with the watch tools.
"""

from __future__ import annotations

import re
import uuid
from dataclasses import dataclass
from typing import Annotated, Final, Literal

import discord
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.capability_gate import capability_refusal
from daimon.adapters.mcp.middleware.mcp_identity import HELD_DENIAL_REASON
from daimon.adapters.mcp.middleware.tool_rule_backstop import (
    DENIAL_REASON as RULE_DENIAL_REASON,
)
from daimon.adapters.mcp.middleware.tool_rule_backstop import tool_rule_refusal
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import (
    get_session_turn_origin,
    get_verified_origin,
)
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._private_argument import private_boolean
from daimon.adapters.mcp.tools._private_job_words import by_provider
from daimon.adapters.mcp.tools._rule_view import load_isolation_view
from daimon.adapters.mcp.tools.channels import resolve_place
from daimon.adapters.mcp.tools.discord._client import (
    _require_bot_token,  # pyright: ignore[reportPrivateUsage]
    rest_client,
)
from daimon.adapters.mcp.tools.own_tool_texts import (
    SCHEDULE_INPUTS,
    SCHEDULE_TEXT,
    SCHEDULES_INPUTS,
    SCHEDULES_TEXT,
)
from daimon.adapters.mcp.tools.routine_run import (
    RoutineRunQueued,
    _run_routine_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.routines import (
    RoutineView,
    _caller,  # pyright: ignore[reportPrivateUsage]
    _create_routine_impl,  # pyright: ignore[reportPrivateUsage]
    _delete_routine_impl,  # pyright: ignore[reportPrivateUsage]
    _get_routine_impl,  # pyright: ignore[reportPrivateUsage]
    _list_routines_impl,  # pyright: ignore[reportPrivateUsage]
    _update_routine_impl,  # pyright: ignore[reportPrivateUsage]
    _viewed,  # pyright: ignore[reportPrivateUsage]
    _views,  # pyright: ignore[reportPrivateUsage]
    saved_view,
)
from daimon.adapters.mcp.tools.setup_target import refuse_helper, require_turn_origin
from daimon.adapters.mcp.tools.timers import (
    Timer,
    _cancel_timer_impl,  # pyright: ignore[reportPrivateUsage]
    _create_timer_impl,  # pyright: ignore[reportPrivateUsage]
    _inside_hold,  # pyright: ignore[reportPrivateUsage]
    _list_timers_impl,  # pyright: ignore[reportPrivateUsage]
    visible_timers,
)
from daimon.adapters.mcp.tools.watches import (
    WatchListEntry,
    WatchSummary,
    fresh_admin,
    list_watches_impl,
    manage_watch_impl,
)
from daimon.core import routine_service
from daimon.core.access_policy import place_thread_id
from daimon.core.admin_actions import DelegatedAction
from daimon.core.continuity import timers
from daimon.core.own_tools import candidate_old_names
from daimon.core.routine_delivery import destination_shape_error
from daimon.core.security_audit import capture_decision, record_denial
from daimon.core.stores import routines as routines_store
from daimon.core.stores import watches as watches_store
from daimon.core.stores.direct_messages import DM_SCOPE_PREFIX
from daimon.core.stores.domain import (
    CatchUpPolicy,
    RoutineDestinationKind,
    RoutineRow,
    TaskContinuationRow,
    TurnOriginRow,
)
from daimon.core.workflows.agent_step import AUTOMATION_REFUSAL, changes_automation
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.tools.base import Tool
from pydantic import BaseModel, BeforeValidator, Field, SerializeAsAny

Action = Literal["list", "show", "change", "pause", "resume", "run", "remove"]
Kind = Literal["routine", "reminder", "watch"]

_HELD: Final = (
    "This conversation is limited to its own channel, so only its reminders can be used "
    "here. Tell the person it can't be done from this conversation. Nothing was changed."
)
_NOT_BACK: Final = (
    "It is removed and will not run again. Its approvals and history do not come back; "
    "`remake` is what schedule takes to make it again."
)
_REMOVED_UNSEEN: Final = (
    "It is removed and will not fire. Its text is not shown: it is someone else's, or was "
    "set where this conversation can't see it."
)
_REMINDER_ONLY: Final = (
    "A reminder can only be shown or removed. Remove it and make a new one with schedule. "
    "Nothing was changed."
)
#: What each kind cannot do here, and what does it instead.
_NOT_FOR: Final[dict[tuple[Kind, Action], str]] = {
    ("reminder", "change"): _REMINDER_ONLY,
    ("reminder", "pause"): _REMINDER_ONLY,
    ("reminder", "resume"): _REMINDER_ONLY,
    ("reminder", "run"): _REMINDER_ONLY,
    ("watch", "change"): (
        "Changing a watch asks the person, so use preview_watch_edit and then update_watch. "
        "Nothing was changed."
    ),
    ("watch", "resume"): (
        "Resuming a watch asks the person, so use resume_watch. Nothing was changed."
    ),
    ("watch", "run"): (
        "A watch runs when what it watches changes; it can't be run now. Nothing was changed."
    ),
    ("watch", "remove"): "To remove a watch use delete_watch. Nothing was changed.",
}
#: The flat fields `set` takes, each one of `update_routine`'s inputs.
_SET_FIELDS: Final = ("do", "every", "timezone", "deliver", "catch_up", "agent", "private")
_CATCH_UP: Final[tuple[CatchUpPolicy, ...]] = ("skip", "run-once")
#: Words that say nothing about which routine or reminder is meant.
_FILLER: Final = frozenset(
    {"a", "an", "the", "my", "our", "your", "this", "that", "to", "of", "for", "on", "in"}
    | {"at", "and", "one", "routine", "reminder", "schedule"}
)
_LISTED_CANDIDATES: Final = 20


class Scheduled(BaseModel):
    """One routine, reminder or watch, as the older tool for its kind shows it."""

    kind: Kind
    id: str
    routine: RoutineView | None = None
    reminder: Timer | None = None
    watch: WatchListEntry | WatchSummary | None = None


class ScheduleList(BaseModel):
    items: list[Scheduled]
    notes: list[str] = []


class Changed(BaseModel):
    """The fields a change named, before and after it."""

    before: dict[str, str | bool | None]
    after: dict[str, str | bool | None]
    routine: SerializeAsAny[RoutineView]


class Removed(BaseModel):
    kind: Literal["routine", "reminder"]
    id: str
    remake: dict[str, str | bool]
    owner: str | None
    note: str = _NOT_BACK


def _held(auth: AuthIdentity) -> bool:
    """A held credential or a principal marked foreign: narrowed to the held allowlist."""
    return auth.hold is not None or auth.foreign_home_id is not None


def _held_refusal() -> ToolError:
    """A part a held turn may not reach, audited as the held allowlist audits a tool."""
    record_denial(HELD_DENIAL_REASON)
    return ToolError(_HELD)


async def _part_off(
    runtime: McpRuntime, auth: AuthIdentity, old: str, origin_context_id: str | None
) -> tuple[str, str] | None:
    """Why the older tool `old` is refused here, with its audit reason: its capability is
    Off, or the agent has a deny rule on it. None when it may run. Nothing is recorded
    here, so a part only left out of an answer does not mark the call refused."""
    with capture_decision() as decision:
        refusal = await capability_refusal(runtime, auth, old, origin_context_id)
    if refusal is not None:
        return refusal, decision.reason or "capability_off"
    public_url = runtime.settings.mcp.public_url
    denied = await tool_rule_refusal(
        runtime.session_factory,
        identity=auth,
        tool_name=old,
        policy=runtime.settings.tool_safety,
        public_url=None if public_url is None else str(public_url),
    )
    return None if denied is None else (denied, RULE_DENIAL_REASON)


def _refused(off: tuple[str, str]) -> ToolError:
    record_denial(off[1])
    return ToolError(off[0])


async def _refuse_part(
    runtime: McpRuntime, auth: AuthIdentity, tool: str, old: str, origin_context_id: str | None
) -> None:
    """Refuse the part a call resolved to, as its older tool is refused: its capability
    is Off here, a deny rule names it, or a workflow step would change automation with it."""
    off = await _part_off(runtime, auth, old, origin_context_id)
    if off is not None:
        raise _refused(off)
    if auth.workflow_run_id is not None and changes_automation(old, None):
        raise ToolError(f"Refused {tool}: {AUTOMATION_REFUSAL} Nothing was changed.")


# --- schedule --------------------------------------------------------------------------


async def _schedule_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    do: str,
    at: str | None = None,
    every: str | None = None,
    timezone: str | None = None,
    deliver: str | None = None,
    catch_up: CatchUpPolicy | None = None,
    agent: str | None = None,
    origin_context_id: str | None = None,
    private: bool = False,
) -> Timer | RoutineView:
    if (at is None) == (every is None):
        raise ToolError(
            "Give exactly one of `at` (one time) or `every` (a repeating schedule). "
            "Nothing was saved."
        )
    if auth.workflow_run_id is not None and changes_automation(
        "schedule", {"at": at, "every": every}
    ):
        raise ToolError(f"Refused schedule: {AUTOMATION_REFUSAL} Nothing was saved.")
    old = "create_timer" if at is not None else "create_routine"
    await _refuse_part(runtime, auth, "schedule", old, origin_context_id)
    if at is not None:
        if private:
            raise ToolError("A private job repeats; a one-time reminder cannot be private.")
        return await _reminder(runtime, auth, do, at, deliver, agent, origin_context_id)
    assert every is not None
    if _held(auth):
        raise _held_refusal()
    if not timezone:
        raise ToolError(
            "`every` needs `timezone`, an IANA name such as Europe/Berlin. Nothing was saved."
        )
    origin = await get_verified_origin(runtime, auth, origin_context_id)
    requested_delivery = deliver if deliver is not None else "dm" if private else "here"
    kind, destination_id = await _deliver_place(runtime, auth, requested_delivery, origin)
    agent_name = agent or (origin.responder_name if origin is not None else None)
    if not agent_name:
        raise ToolError(
            "Pass this reply's origin_context_id, or name the agent in `agent`. Nothing was saved."
        )
    row = await _create_routine_impl(
        runtime,
        auth,
        agent_name=agent_name,
        cron_expr=every,
        timezone=timezone,
        trigger_message=do,
        catch_up_policy=catch_up or "skip",
        destination_kind=kind,
        destination_id=destination_id,
        origin_context_id=origin_context_id,
        private=private,
    )
    return await saved_view(runtime, auth, row)


async def _reminder(
    runtime: McpRuntime,
    auth: AuthIdentity,
    do: str,
    at: str,
    deliver: str | None,
    agent: str | None,
    origin_context_id: str | None,
) -> Timer:
    """A one-time reminder: a timer in this conversation, as `create_timer` sets it."""
    if deliver is not None and deliver.strip().lower() != "here":
        raise ToolError(
            "A one-time reminder always fires here, in this conversation. To deliver "
            "somewhere else, make a routine with `every`. Nothing was saved."
        )
    if agent is not None:
        origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
        if agent != origin.responder_name:
            raise ToolError(
                f"A reminder comes back to the agent in this conversation, "
                f"{origin.responder_name}. Nothing was saved."
            )
    return await _create_timer_impl(
        runtime, auth, origin_context_id=origin_context_id or "", fire_at=at, note=do
    )


_DM_HERE: Final = (
    "A routine can't deliver to this direct message. Give `deliver` a channel or thread. "
    "Nothing was saved."
)


def _here(platform: str | None, origin: TurnOriginRow) -> tuple[RoutineDestinationKind, str | None]:
    """This conversation as a routine destination: its thread, its channel, or the
    owner's Discord DM."""
    thread = place_thread_id(origin.thread_id)
    if thread is not None and thread.startswith(DM_SCOPE_PREFIX):
        return "dm", None
    channel = origin.parent_channel_id
    if platform in ("slack", "teams") and channel.startswith(("D", "a:")):
        raise ToolError(_DM_HERE)
    if thread is None or thread == channel:
        return "channel", channel
    # A Slack thread is `<channel>:<ts>`; a Discord thread and a Teams thread name themselves.
    return "thread", (f"{channel}:{thread}" if platform == "slack" else thread)


async def _deliver_place(
    runtime: McpRuntime, auth: AuthIdentity, deliver: str, origin: TurnOriginRow | None
) -> tuple[RoutineDestinationKind, str | None]:
    """Where `deliver` says a routine's result goes, as `create_routine` takes it."""
    word = deliver.strip()
    if word.lower() == "here":
        if origin is None:
            raise ToolError(
                "Pass this reply's origin_context_id so the routine delivers here, or say "
                "where in `deliver`. Nothing was saved."
            )
        return _here(auth.platform, origin)
    if word.lower() == "dm":
        return "dm", None
    return await _place(runtime, auth, word)


async def _place(
    runtime: McpRuntime, auth: AuthIdentity, place: str
) -> tuple[RoutineDestinationKind, str]:
    """A channel or thread named by its name, id or link, in the platform's shape.
    A name or link goes through the resolver `post` uses for `to` (`resolve_place`).
    Discord ids are numbers for both, so the platform says which it is.
    """
    platform = auth.platform or ""
    shapes: tuple[RoutineDestinationKind, ...] = ("thread", "channel")

    def fitting(candidate: str) -> list[RoutineDestinationKind]:
        return [
            kind for kind in shapes if destination_shape_error(platform, kind, candidate) is None
        ]

    fits = fitting(place)
    if not fits:
        place = (await resolve_place(runtime, auth, place)).id
        fits = fitting(place)
    if platform == "discord" and fits:
        return await _discord_kind(runtime, place), place
    if fits:
        return fits[0], place
    raise ToolError(
        f"Give the channel or thread in `deliver` by its name, id or link; {place!r} is not "
        "one a routine can deliver to. Nothing was saved."
    )


async def _discord_kind(runtime: McpRuntime, place_id: str) -> RoutineDestinationKind:
    async with rest_client(_require_bot_token(runtime)) as client:
        try:
            channel = await client.fetch_channel(int(place_id))
        except (discord.NotFound, discord.Forbidden) as err:
            raise ToolError(
                f"Daimon can't see {place_id} in this server; check the id. Nothing was saved."
            ) from err
    return "thread" if isinstance(channel, discord.Thread) else "channel"


# --- schedules -------------------------------------------------------------------------


@dataclass(frozen=True)
class _Target:
    kind: Kind
    id: uuid.UUID


@dataclass(frozen=True)
class _Named(_Target):
    """A routine or reminder with the text the list shows, which a few words match."""

    what: str


async def _schedules_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    action: Action,
    id: str | None = None,
    changes: dict[str, object] | None = None,
    scope: Literal["mine", "all"] | None = None,
    kind: Kind | None = None,
) -> ScheduleList | Scheduled | Changed | Removed | RoutineRunQueued:
    arguments: dict[str, object] = {"action": action, "kind": kind}
    if auth.workflow_run_id is not None and changes_automation("schedules", arguments):
        raise ToolError(f"Refused schedules: {AUTOMATION_REFUSAL} Nothing was changed.")
    if action == "list":
        return await _list(runtime, auth, scope=scope or "mine", kind=kind)
    if not id or not id.strip():
        raise ToolError(
            "Name it in `id`: an id from the list, or a few words of what it does. "
            "Nothing was changed."
        )
    target = await _resolve(runtime, auth, id.strip(), kind)
    if (target.kind, action) in _NOT_FOR:
        raise ToolError(_NOT_FOR[(target.kind, action)])
    if _held(auth) and target.kind != "reminder":
        raise _held_refusal()
    [old] = candidate_old_names("schedules", {"action": action, "kind": target.kind})
    await _refuse_part(runtime, auth, "schedules", old, None)
    if target.kind == "watch":
        watch = await manage_watch_impl(
            runtime, auth, watch_id=str(target.id), action="pause" if action == "pause" else "show"
        )
        return Scheduled(kind="watch", id=str(target.id), watch=watch)
    if target.kind == "reminder":
        if action == "remove":
            return await _remove_reminder(runtime, auth, target.id)
        return await _show_reminder(runtime, auth, target.id)
    return await _routine_action(runtime, auth, action, target.id, changes)


async def _routine_action(
    runtime: McpRuntime,
    auth: AuthIdentity,
    action: Action,
    routine_id: uuid.UUID,
    changes: dict[str, object] | None,
) -> Scheduled | Changed | Removed | RoutineRunQueued:
    if action == "run":
        return await _run_routine_impl(runtime, auth, routine_id)
    if action == "change":
        return await _change(runtime, auth, routine_id, changes)
    if action == "remove":
        row = await _get_routine_impl(runtime, auth, routine_id=routine_id)
        await _delete_routine_impl(runtime, auth, routine_id=routine_id)
        return Removed(
            kind="routine",
            id=str(row.id),
            remake={
                k: v for k, v in _fields(row).items() if v is not None and (k != "private" or v)
            },
            owner=row.created_by_user_id,
        )
    if action in ("pause", "resume"):
        row = await _update_routine_impl(
            runtime, auth, routine_id=routine_id, enabled=action == "resume"
        )
    else:
        row = await _get_routine_impl(runtime, auth, routine_id=routine_id)
    return Scheduled(kind="routine", id=str(row.id), routine=await _viewed(runtime, auth, row))


def _deliver_of(row: RoutineRow) -> str | None:
    if row.destination_kind is None:
        return None
    return "dm" if row.destination_kind == "dm" else row.destination_id


def _fields(row: RoutineRow) -> dict[str, str | bool | None]:
    """A routine as schedule's inputs name it."""
    return {
        "do": row.trigger_message,
        "every": row.cron_expr,
        "timezone": row.timezone,
        "deliver": _deliver_of(row),
        "catch_up": row.catch_up_policy,
        "agent": row.agent_name,
        "private": row.private,
    }


async def _change(
    runtime: McpRuntime,
    auth: AuthIdentity,
    routine_id: uuid.UUID,
    changes: dict[str, object] | None,
) -> Changed:
    """`update_routine` with the flat fields of `set`; the others stay as they are."""
    if not changes:
        raise ToolError(
            'Give `set` with only the fields to change, flat, e.g. {"every": "0 10 * * 1"}. '
            "Nothing was changed."
        )
    fields = ", ".join(_SET_FIELDS)
    for name, value in changes.items():
        if name not in _SET_FIELDS:
            raise ToolError(
                f"`set` takes {fields}, flat and by name; {name!r} is not one of them. "
                "Nothing was changed."
            )
        if name == "private":
            if type(value) is not bool:
                raise ToolError("`private` in `set` is true or false. Nothing was changed.")
            continue
        if not isinstance(value, str):
            raise ToolError(
                f"Each field in `set` is text, flat: {name} is not. Nothing was changed."
            )
    given: dict[str, str] = {
        name: str(value) for name, value in changes.items() if name != "private"
    }
    catch_up: CatchUpPolicy | None = None
    if "catch_up" in given:
        if given["catch_up"] not in _CATCH_UP:
            raise ToolError("`catch_up` is skip or run-once. Nothing was changed.")
        catch_up = "run-once" if given["catch_up"] == "run-once" else "skip"
    before = await _get_routine_impl(runtime, auth, routine_id=routine_id)
    kind: RoutineDestinationKind | None = None
    destination_id: str | None = None
    if "deliver" in given:
        here = given["deliver"].strip().lower() == "here"
        origin = await get_session_turn_origin(runtime, auth) if here else None
        kind, destination_id = await _deliver_place(runtime, auth, given["deliver"], origin)
    private_change = changes.get("private")
    row = await _update_routine_impl(
        runtime,
        auth,
        routine_id=routine_id,
        agent_name=given.get("agent"),
        cron_expr=given.get("every"),
        timezone=given.get("timezone"),
        trigger_message=given.get("do"),
        catch_up_policy=catch_up,
        destination_kind=kind,
        destination_id=destination_id,
        private=private_change if isinstance(private_change, bool) else None,
    )
    old, new = _fields(before), _fields(row)
    return Changed(
        before={name: old[name] for name in changes},
        after={name: new[name] for name in changes},
        routine=await saved_view(runtime, auth, row),
    )


def _unknown(ref: object) -> str:
    """What an unknown id and one the caller may not see both answer, so a probe learns
    nothing about other people's routines, reminders and watches."""
    return (
        f"Nothing you can see here has the id {ref}. List yours with action list. "
        "Nothing was changed."
    )


async def _show_reminder(runtime: McpRuntime, auth: AuthIdentity, timer_id: uuid.UUID) -> Scheduled:
    """As `list_timers` lists it: the caller's own, seen from where they stand."""
    for timer in await _list_timers_impl(runtime, auth):
        if timer.timer_id == str(timer_id):
            return Scheduled(kind="reminder", id=timer.timer_id, reminder=timer)
    raise ToolError(_unknown(timer_id))


async def _remove_reminder(runtime: McpRuntime, auth: AuthIdentity, timer_id: uuid.UUID) -> Removed:
    """`cancel_timer`, removing what it removes. What the reminder was comes back only
    when the caller may read it, as `list_timers` would show it to them."""
    row = await _removable_timer(runtime, auth, timer_id)
    if row is None:
        raise ToolError(_unknown(timer_id))
    readable = row.requester_account_id == auth.account_id and bool(
        await visible_timers(runtime, auth, [row])
    )
    await _cancel_timer_impl(runtime, auth, timer_id=str(timer_id))
    if not readable:
        return Removed(
            kind="reminder", id=str(timer_id), remake={}, owner=None, note=_REMOVED_UNSEEN
        )
    assert row.available_at is not None and row.requested_work is not None
    return Removed(
        kind="reminder",
        id=str(timer_id),
        remake={"do": row.requested_work, "at": row.available_at.isoformat()},
        owner=row.requester_external_user_id,
    )


# --- naming and listing ----------------------------------------------------------------


async def _resolve(runtime: McpRuntime, auth: AuthIdentity, ref: str, kind: Kind | None) -> _Target:
    """What `ref` names: an id from the list, or a few words of a routine or reminder.

    `kind`, when given, must be what it is: rules and settings were checked for that kind.
    """
    try:
        named = uuid.UUID(ref)
    except ValueError:
        named = None
    target = (
        await _by_id(runtime, auth, named)
        if named is not None
        else await _by_words(runtime, auth, ref, kind)
    )
    if kind is not None and target.kind != kind:
        raise ToolError(f"{ref} is a {target.kind}, not a {kind}. Nothing was changed.")
    return target


async def _by_id(runtime: McpRuntime, auth: AuthIdentity, named: uuid.UUID) -> _Target:
    """What an id names, among what the caller may see: a routine as `get_routine` reads
    it, a reminder as `list_timers` shows it, a watch its owner's or a checked admin's."""
    held = _held(auth)
    async with runtime.session_factory() as session:
        routine = (
            None
            if held
            else await routines_store.get_routine(session, named, tenant_id=auth.tenant_id)
        )
        # A routine moved to Workflows is answered by the routine service, as get_routine does.
        moved = (
            routine is None
            and not held
            and bool(
                await routines_store.migrated_workflows(session, [named], tenant_id=auth.tenant_id)
            )
        )
        watch = (
            None
            if held or auth.platform != "discord"
            else await watches_store.get_watch(session, named)
        )
    if moved or (
        routine is not None
        and routine_service.may_read(_caller(auth), routine)
        and routine_service.sees_routine(await load_isolation_view(runtime, auth), routine)
    ):
        return _Target("routine", named)
    if await _removable_timer(runtime, auth, named) is not None:
        return _Target("reminder", named)
    if (
        watch is not None
        and watch.tenant_id == auth.tenant_id
        and (watch.owner_account_id == auth.account_id or await fresh_admin(runtime, auth))
    ):
        return _Target("watch", named)
    raise ToolError(_unknown(named))


async def _removable_timer(
    runtime: McpRuntime, auth: AuthIdentity, timer_id: uuid.UUID
) -> TaskContinuationRow | None:
    """The pending timer `cancel_timer` cancels for this caller: theirs, or anyone's for an
    admin, inside a held turn's channel. Showing it needs more (`_show_reminder`)."""
    row = await timers.find_timer(
        runtime.session_factory,
        tenant_id=auth.tenant_id,
        timer_id=timer_id,
        account_id=auth.account_id,
        is_admin=auth.admin_for(DelegatedAction.ROUTINES),
    )
    return row if row is not None and _inside_hold(auth, row) else None


def _words(text: str) -> list[str]:
    return re.findall(r"[a-z0-9]+", text.lower())


def _matches(query: str, text: str) -> bool:
    wanted = [word for word in _words(query) if word not in _FILLER]
    have = " ".join(_words(text))
    return bool(wanted) and all(word in have for word in wanted)


async def _by_words(
    runtime: McpRuntime, auth: AuthIdentity, ref: str, kind: Kind | None
) -> _Target:
    """The one routine or reminder of the caller's whose text the words match."""
    if kind == "watch":
        raise ToolError("Name a watch by its id from the list. Nothing was changed.")
    candidates: list[_Named] = []
    # Words search what the list shows, so a part the list leaves out is not searched.
    searched: dict[str, bool] = {
        old: kind in (None, part) and await _part_off(runtime, auth, old, None) is None
        for old, part in (("list_routines", "routine"), ("list_timers", "reminder"))
    }
    if not _held(auth) and searched["list_routines"]:
        user = _caller(auth).user_id
        candidates += [
            _Named("routine", row.id, " ".join(filter(None, (row.name, row.trigger_message))))
            for row in await _list_routines_impl(runtime, auth)
            if user is not None and row.created_by_user_id == user
        ]
    if searched["list_timers"]:
        candidates += [
            _Named("reminder", uuid.UUID(timer.timer_id), timer.note)
            for timer in await _list_timers_impl(runtime, auth)
        ]
    found = [named for named in candidates if _matches(ref, named.what)]
    if len(found) == 1:
        return _Target(found[0].kind, found[0].id)
    shown = found or candidates
    lines = "\n".join(
        f"- {named.kind} {named.id}: {named.what[:80]}" for named in shown[:_LISTED_CANDIDATES]
    )
    if found:
        lead = f"{len(found)} match {ref!r}; name one by its id"
    elif candidates:
        lead = f"Nothing of yours matches {ref!r}. Yours"
    else:
        raise ToolError(f"Nothing of yours matches {ref!r}. Nothing was changed.")
    raise ToolError(f"{lead}:\n{lines}\nNothing was changed.")


async def _list(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    scope: Literal["mine", "all"],
    kind: Kind | None,
) -> ScheduleList:
    """The caller's routines, reminders and watches; with `scope` all, an admin's view of
    each kind that has one."""
    held = _held(auth)
    if held and kind not in (None, "reminder"):
        raise _held_refusal()
    if scope == "all" and not auth.admin_for(DelegatedAction.ROUTINES):
        raise ToolError("Only an admin can list everyone's. Ask an admin or an owner.")
    items: list[Scheduled] = []
    notes: list[str] = []

    async def off(old: str, part: Kind) -> bool:
        found = await _part_off(runtime, auth, old, None)
        if found is not None and kind == part:
            raise _refused(found)
        if found is not None:
            notes.append(found[0])
        return found is not None

    if not held and kind in (None, "routine") and not await off("list_routines", "routine"):
        user = _caller(auth).user_id
        rows = [
            row
            for row in await _list_routines_impl(runtime, auth)
            if scope == "all" or (user is not None and row.created_by_user_id == user)
        ]
        items += [
            Scheduled(kind="routine", id=str(view.id), routine=view)
            for view in await _views(runtime, auth, rows)
        ]
    if kind in (None, "reminder") and not await off("list_timers", "reminder"):
        items += [
            Scheduled(kind="reminder", id=timer.timer_id, reminder=timer)
            for timer in await _list_timers_impl(runtime, auth)
        ]
        if scope == "all":
            notes.append("Reminders list only for the person who set them: these are yours.")
    watches = not held and kind in (None, "watch")
    if watches and auth.platform != "discord":
        if kind == "watch":
            notes.append("Watches aren't available here.")
    elif watches and not await off("list_watches", "watch"):
        watch_scope = scope
        if scope == "all" and not await fresh_admin(runtime, auth):
            notes.append("Every owner's watches need an admin checked just now; these are yours.")
            watch_scope = "mine"
        items += [
            Scheduled(kind="watch", id=str(entry.watch_id), watch=entry)
            for entry in await list_watches_impl(runtime, auth, scope=watch_scope)
        ]
    return ScheduleList(items=items, notes=notes)


def register_schedule_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    async def schedule(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        do: Annotated[str, Field(description=SCHEDULE_INPUTS["do"])],
        at: Annotated[str | None, Field(description=SCHEDULE_INPUTS["at"])] = None,
        every: Annotated[str | None, Field(description=SCHEDULE_INPUTS["every"])] = None,
        timezone: Annotated[str | None, Field(description=SCHEDULE_INPUTS["timezone"])] = None,
        deliver: Annotated[str | None, Field(description=SCHEDULE_INPUTS["deliver"])] = None,
        catch_up: Annotated[
            CatchUpPolicy | None, Field(description=SCHEDULE_INPUTS["catch_up"])
        ] = None,
        agent: Annotated[str | None, Field(description=SCHEDULE_INPUTS["agent"])] = None,
        private: Annotated[
            bool, BeforeValidator(private_boolean), Field(description=SCHEDULE_INPUTS["private"])
        ] = False,
        origin_context_id: Annotated[
            str | None, Field(description=SCHEDULE_INPUTS["origin_context_id"])
        ] = None,
    ) -> Timer | RoutineView:
        return await _schedule_impl(
            runtime,
            await _auth(ctx),
            do=do,
            at=at,
            every=every,
            timezone=timezone,
            deliver=deliver,
            catch_up=catch_up,
            agent=agent,
            private=private,
            origin_context_id=origin_context_id,
        )

    async def schedules(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        action: Annotated[Action, Field(description=SCHEDULES_INPUTS["action"])],
        id: Annotated[str | None, Field(description=SCHEDULES_INPUTS["id"])] = None,
        set: Annotated[dict[str, object] | None, Field(description=SCHEDULES_INPUTS["set"])] = None,
        scope: Annotated[
            Literal["mine", "all"] | None, Field(description=SCHEDULES_INPUTS["scope"])
        ] = None,
        kind: Annotated[Kind | None, Field(description=SCHEDULES_INPUTS["kind"])] = None,
    ) -> ScheduleList | Scheduled | Changed | Removed | RoutineRunQueued:
        return await _schedules_impl(
            runtime,
            await _auth(ctx),
            action=action,
            id=id,
            changes=set,
            scope=scope,
            kind=kind,
        )

    for run, text in ((schedule, SCHEDULE_TEXT), (schedules, SCHEDULES_TEXT)):
        mcp.add_tool(by_provider(Tool.from_function(run, description=text), runtime.settings))


__all__ = ["register_schedule_tools"]
