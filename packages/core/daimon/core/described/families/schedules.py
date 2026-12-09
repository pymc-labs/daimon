"""The tools `daimon.adapters.mcp.tools.schedules` registers."""

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "schedule",
        "schedules",
    }
)
"""Every tool of this family, as the built servers register them."""


_SCHEDULE_REPLACES: Final = frozenset({"create_routine", "create_timer"})
_SCHEDULES_REPLACES: Final = frozenset(
    {
        "get_routine",
        "list_routines",
        "update_routine",
        "run_routine",
        "delete_routine",
        "list_watches",
        "show_watch",
        "pause_watch",
        "list_timers",
        "cancel_timer",
    }
)

#: Per `schedules` action, the older tools it can stand for, by kind of thing scheduled.
_SCHEDULES_OLD: Final[Mapping[object, Mapping[str, str]]] = MappingProxyType(
    {
        "list": {"routine": "list_routines", "reminder": "list_timers", "watch": "list_watches"},
        "show": {"routine": "get_routine", "reminder": "list_timers", "watch": "show_watch"},
        "change": {"routine": "update_routine"},
        "pause": {"routine": "update_routine", "watch": "pause_watch"},
        "resume": {"routine": "update_routine"},
        "run": {"routine": "run_routine"},
        "remove": {"routine": "delete_routine", "reminder": "cancel_timer"},
    }
)

#: Per `schedules` action, the part it is: `_schedules_impl` reads, changes, runs or
#: removes by `action`, whatever the kind.
_SCHEDULES_PART: Final[Mapping[object, str]] = MappingProxyType(
    {
        "list": "look",
        "show": "look",
        "change": "change",
        "pause": "change",
        "resume": "change",
        "run": "run",
        "remove": "remove",
    }
)

_ROUTINE: Final = OpDecl("write", "schedule_routine", NOT_UNDOABLE, destination="target")
_REMINDER: Final = OpDecl("write", "schedule_reminder", NOT_UNDOABLE, destination="target")

_LOOK: Final = OpDecl("read", "schedules_look")
_CHANGE: Final = OpDecl("write", "schedules_change", NOT_UNDOABLE, destination="target")
_RUN: Final = OpDecl("write", "schedules_run", NOT_UNDOABLE, destination="target")
_REMOVE: Final = OpDecl("write", "schedules_remove", NOT_UNDOABLE, destination="target")


def _schedule_part(args: Args) -> str:
    """`_schedule_impl` makes a routine with `every` and a reminder with `at` (it refuses
    both or neither); neither cannot tell, so the routine, which repeats and can deliver
    elsewhere."""
    if args.get("every") is not None:
        return "routine"
    if args.get("at") is not None:
        return "reminder"
    return "routine"


def _schedule_old_names(args: Args) -> frozenset[str]:
    """`create_routine` with `every`, `create_timer` with `at`; with neither, either."""
    if args.get("every") is not None:
        return frozenset({"create_routine"})
    if args.get("at") is not None:
        return frozenset({"create_timer"})
    return _SCHEDULE_REPLACES


def _schedules_part(args: Args) -> str:
    """The part `action` names; no known action, or one that is not text, cannot tell, so
    `change`, the first of its strictest parts."""
    action = args.get("action")
    return _SCHEDULES_PART.get(action, "change") if isinstance(action, str) else "change"


def _schedules_old_names(args: Args) -> frozenset[str]:
    """The older tool the `action` and `kind` name (`_SCHEDULES_OLD`); with no `kind`, or
    one the action does not take, every kind's for that action; with no known `action`,
    any of them."""
    by_kind = _SCHEDULES_OLD.get(args.get("action"))
    if by_kind is None:
        return _SCHEDULES_REPLACES
    kind = args.get("kind")
    if isinstance(kind, str) and kind in by_kind:
        return frozenset({by_kind[kind]})
    return frozenset(by_kind.values())


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_schedule_impl` -> `_create_routine_impl` (tools/routines.py) or `_create_timer_impl`
    # (tools/timers.py).
    Described(
        tool=ToolDecl(
            "schedule",
            "Set up a routine that repeats, or a one-time reminder in this conversation.",
            _ROUTINE,
        ),
        family="schedules",
        today=Today(sealed_exempt="scheduled"),
        parts=(Part("routine", _ROUTINE), Part("reminder", _REMINDER)),
        pick=_schedule_part,
        old_names=_schedule_old_names,
        samples=(
            {"do": "Post the sales summary", "every": "0 9 * * 1", "timezone": "Europe/Berlin"},
            {"do": "Check the build", "at": "2026-12-09T09:00:00+08:00"},
            {"do": "Check the build", "at": "2026-12-09T09:00:00+08:00", "every": "0 9 * * 1"},
            {"do": "Check the build"},
            {},
        ),
        own_set="new",
        replaces=_SCHEDULE_REPLACES,
    ),
    # `_schedules_impl`: list and show read; change, pause and resume go to
    # `_update_routine_impl` or `manage_watch_impl` (pause); run to `_run_routine_impl`;
    # remove to `_delete_routine_impl` or `_cancel_timer_impl`.
    Described(
        tool=ToolDecl(
            "schedules",
            "See, change, run or remove your routines, reminders and watches.",
            _CHANGE,
        ),
        family="schedules",
        today=Today(sealed_exempt="scheduled"),
        parts=(
            Part("look", _LOOK),
            Part("change", _CHANGE),
            Part("run", _RUN),
            Part("remove", _REMOVE),
        ),
        pick=_schedules_part,
        old_names=_schedules_old_names,
        samples=(
            {"action": "list"},
            {"action": "list", "kind": "routine"},
            {"action": "list", "kind": "reminder"},
            {"action": "list", "kind": "watch"},
            {"action": "show", "id": "weekly sales"},
            {"action": "show", "id": "weekly sales", "kind": "watch"},
            {"action": "change", "id": "weekly sales", "set": {"every": "0 10 * * 1"}},
            {"action": "pause", "id": "weekly sales"},
            {"action": "pause", "id": "weekly sales", "kind": "watch"},
            {"action": "resume", "id": "weekly sales", "kind": "routine"},
            {"action": "run", "id": "weekly sales"},
            {"action": "remove", "id": "weekly sales"},
            {"action": "remove", "id": "weekly sales", "kind": "reminder"},
            {"action": "archive"},
            {},
        ),
        own_set="new",
        replaces=_SCHEDULES_REPLACES,
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
