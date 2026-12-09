"""The older tools each new own tool stands for, as the base's `daimon.core.own_tools` said
(`9e38db8c0`), before it was computed from the description table.

A frozen copy for the oracle (`oracle_tool_safety`), so the operator's deny of an older name
is proved against the base's mapping, not the live one. Never edit it to make a test pass.
"""

from collections.abc import Callable, Mapping
from types import MappingProxyType
from typing import Final

#: Each new tool, and the older tools whose jobs it takes over.
REPLACED_BY: Final[Mapping[str, frozenset[str]]] = MappingProxyType(
    {
        "post": frozenset({"send_message", "create_thread"}),
        "fix_post": frozenset({"edit_message", "rename_thread", "archive_thread"}),
        "delete_post": frozenset({"delete_message", "delete_reply", "delete_thread"}),
        "attach": frozenset({"create_file_upload_url"}),
        "publish": frozenset(
            {"publish_report", "create_notebook_upload_url", "create_attachment_upload_url"}
        ),
        "schedule": frozenset({"create_routine", "create_timer"}),
        "schedules": frozenset(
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
        ),
    }
)


_Arguments = Mapping[str, object]

#: The older publish tool each `what` of `publish` stands for.
PUBLISHED_PARTS: Final[Mapping[object, str]] = MappingProxyType(
    {
        "report": "publish_report",
        "notebook": "create_notebook_upload_url",
        "attachment": "create_attachment_upload_url",
    }
)

#: Per `schedules` action, the older tools it can stand for, by kind of thing scheduled.
_SCHEDULES: Final[Mapping[object, Mapping[str, str]]] = MappingProxyType(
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


def _post(args: _Arguments) -> frozenset[str]:
    return frozenset({"create_thread" if args.get("new_thread") else "send_message"})


def _fix_post(args: _Arguments) -> frozenset[str]:
    if args.get("text") is not None:
        return frozenset({"edit_message"})
    if args.get("rename") is not None:
        return frozenset({"rename_thread"})
    if args.get("archive") is not None:
        return frozenset({"archive_thread"})
    return REPLACED_BY["fix_post"]


def _publish(args: _Arguments) -> frozenset[str]:
    old = PUBLISHED_PARTS.get(args.get("what"))
    return frozenset({old}) if old else REPLACED_BY["publish"]


def _schedule(args: _Arguments) -> frozenset[str]:
    if args.get("every") is not None:
        return frozenset({"create_routine"})
    if args.get("at") is not None:
        return frozenset({"create_timer"})
    return REPLACED_BY["schedule"]


def _schedules(args: _Arguments) -> frozenset[str]:
    by_kind = _SCHEDULES.get(args.get("action"))
    if by_kind is None:
        return REPLACED_BY["schedules"]
    kind = args.get("kind")
    if isinstance(kind, str) and kind in by_kind:
        return frozenset({by_kind[kind]})
    return frozenset(by_kind.values())


_PARTS: Final[Mapping[str, Callable[[_Arguments], frozenset[str]]]] = MappingProxyType(
    {
        "post": _post,
        "fix_post": _fix_post,
        "publish": _publish,
        "schedule": _schedule,
        "schedules": _schedules,
    }
)


def candidate_old_names(tool_name: str, arguments: _Arguments | None) -> frozenset[str]:
    """The older tools a call of `tool_name` with `arguments` may stand for; empty for a
    tool that replaces none.

    As far as the arguments tell: `schedule` with `every` is `create_routine`. Where they
    cannot (which post `delete_post` names, what a `schedules` id is), every tool the
    call could stand for, so a rule or setting on any of them is never skipped. A front
    checks the one it resolves to once it knows.
    """
    olds = REPLACED_BY.get(tool_name)
    if olds is None:
        return frozenset()
    part = _PARTS.get(tool_name)
    return part(arguments or {}) if part is not None else olds
