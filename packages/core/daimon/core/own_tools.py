"""Daimon's reshaped own tools, and the older tools each one replaces.

An agent has the new set when its daimon toolset turns its default off and enables at
least one of `NEW_OWN_TOOLS` by name. The MCP server then hides every replaced tool from
it; every other caller keeps the older tools and never sees the new ones. A caller has
one set or the other, so skills, rules and agent lists written for one set keep meaning
what they say.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from types import MappingProxyType
from typing import Final, Literal

__all__ = [
    "ACTION_STEP_ONLY_TOOLS",
    "ACTION_STEP_TOOLS",
    "RETRY_HINT",
    "NEW_OWN_TOOLS",
    "PUBLISHED_PARTS",
    "candidate_old_names",
    "REPLACED_BY",
    "REPLACED_OWN_TOOLS",
    "ROUTINE_RUN_TOOLS",
    "has_new_own_tools",
    "LEAD_INTAKE_STEP_TOOLS",
    "hidden_for_set",
    "hidden_own_tools",
    "replacement_of",
]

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

NEW_OWN_TOOLS: Final[frozenset[str]] = frozenset(REPLACED_BY)
REPLACED_OWN_TOOLS: Final[frozenset[str]] = frozenset[str]().union(*REPLACED_BY.values())

#: Tools that work only inside a routine run: the new set is shown them only there.
ROUTINE_RUN_TOOLS: Final[frozenset[str]] = frozenset({"report_routine_problem"})
#: Tools that work only inside a lead intake workflow's step: every other caller, of either
#: set, is shown none of them, so a chat never finds a tool it may not use.
LEAD_INTAKE_STEP_TOOLS: Final[frozenset[str]] = frozenset(
    {"lead_intake_decide", "lead_intake_research_subject", "lead_intake_set_research"}
)

#: How an own tool's error text ends when a retry may get past it.
RETRY_HINT: Final = "Try again."
#: Daimon's own tools a workflow's Action step may call as its run-as person, and what each
#: does. Any other own tool refuses at publish and at the server.
ACTION_STEP_TOOLS: Final[Mapping[str, Literal["read", "write"]]] = MappingProxyType(
    {"read_window": "read", "artifact_db_query": "read", "artifact_db_write": "write"}
)
#: Of those, the ones only an Action step's credential sees; chats keep the others.
ACTION_STEP_ONLY_TOOLS: Final[frozenset[str]] = frozenset({"read_window"})

_REPLACEMENT: Final[Mapping[str, str]] = MappingProxyType(
    {old: new for new, olds in REPLACED_BY.items() for old in olds}
)


def has_new_own_tools(daimon_tools: frozenset[str] | None) -> bool:
    """Whether an agent enabling `daimon_tools` by name has the new set.

    `None` is a toolset whose default is on, or no daimon toolset at all: the older set,
    whatever that toolset also names.
    """
    return daimon_tools is not None and not daimon_tools.isdisjoint(NEW_OWN_TOOLS)


def hidden_own_tools(
    daimon_tools: frozenset[str] | None, *, in_routine_run: bool, in_workflow_step: bool = False
) -> frozenset[str]:
    """The tools a caller with `daimon_tools` is neither listed nor finds nor may call.

    The older set keeps every tool it has today, so only the new set loses the tools
    that work only inside a routine run, and only outside one. Every caller but a lead
    intake workflow's step loses the tools only such a step can use.
    """
    return hidden_for_set(
        has_new_own_tools(daimon_tools),
        in_routine_run=in_routine_run,
        in_workflow_step=in_workflow_step,
    )


def hidden_for_set(
    new_set: bool,
    *,
    in_routine_run: bool,
    in_workflow_step: bool = False,
    action_step: bool = False,
) -> frozenset[str]:
    """`hidden_own_tools` for a caller whose set is already known. Only an Action step's
    credential sees `ACTION_STEP_ONLY_TOOLS`."""
    if not new_set:
        hidden = NEW_OWN_TOOLS
    elif in_routine_run:
        hidden = REPLACED_OWN_TOOLS
    else:
        hidden = REPLACED_OWN_TOOLS | ROUTINE_RUN_TOOLS
    if not in_workflow_step:
        hidden |= LEAD_INTAKE_STEP_TOOLS
    return hidden if action_step else hidden | ACTION_STEP_ONLY_TOOLS


def replacement_of(tool_name: str) -> str | None:
    """The new tool that took over `tool_name`'s job, or None."""
    return _REPLACEMENT.get(tool_name)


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


_FIX_POST_FIELDS = {"text": "edit_message", "rename": "rename_thread", "archive": "archive_thread"}
_SCHEDULE_FIELDS = {"every": "create_routine", "at": "create_timer"}


def _by_present(args: _Arguments, fields: Mapping[str, str], tool: str) -> frozenset[str]:
    return next(
        (frozenset({old}) for field, old in fields.items() if args.get(field) is not None),
        REPLACED_BY[tool],
    )


def _publish(args: _Arguments) -> frozenset[str]:
    old = PUBLISHED_PARTS.get(args.get("what"))
    return frozenset({old}) if old else REPLACED_BY["publish"]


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
        "fix_post": lambda args: _by_present(args, _FIX_POST_FIELDS, "fix_post"),
        "publish": _publish,
        "schedule": lambda args: _by_present(args, _SCHEDULE_FIELDS, "schedule"),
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


def replacement_call_inputs(tool_name: str) -> tuple[dict[str, str | bool], ...]:
    """Representative call inputs for each branch of the replacement lookup."""
    match tool_name:
        case "post":
            return ({}, {"new_thread": True})
        case "fix_post":
            return ({}, *({field: True} for field in _FIX_POST_FIELDS))
        case "publish":
            return ({}, *({"what": key} for key in PUBLISHED_PARTS if isinstance(key, str)))
        case "schedule":
            return ({}, *({field: True} for field in _SCHEDULE_FIELDS))
        case "schedules":
            return (
                {},
                *({"action": action} for action in _SCHEDULES if isinstance(action, str)),
                *(
                    {"action": action, "kind": kind}
                    for action, kinds in _SCHEDULES.items()
                    if isinstance(action, str)
                    for kind in kinds
                ),
            )
        case _:
            return ({},)
