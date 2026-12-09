"""Today's name lists, computed from the table.

Each list keeps the name it has in the module that owns it, which imports it from here:
the tool safety check, the own tools, the capability tools and the feature tool gate. A
list changes when a tool's description does, never here.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from types import MappingProxyType
from typing import Final

from daimon.core.described.facts import CARD_WHERE, CardGroup, SealedExempt, SkipSetting
from daimon.core.described.shape import Args, Described
from daimon.core.described.table import TABLE


def _names(keep: Callable[[Described], bool]) -> frozenset[str]:
    return frozenset(name for name, description in TABLE.items() if keep(description))


def _carded(*groups: CardGroup) -> frozenset[str]:
    return _names(lambda description: description.today.card in groups)


def _skipped_by(setting: SkipSetting) -> frozenset[str]:
    return _names(lambda description: description.today.skip == setting)


def _confirming(names: frozenset[str]) -> Mapping[str, str]:
    found: dict[str, str] = {}
    for name in sorted(names):
        argument = TABLE[name].today.confirming
        if argument is not None:
            found[name] = argument
    return MappingProxyType(found)


# The tool safety check's lists.

CARDED_TOOLS: Final[Mapping[str, str]] = _confirming(_carded("carded"))
CONFIRMED_DAIMON_TOOLS: Final[Mapping[str, str]] = _confirming(
    _names(lambda description: description.today.card is not None)
)
WATCH_CONFIRMED_TOOLS: Final[frozenset[str]] = _carded("watch")
WATCH_APPROVAL_TOOLS: Final[frozenset[str]] = _skipped_by("watch_approval")
COMPUTE_APPROVAL_TOOLS: Final[frozenset[str]] = _skipped_by("compute_approval")
APPROVAL_SKIPPABLE_TOOLS: Final[frozenset[str]] = WATCH_APPROVAL_TOOLS | COMPUTE_APPROVAL_TOOLS
REACH_APPROVAL_TOOLS: Final[frozenset[str]] = _carded("reach")
DELETE_APPROVAL_TOOLS: Final[frozenset[str]] = _carded("delete")
PUBLISH_TOOLS: Final[frozenset[str]] = _names(lambda description: description.today.publish)
APPROVAL_TOOLS: Final[frozenset[str]] = (
    frozenset(CONFIRMED_DAIMON_TOOLS)
    | PUBLISH_TOOLS
    | _names(lambda description: description.today.gated_by_name)
)
PROVIDER_MOVE_TOOLS: Final[frozenset[str]] = _carded("provider_move")

RETIRED_SETTER_NAMES: Final[frozenset[str]] = frozenset(
    {
        "clear_access_policy",
        "clear_channel_agent_tool_rule",
        "set_access_policy",
        "set_approval_gate",
        "set_channel_agent_tool_rule",
        "set_channel_skills",
    }
)
"""Permission setters no server registers any more. They stay protected by name, as a
session or another host can still name one; no description holds them, as there is no
tool to describe."""

PERMISSION_SETTER_TOOLS: Final[frozenset[str]] = (
    _names(lambda description: description.today.setter) | RETIRED_SETTER_NAMES
)

# Computed once: the check asks for these sets on every call it decides.
_MICROSOFT_SEND: Final[frozenset[str]] = _carded("microsoft_send")
_MICROSOFT_WRITE: Final[frozenset[str]] = _carded("microsoft_write")
_BACKEND_SWITCH: Final[frozenset[str]] = _carded("provider_move", "provider_setting")
_ALWAYS_CONFIRMED: Final[frozenset[str]] = _names(
    lambda description: (
        description.today.card is not None
        and CARD_WHERE[description.today.card][0] in ("always", "tool_safety")
    )
)


def confirmation_gated_tools() -> frozenset[str]:
    """Daimon tools that only run after a person confirms on a card (or publish)."""
    return APPROVAL_TOOLS


def backend_switch_tools(*, enabled: bool) -> frozenset[str]:
    """Project authoritative backend-selection eligibility into session controls."""
    return _BACKEND_SWITCH if enabled else frozenset()


def microsoft_send_tools(*, enabled: bool, tool_safety_on: bool = False) -> frozenset[str]:
    """The Microsoft tools a session asks before, where Microsoft accounts are configured.

    Mail and invites sent as the person ask on the card, tool safety on or off.
    Changes to their files and notes (`microsoft_write`) ask only with it on,
    so deployments without tool safety, or without Microsoft accounts, keep
    the session tools they had.
    """
    if not enabled:
        return frozenset()
    return _MICROSOFT_SEND | _MICROSOFT_WRITE if tool_safety_on else _MICROSOFT_SEND


def always_confirmed_tools() -> frozenset[str]:
    """Every confirmed tool whose card a person attending always meets with the policy on:
    all but the ones a workspace's own gates add."""
    return _ALWAYS_CONFIRMED


# The own tools' lists.

REPLACED_BY: Final[Mapping[str, frozenset[str]]] = MappingProxyType(
    {name: TABLE[name].replaces for name in sorted(_names(lambda d: d.own_set == "new"))}
)
NEW_OWN_TOOLS: Final[frozenset[str]] = frozenset(REPLACED_BY)
REPLACED_OWN_TOOLS: Final[frozenset[str]] = _names(lambda description: description.own_set == "old")
ROUTINE_RUN_TOOLS: Final[frozenset[str]] = _names(
    lambda description: description.only_in == "routine_run"
)
LEAD_INTAKE_STEP_TOOLS: Final[frozenset[str]] = _names(
    lambda description: description.only_in == "lead_intake_step"
)


def candidate_old_names(tool_name: str, arguments: Args | None) -> frozenset[str]:
    """The older tools a call of `tool_name` with `arguments` may stand for; empty for a
    tool that replaces none.

    As far as the arguments tell: `schedule` with `every` is `create_routine`. Where they
    cannot (which post `delete_post` names, what a `schedules` id is), every tool the
    call could stand for, so a rule or setting on any of them is never skipped. A front
    checks the one it resolves to once it knows.
    """
    description = TABLE.get(tool_name)
    if description is None or not description.replaces:
        return frozenset()
    if description.old_names is None:
        return description.replaces
    return description.old_names(arguments or {})


def _published_parts() -> Mapping[object, str]:
    found: dict[object, str] = {}
    publish = TABLE.get("publish")
    for sample in () if publish is None else publish.samples:
        what, old = sample.get("what"), candidate_old_names("publish", sample)
        if what is not None and len(old) == 1:
            (found[what],) = old
    return MappingProxyType(found)


PUBLISHED_PARTS: Final[Mapping[object, str]] = _published_parts()
"""The older publish tool each `what` of `publish` stands for."""

# The capability tools' and the feature tool gate's lists.

WORKFLOW_AUTHORING_TOOLS: Final[frozenset[str]] = _names(
    lambda description: description.workflow == "authoring"
)
WORKFLOW_STEP_TOOLS: Final[frozenset[str]] = _names(
    lambda description: description.workflow == "step"
)


def _by_feature() -> Mapping[str, frozenset[str]]:
    found: dict[str, set[str]] = {}
    for name, description in TABLE.items():
        if description.feature is not None:
            found.setdefault(description.feature, set()).add(name)
    return MappingProxyType({key: frozenset(names) for key, names in sorted(found.items())})


FEATURE_TOOLS: Final[Mapping[str, frozenset[str]]] = _by_feature()
"""Per feature, the tools its Off hides."""

# The sealed-settings sweep's lists.


def _sealed_exempt() -> Mapping[str, SealedExempt]:
    found: dict[str, SealedExempt] = {}
    for name in sorted(TABLE):
        why = TABLE[name].today.sealed_exempt
        if why is not None:
            found[name] = why
    return MappingProxyType(found)


SEALED_EXEMPT: Final[Mapping[str, SealedExempt]] = _sealed_exempt()
"""Each tool the sealed-settings sweep leaves out, with why."""
HUB_EXEMPT: Final[frozenset[str]] = _names(lambda description: description.today.hub_exempt)
"""The hub's tools, all of which the sealed-settings sweep leaves out."""
