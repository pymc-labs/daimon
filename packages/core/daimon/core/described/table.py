"""Every built-in tool's description, by name, and what it says about one call.

`TABLE` is built once from the family modules. A tool whose family has not described it
yet is not in it: `described` answers None and `rule_of` answers `today`.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final, Protocol

from daimon.core.described.families import FAMILIES, Family
from daimon.core.described.shape import Args, Described, DescriptionRefused, Rule
from daimon.core.extend import OpDecl

_PREVIEW_CONFIRM: Final = ("preview", "confirm")
_OFF_ON: Final = ("off", "on")
_NARROWS_OPENS: Final = ("narrows", "opens")

PART_NAMES: Final[Mapping[str, tuple[str, ...]]] = MappingProxyType(
    {
        "post": ("message", "thread"),
        "fix_post": ("edit", "rename", "archive"),
        "publish": ("report", "notebook", "attachment"),
        "schedule": ("routine", "reminder"),
        "schedules": ("look", "change", "run", "remove"),
        "microsoft_send": ("mail", "event"),
        "create_watch": ("poll", "callback"),
        "set_channel_rule": _NARROWS_OPENS,
        "set_agent_rule": _NARROWS_OPENS,
        "set_agent_tool_rule": _NARROWS_OPENS,
        "set_agent_builtin_tool": _OFF_ON,
        "set_agent_web_access": _OFF_ON,
        "set_web_invite_files": _OFF_ON,
        "update_web_person": ("suspend", "role"),
        "update_environment": ("other", "network"),
        "remove_my_data": ("memory", "account", "sign_in", "coding_key"),
        "revoke_web_link": ("invite", "sign_in_links"),
        "set_thread_model": ("preview", "same_provider", "move"),
        "request_provider_allowlist": _PREVIEW_CONFIRM,
        "request_channel_pin": _PREVIEW_CONFIRM,
        "request_channel_pin_clear": _PREVIEW_CONFIRM,
        "request_agent_backend_switch": _PREVIEW_CONFIRM,
        "add_skill": ("preview", "add"),
        "add_server_skill": ("list", "add"),
    }
)
"""The canonical names of each tool's parts, in order. A tool not named here has no parts.
A description's parts carry exactly these names; no family renames one."""


def join(families: Mapping[str, Family]) -> Mapping[str, Described]:
    """Every description of `families`, by the tool's name.

    Refused (`DescriptionRefused`): a description outside its family's names or under
    another family's name, and a tool described twice.
    """
    found: dict[str, Described] = {}
    for module, family in families.items():
        for description in family.descriptions:
            name = description.tool.name
            if description.family != module or name not in family.names:
                raise DescriptionRefused(
                    "outside_its_family", f"{name!r} is described in {module!r}, not its family"
                )
            if name in found:
                raise DescriptionRefused("described_twice", f"{name!r} is described twice")
            found[name] = description
    return MappingProxyType(found)


TABLE: Final[Mapping[str, Described]] = join(FAMILIES)
"""Every description, by the tool's name."""

OWNER_FEATURES: Final[frozenset[str]] = frozenset(
    description.owner_feature
    for description in TABLE.values()
    if description.owner_feature is not None
)
"""Every feature whose On puts a tool, or a part of one, on the owner's rule."""


def described(name: str) -> Described | None:
    """The description of the tool `name`; None for a tool the table does not hold."""
    return TABLE.get(name)


def part_of(name: str, arguments: Args | None) -> str | None:
    """The name of the part a call of `name` with `arguments` is; None for a tool with no
    parts, and for a tool the table does not hold."""
    description = TABLE.get(name)
    part = None if description is None else description.picked(arguments)
    return None if part is None else part.name


def op_for(name: str, arguments: Args | None) -> OpDecl:
    """What a call of `name` with `arguments` does: its part's op, or the tool's own.

    The tool must be in the table; ask `described` first for a name that may not be.
    """
    return TABLE[name].op_for(arguments)


def revision(name: str) -> int | None:
    """The revision of the description of `name`; None for a tool the table does not hold."""
    description = TABLE.get(name)
    return None if description is None else description.revision


def rule_of(name: str, arguments: Args | None, on: frozenset[str]) -> Rule:
    """The rule that decides a call of `name` with `arguments`, where the features `on`
    are on: `today` for a tool the table does not hold, else the description's answer."""
    description = TABLE.get(name)
    return "today" if description is None else description.rule_for(arguments, on)


class FeaturesOn(Protocol):
    """The one question the table asks of a place's resolved features. A
    `daimon.core.features.snapshot.FeatureSnapshot` answers it; the table does not import it,
    because the features reach the tool safety check through the settings, and the check
    reads this table's lists."""

    def on(self, key: str) -> bool:
        """Whether the feature `key` is on."""
        ...


def owner_features_on(features: FeaturesOn) -> frozenset[str]:
    """Those of `OWNER_FEATURES` that are on in `features`."""
    return frozenset(key for key in OWNER_FEATURES if features.on(key))
