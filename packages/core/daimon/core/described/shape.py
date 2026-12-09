"""The types of a tool's description: the tool, its parts, and the rule each is on."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Literal

from daimon.core.described.facts import Today
from daimon.core.errors import DaimonError
from daimon.core.extend import OpDecl, ToolDecl

Rule = Literal["today", "owner"]
"""The rule that decides a call: `today` is the tool safety check as it stands; `owner`
asks the owner of what the call changes."""

Args = Mapping[str, object]
"""The arguments of one call, as the agent sent them."""

OwnSet = Literal["old", "new", "both"]
"""Which set of Daimon's own tools a tool belongs to: the older set, the reshaped set, or
both."""

OnlyIn = Literal["routine_run", "lead_intake_step"]
"""The one kind of run a tool works in."""

WorkflowUse = Literal["authoring", "step"]
"""What a workflow tool is for: writing a workflow, or acting inside one of its steps."""


class DescriptionRefused(DaimonError, ValueError):
    """A description that breaks a rule of its type; `code` names the rule."""

    def __init__(
        self,
        code: Literal[
            "parts_without_pick",
            "pick_without_parts",
            "part_named_twice",
            "op_not_a_part",
            "owner_without_feature",
            "revision_below_one",
            "pick_names_no_part",
            "outside_its_family",
            "described_twice",
        ],
        detail: str,
    ) -> None:
        super().__init__(detail)
        self.code = code


@dataclass(frozen=True, slots=True)
class Part:
    """One of the acts a tool can be, chosen by its arguments."""

    name: str
    """The part's canonical name, one of the tool's entry in `table.PART_NAMES`."""
    op: OpDecl
    """What a call that is this part does."""
    rule: Rule = "today"
    """The rule that decides a call that is this part."""


@dataclass(frozen=True, slots=True)
class Described:
    """One built-in tool, described once.

    Refused when it is made (`DescriptionRefused`): parts with no `pick` or a `pick` with
    no parts; two parts of one name; parts none of which is the tool's own op; a part
    or a tool on the owner's rule that names no `owner_feature`; a revision below 1. Refused
    when a call is read: a `pick` that names no part of the tool.
    """

    tool: ToolDecl
    """The tool's declaration. Its op is the op of a tool with no parts. A tool with
    parts repeats its strictest part's op there, the part a call decides as when its
    arguments cannot tell, so a reader that forgets the parts errs towards asking; a call
    is read through `pick`.

    Its `opens_access` is true when, after the call, a person, an agent or an outside party
    can read or do something they could not just before. Room to spend is not access: a
    budget, a limit or a credit that only bounds spending opens none. A tool with no parts
    says true when any call of it can open access."""
    family: str
    """The module that registers the tool, as its family module is named."""
    today: Today = Today()
    """What today's name lists say about it."""
    rule: Rule = "today"
    """The rule of a tool with no parts."""
    owner_feature: str | None = None
    """The feature whose On puts what is marked `owner` on the owner's rule."""
    parts: tuple[Part, ...] = ()
    """The acts the tool can be, in `table.PART_NAMES` order; empty for a tool that is
    one act."""
    pick: Callable[[Args], str] | None = None
    """The name of the one part that decides how a call is asked."""
    old_names: Callable[[Args], frozenset[str]] | None = None
    """The older tools a call may stand for, as far as its arguments tell."""
    samples: tuple[Args, ...] = ()
    """Argument shapes, each part picked by at least one."""
    feature: str | None = None
    """The feature whose Off hides the tool."""
    own_set: OwnSet = "both"
    """Which set of Daimon's own tools it belongs to."""
    replaces: frozenset[str] = frozenset()
    """The older tools whose jobs it takes over."""
    only_in: OnlyIn | None = None
    """The one kind of run it works in; None for a tool that works anywhere."""
    workflow: WorkflowUse | None = None
    """What it is for in a workflow; None for a tool that is not a workflow tool."""
    revision: int = 1
    """Moves by one whenever what the description says about a call changes."""

    def __post_init__(self) -> None:
        name = self.tool.name
        if self.parts and self.pick is None:
            raise DescriptionRefused("parts_without_pick", f"{name!r} has parts and no pick")
        if self.pick is not None and not self.parts:
            raise DescriptionRefused("pick_without_parts", f"{name!r} has a pick and no parts")
        names = [part.name for part in self.parts]
        if len(set(names)) != len(names):
            raise DescriptionRefused("part_named_twice", f"{name!r} names a part twice")
        if self.parts and self.tool.op not in [part.op for part in self.parts]:
            raise DescriptionRefused(
                "op_not_a_part", f"{name!r} must repeat the op of one of its parts as its own"
            )
        owner = self.rule == "owner" or any(part.rule == "owner" for part in self.parts)
        if owner and self.owner_feature is None:
            raise DescriptionRefused(
                "owner_without_feature", f"{name!r} is on the owner's rule: name its feature"
            )
        if self.revision < 1:
            raise DescriptionRefused("revision_below_one", f"{name!r} has a revision below 1")

    def picked(self, arguments: Args | None) -> Part | None:
        """The part a call with `arguments` is; None for a tool with no parts."""
        if self.pick is None:
            return None
        name = self.pick(arguments or {})
        for part in self.parts:
            if part.name == name:
                return part
        raise DescriptionRefused(
            "pick_names_no_part", f"{self.tool.name!r} picked {name!r}, which is no part of it"
        )

    def op_for(self, arguments: Args | None) -> OpDecl:
        """What a call with `arguments` does: its part's op, or the tool's own."""
        part = self.picked(arguments)
        return self.tool.op if part is None else part.op

    def rule_for(self, arguments: Args | None, on: frozenset[str]) -> Rule:
        """The rule that decides a call with `arguments`, where the features `on` are on.

        `owner` only for a tool, or the picked part, marked `owner` whose `owner_feature`
        is in `on`.
        """
        if self.owner_feature not in on:
            return "today"
        part = self.picked(arguments)
        return self.rule if part is None else part.rule
