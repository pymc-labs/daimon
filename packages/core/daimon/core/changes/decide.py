"""What, in a tool's description, needs a person's yes under the owner's rule."""

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, Literal

from daimon.core.errors import DaimonError
from daimon.core.extend import OpDecl, ToolDecl
from daimon.core.ids import IdentityRef

LEAVES_COMPANY: Final = "leaves_company"
CHANGES_ACCESS: Final = "changes_access"
OWNER_RULE: Final[frozenset[str]] = frozenset({LEAVES_COMPANY, CHANGES_ACCESS})
"""The classes that need a person's yes. Nothing else does."""


def ask_classes(op: OpDecl) -> frozenset[str]:
    """The classes of the owner's rule that `op` falls in. A read asks nothing. Anything
    else asks when it leaves the company (its destination is recipients or anyone) or
    opens access, whatever its effect."""
    if op.effect == "read":
        return frozenset()
    found: set[str] = set()
    if op.destination in ("recipients", "anyone"):
        found.add(LEAVES_COMPANY)
    if op.opens_access:
        found.add(CHANGES_ACCESS)
    return frozenset(found)


REFUSED_NEEDS_YES: Final = (
    "Nothing ran. This needs someone to approve it, and I can't ask anyone from here.\n\n"
    "Ask an admin or an owner."
)
"""What a change the owner's rule would ask about says while nobody can be asked: what
happened, then who can help, in the approval cards' word ("approve"). No tool the server
registers is declared with an op that reaches it yet
(`test_every_declaration_is_a_registered_tools_and_none_needs_approval`)."""


class Undeclared(DaimonError):
    """A tool the change runner's declarations do not hold as it is, or a second, different
    declaration under one name: nothing runs."""

    code: Literal["undeclared"] = "undeclared"


class Declarations:
    """The tools the change runner takes, each declared once under its name. A tool's module
    declares into `DECLARED`, which the runner reads unless it is given another."""

    def __init__(self) -> None:
        self._tools: dict[str, ToolDecl] = {}

    def declare(self, tool: ToolDecl) -> ToolDecl:
        """Take `tool` under its name and return it. Declaring it again is harmless; another
        declaration under the same name is refused."""
        held = self._tools.setdefault(tool.name, tool)
        if held != tool:
            raise Undeclared(f"{tool.name} is already declared otherwise")
        return tool

    def by_name(self) -> Mapping[str, ToolDecl]:
        """Every declaration held, by its tool's name."""
        return MappingProxyType(self._tools)

    def require(self, tool: ToolDecl) -> None:
        """Refuse `tool` (`Undeclared`) unless it is held exactly as it is."""
        if self._tools.get(tool.name) != tool:
            raise Undeclared(f"{tool.name} is not declared as it is")


DECLARED: Final = Declarations()
"""The declarations of every tool that can make a change."""


DecisionOutcome = Literal["act", "refuse"]
"""Whether a call goes ahead. There is no ask yet: what would ask is refused."""
DecisionBasis = Literal["read", "act_first_undo", "act_no_undo", "owner_rule"]
"""Why: a read; a change that acts first and offers its undo; a change with no undo, which
acts and says so; or the owner's rule, which would ask a person first."""


@dataclass(frozen=True, slots=True)
class CallActor:
    """Who a change is made for: the person asking, as the server learned it from the call,
    never from an argument."""

    person: IdentityRef


@dataclass(frozen=True, slots=True)
class ToolDecision:
    """The decision for one call of a tool, from its declaration alone."""

    outcome: DecisionOutcome
    basis: DecisionBasis
    whys: frozenset[str] = frozenset()
    """The classes of the owner's rule the call falls in (`ask_classes`)."""
    words: str = ""
    """What a refusal says, in plain words; empty when the call acts."""


def decide(tool: ToolDecl) -> ToolDecision:
    """Act, or refuse. A read acts. A change acts first and offers its undo, and one with no
    undo still acts and says so, unless the owner's rule would ask a person about it
    (`ask_classes`): that is refused, with words saying who can help, until storing a
    person's yes and carrying on after it is built."""
    op = tool.op
    if not op.changes:
        return ToolDecision("act", "read")
    whys = ask_classes(op)
    if whys:
        return ToolDecision("refuse", "owner_rule", whys, REFUSED_NEEDS_YES)
    if op.undo is not None and op.undo.how == "restore":
        return ToolDecision("act", "act_first_undo")
    return ToolDecision("act", "act_no_undo")
