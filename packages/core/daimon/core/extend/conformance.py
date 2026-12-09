"""Checks an add-on's own tests run against its stand-in, and the meaning of labels as cases.

`check_family` reports every rule a declaration breaks, the same list the loader refuses a
family by. `check_items` reports every way a result breaks its shape, labels or bounds; the
product drops such items before anyone reads them. `EXAMPLES` says what an item's owner and
label mean to who reads it, one case each:

- an item with both an owner and a label, or neither, is dropped;
- an item is its owner's: another account's record is not the asker's;
- several groups on a label mean any of them;
- a label that no line of the workspace's file maps is read by nobody.

The product turns labels into readers (`LabelCase.groups` is what the file says), so these
cases are what an add-on's labels promise and what the product's filter keeps.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Final

from daimon.core.extend.addons import FamilyDecl, Item
from daimon.core.extend.checks import family_problems, item_problems

__all__ = ["EXAMPLES", "EXAMPLE_LABELS", "LabelCase", "check_family", "check_items"]


def check_family(decl: FamilyDecl) -> list[str]:
    """Every rule the declaration breaks; empty when it loads."""
    return family_problems(decl)


def check_items(decl: FamilyDecl, items: Sequence[Item]) -> list[str]:
    """Every way a result breaks its shape, labels or bounds; empty when it holds."""
    return item_problems(decl, items)


@dataclass(frozen=True, slots=True)
class LabelCase:
    """One item, who asks, and whether they read it."""

    says: str
    """The rule the case shows, in words."""
    item: Item
    asker: str | None
    """The asker's own account at the tool, or None when they have none linked."""
    asker_groups: frozenset[str]
    """The groups of the workspace's file the asker is in."""
    reads: bool | None
    """True when the asker reads the item, False when they do not, None when it is dropped
    before anyone reads it."""
    groups: Mapping[str, frozenset[str]] = field(
        default_factory=lambda: MappingProxyType({"deals": frozenset({"finance", "legal"})})
    )
    """Each label to the groups the workspace's file names for it."""


#: The labels the cases' family declares.
EXAMPLE_LABELS: Final = frozenset({"deals", "board"})

EXAMPLES: Final[tuple[LabelCase, ...]] = (
    LabelCase(
        "An item with both an owner and a label is dropped.",
        Item("n-1", "plan", "a plan", owner="u-alice", shared="deals"),
        asker="u-alice",
        asker_groups=frozenset({"finance"}),
        reads=None,
    ),
    LabelCase(
        "An item with neither an owner nor a label is dropped.",
        Item("n-2", "plan", "a plan"),
        asker="u-alice",
        asker_groups=frozenset({"finance"}),
        reads=None,
    ),
    LabelCase(
        "An item with a label the family does not declare is dropped.",
        Item("n-3", "plan", "a plan", shared="secret"),
        asker="u-alice",
        asker_groups=frozenset({"finance"}),
        reads=None,
    ),
    LabelCase(
        "An item is its owner's.",
        Item("n-4", "draft", "alice's draft", owner="u-alice"),
        asker="u-alice",
        asker_groups=frozenset(),
        reads=True,
    ),
    LabelCase(
        "Another account's record is not the asker's, whoever asked for it.",
        Item("n-5", "todo", "bob's todo list", owner="u-bob"),
        asker="u-alice",
        asker_groups=frozenset({"finance"}),
        reads=False,
    ),
    LabelCase(
        "Several groups on a label mean any of them.",
        Item("n-6", "deal sheet", "the deal sheet", shared="deals"),
        asker="u-carol",
        asker_groups=frozenset({"legal"}),
        reads=True,
    ),
    LabelCase(
        "A label is read by no one outside its groups.",
        Item("n-7", "deal sheet", "the deal sheet", shared="deals"),
        asker="u-dan",
        asker_groups=frozenset({"sales"}),
        reads=False,
    ),
    LabelCase(
        "A label that no line of the file maps is read by nobody.",
        Item("n-8", "minutes", "the board's minutes", shared="board"),
        asker="u-alice",
        asker_groups=frozenset({"finance", "legal", "board"}),
        reads=False,
    ),
)
"""The meaning of an item's owner and label, as cases of a family declaring
`EXAMPLE_LABELS`."""
