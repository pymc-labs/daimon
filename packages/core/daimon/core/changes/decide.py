"""What, in a tool's description, needs a person's yes under the owner's rule."""

from typing import Final

from daimon.core.extend import OpDecl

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
